import { createServer, connect, type Server, type Socket } from "node:net";
import * as m from "mongodb";
import { test } from "./+harness.ts";
import { assertEquals, assertRejects } from "./+assert.ts";
import { TEST_URI, withDatabase } from "./+shared.ts";
import { getSessionContext } from "../src/session.ts";
import { afterCommit } from "../src/transaction-scope.ts";
import { collection } from "../src/collection.ts";
import * as v from "../src/schema.ts";

function transientError(): m.MongoError {
  const error = new m.MongoError("transient");
  error.addErrorLabel("TransientTransactionError");
  return error;
}

function gate(): { opened: Promise<void>; open: () => void } {
  let open = () => {};
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { opened, open };
}

async function relay(): Promise<{
  uri: string;
  start: () => Promise<void>;
  stop: () => Promise<void>;
}> {
  const [host = "localhost", port = "27017"] = new URL(TEST_URI).host.split(
    ":",
  );
  const sockets = new Set<Socket>();
  const server: Server = createServer((downstream) => {
    const upstream = connect(Number(port), host);
    for (const socket of [downstream, upstream]) {
      sockets.add(socket);
      socket.on("error", () => {});
    }
    downstream.pipe(upstream).pipe(downstream);
  });
  const listen = (at: number) =>
    new Promise<number>((resolve) => {
      server.listen(at, "127.0.0.1", () => {
        const address = server.address();
        resolve(typeof address === "object" && address ? address.port : at);
      });
    });
  const stop = () =>
    new Promise<void>((resolve) => {
      server.close(() => resolve());
      for (const socket of sockets) socket.destroy();
    });
  const reserved = await listen(0);
  await stop();
  return {
    uri: `mongodb://127.0.0.1:${reserved}/?directConnection=true&serverSelectionTimeoutMS=300`,
    start: async () => {
      await listen(reserved);
    },
    stop,
  };
}

test("withSession: a server unreachable at the first call does not turn transactions off for the process", async (t) => {
  await withDatabase(t.name, async (db) => {
    const network = await relay();
    const client = new m.MongoClient(network.uri);
    try {
      const { withSession } = getSessionContext(client);
      const notes = client.db(db.databaseName).collection("notes");

      await network.start();
      await client.connect();
      await network.stop();

      let ranWithoutServer = false;
      await assertRejects(() =>
        withSession(async (session) => {
          ranWithoutServer = true;
          await notes.insertOne({ text: "unreachable" }, { session });
        }),
      );
      await network.start();

      await assertRejects(
        () =>
          withSession(async (session) => {
            await notes.insertOne({ text: "doomed" }, { session });
            throw new Error("rollback");
          }),
        Error,
        "rollback",
      );
      assertEquals(await notes.countDocuments({ text: "doomed" }), 0);
      assertEquals(ranWithoutServer, false);
    } finally {
      await client.close();
      await network.stop();
    }
  });
});

test("withSession retry: an operation left over from an aborted attempt never writes into the next one", async (t) => {
  await withDatabase(t.name, async (db) => {
    const notes = await collection(db, "notes", { text: v.string() });
    const { withSession } = getSessionContext(db.client);
    const secondAttempt = gate();
    let attempt = 0;
    let straggler: Promise<unknown> | undefined;

    await withSession(
      async () => {
        attempt++;
        if (attempt === 1) {
          straggler = secondAttempt.opened
            .then(() => notes.insertOne({ text: "from attempt 1" }))
            .then(
              () => "written",
              () => "refused",
            );
          await notes.insertOne({ text: "attempt 1" });
          throw transientError();
        }
        await notes.insertOne({ text: "attempt 2" });
        secondAttempt.open();
        await straggler;
      },
      { retry: true },
    );

    assertEquals(await straggler, "refused");
    assertEquals(
      (await notes.find({}).toArray()).map((note) => note.text),
      ["attempt 2"],
    );
  });
});

test("afterCommit: a callback registered once the transaction has committed still runs", async (t) => {
  await withDatabase(t.name, async (db) => {
    const notes = await collection(db, "notes", { text: v.string() });
    const { withSession } = getSessionContext(db.client);
    const committed = gate();
    const ran: string[] = [];
    let late: Promise<void> | undefined;
    await withSession(async () => {
      await notes.insertOne({ text: "kept" });
      late = committed.opened.then(() =>
        afterCommit(() => {
          ran.push("late");
        }),
      );
    });
    committed.open();
    await late;
    assertEquals(ran, ["late"]);
  });
});

test("afterCommit: a callback registered once the transaction has rolled back never runs", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { withSession } = getSessionContext(db.client);
    const ended = gate();
    const ran: string[] = [];
    let late: Promise<void> | undefined;
    await assertRejects(() =>
      withSession(async () => {
        late = ended.opened.then(() =>
          afterCommit(() => {
            ran.push("late");
          }),
        );
        throw new Error("rollback");
      }),
    );
    ended.open();
    await late;
    assertEquals(ran, []);
  });
});

test("afterCommit: a late callback writes outside the ended session, and its failure is logged like the others", async (t) => {
  await withDatabase(t.name, async (db) => {
    const notes = await collection(db, "notes", { text: v.string() });
    const { withSession } = getSessionContext(db.client);
    const committed = gate();
    let late: Promise<void> | undefined;
    await withSession(async () => {
      await notes.insertOne({ text: "kept" });
      late = committed.opened.then(async () => {
        await afterCommit(() => notes.insertOne({ text: "follow-up" }));
        await afterCommit(() => {
          throw new Error("callback failure");
        });
      });
    });
    committed.open();
    await late;
    assertEquals(await notes.countDocuments({ text: "follow-up" }), 1);
  });
});
