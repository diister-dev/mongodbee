import { createServer, connect, type Server, type Socket } from "node:net";
import * as m from "mongodb";
import { test } from "./+harness.ts";
import { assertEquals, assertRejects } from "./+assert.ts";
import { TEST_URI, withDatabase } from "./+shared.ts";
import { getSessionContext } from "../src/session.ts";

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
