import { test } from "./+harness.ts";
import { assert, assertEquals } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import type { Db } from "../src/mongodb.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";
import { withIndex } from "../src/indexes.ts";
import { collection } from "../src/collection.ts";
import { multiCollection } from "../src/multi-collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { defineModel } from "../src/multi-collection-model.ts";
import { defineType } from "../src/type-definition.ts";
import { from } from "../src/computed.ts";
import { computedTopology } from "../src/computed-topology.ts";
import { registerComputed } from "../src/computed-maintenance.ts";
import { checkComputed } from "../src/computed-apply.ts";
import {
  drainComputedPending,
  pendingComputed,
} from "../src/computed-marks.ts";
import { getSessionContext } from "../src/session.ts";

const SCOPES = ["league:leagaaaaa01", "league:leagbbbbb02"] as const;

const Club = defineType({
  schema: v.object({
    name: v.string(),
    status: v.picklist(["pending", "validated"]),
  }),
});

const Membership = defineType({
  schema: v.object({
    playerId: withIndex(refId("player")),
    clubId: withIndex(refId("club")),
    status: v.picklist(["active", "removed"]),
    note: v.optional(v.string()),
  }),
});

const Sighting = defineType({
  schema: v.object({
    seenIds: withIndex(v.array(refId("player"))),
    kind: v.picklist(["security", "business", "vip"]),
  }),
});

const SightingsModel = defineModel("sightings", {
  schema: { sighting: Sighting },
});

const Player = defineType({
  schema: v.object({
    name: v.string(),
    userId: withIndex(v.string(), { global: true }),
  }),
  computed: {
    clubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .collect((m) => m.clubId),
    membershipCount: from("club_membership", Membership)
      .by((m) => m.playerId)
      .count(),
    sightingKinds: from(SightingsModel, "sighting")
      .by((s) => s.seenIds)
      .sameScope()
      .collect((s) => s.kind)
      .distinct()
      .maxEntries(3),
    sightingCount: from(SightingsModel, "sighting")
      .by((s) => s.seenIds)
      .sameScope()
      .count(),
    validatedClubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .through("club", Club, (m) => m.clubId)
      .where((o) => [o.status, "validated"])
      .collect((o) => o._id),
    validatedClubNames: from("club_membership", Membership)
      .by((m) => m.playerId)
      .through("club", Club, (m) => m.clubId)
      .where((o) => [o.status, "validated"])
      .collect((o) => o.name)
      .distinct(),
  },
});

const AccountTag = defineType({
  schema: v.object({
    accountId: withIndex(v.string()),
    tag: v.string(),
    weight: v.number(),
  }),
});

const Account = defineType({
  schema: v.object({ email: v.string() }),
  computed: {
    participationCount: from("player", Player)
      .by((p) => p.userId)
      .count(),
    tags: from("account_tags", AccountTag)
      .by((t) => t.accountId)
      .collect((t) => t.tag)
      .distinct()
      .maxEntries(50),
    tagCount: from("account_tags", AccountTag)
      .by((t) => t.accountId)
      .count(),
  },
});

const TicketComment = defineType({
  schema: v.object({ ticketId: withIndex(refId("ticket")), body: v.string() }),
});
const TicketWithCount = defineType({
  schema: v.object({ title: v.string() }),
  computed: {
    commentCount: from("ticket_comment", TicketComment)
      .by((c) => c.ticketId)
      .count(),
  },
});
const HelpdeskModel = defineModel("helpdesk", {
  schema: { ticket: TicketWithCount, ticket_comment: TicketComment },
});

const schemas = {
  collections: { accounts: Account, account_tags: AccountTag },
  multiCollections: { helpdesk: HelpdeskModel.schema },
  scopedMultiCollections: {
    "+leagues": {
      scope: refId("league"),
      types: {
        player: Player,
        club_membership: Membership,
        club: Club,
      },
    },
    "+sightings": { scope: refId("league"), types: SightingsModel.schema },
  },
};

function mulberry32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

async function openAll(db: Db, inlineLimit?: number) {
  registerComputed(db, computedTopology(schemas), { inlineLimit });
  const accounts = await collection(db, "accounts", Account);
  const tags = await collection(db, "account_tags", AccountTag);
  const helpdesk = await multiCollection(db, "helpdesk", HelpdeskModel);
  const leagues = await scopedMultiCollection(db, "+leagues", {
    schemaManagement: "auto",
    scope: refId("league"),
    types: schemas.scopedMultiCollections["+leagues"].types,
  });
  const sightings = await scopedMultiCollection(db, "+sightings", {
    schemaManagement: "auto",
    scope: refId("league"),
    types: SightingsModel.schema,
  });
  return { accounts, tags, helpdesk, leagues, sightings };
}

type World = Awaited<ReturnType<typeof openAll>>;

async function ids(
  db: Db,
  collectionName: string,
  filter: Record<string, unknown> = {},
): Promise<Array<{ _id: unknown; _scope?: string }>> {
  return (await db
    .collection(collectionName)
    .find(filter, { projection: { _id: 1, _scope: 1 } })
    .sort({ _id: 1 })
    .toArray()) as never;
}

type Step = { name: string; run: () => Promise<void> };

function steps(db: Db, world: World, random: () => number): Step[] {
  const pick = <T>(items: readonly T[]): T | undefined =>
    items.length === 0 ? undefined : items[Math.floor(random() * items.length)];
  const scopeOf = () => pick(SCOPES)!;
  const playersIn = async (scope: string) =>
    (await ids(db, "+leagues", { _type: "player", _scope: scope })).map((p) =>
      String(p._id),
    );
  const accountIds = async () =>
    (await ids(db, "accounts")).map((a) => String(a._id));
  const somePlayers = async (scope: string) => {
    const all = await playersIn(scope);
    return all.filter(() => random() < 0.4);
  };

  return [
    {
      name: "account insertOne",
      run: async () =>
        void (await world.accounts.insertOne({
          email: `a${Math.floor(random() * 1e6)}@x.test`,
        })),
    },
    {
      name: "account replaceOne",
      run: async () => {
        const id = pick(await ids(db, "accounts"));
        if (id)
          await world.accounts.collection.replaceOne(
            { _id: id._id } as never,
            { email: "replaced@x.test" } as never,
          );
      },
    },
    {
      name: "account deleteOne",
      run: async () => {
        const id = pick(await ids(db, "accounts"));
        if (id && random() < 0.3)
          await world.accounts.deleteOne({ _id: id._id } as never);
      },
    },
    {
      name: "tag insertOne",
      run: async () => {
        const account = pick(await accountIds());
        if (account)
          await world.tags.insertOne({
            accountId: account,
            tag: pick(["a", "b", "c", "d"])!,
            weight: 1,
          });
      },
    },
    {
      name: "tag insertMany",
      run: async () => {
        const accounts = await accountIds();
        if (accounts.length)
          await world.tags.insertMany(
            [0, 1, 2].map(() => ({
              accountId: pick(accounts)!,
              tag: pick(["a", "b", "e"])!,
              weight: 2,
            })),
          );
      },
    },
    {
      name: "tag updateOne moves to another account",
      run: async () => {
        const tag = pick(await ids(db, "account_tags"));
        const account = pick(await accountIds());
        if (tag && account)
          await world.tags.updateOne({ _id: tag._id } as never, {
            $set: { accountId: account },
          });
      },
    },
    {
      name: "tag updateMany unrelated field",
      run: async () =>
        void (await world.tags.updateMany(
          { tag: "a" },
          { $inc: { weight: 1 } },
        )),
    },
    {
      name: "tag updateMany relabel",
      run: async () =>
        void (await world.tags.updateMany(
          { tag: pick(["a", "b"])! },
          { $set: { tag: pick(["c", "z"])! } },
        )),
    },
    {
      name: "tag findOneAndUpdate",
      run: async () => {
        const account = pick(await accountIds());
        if (account)
          await world.tags.findOneAndUpdate(
            { tag: pick(["a", "b", "c", "e", "z"])! },
            { $set: { accountId: account } },
          );
      },
    },
    {
      name: "tag findOneAndReplace",
      run: async () => {
        const account = pick(await accountIds());
        if (account)
          await world.tags.findOneAndReplace(
            { tag: pick(["a", "b", "c"])! },
            { accountId: account, tag: "r", weight: 0 },
          );
      },
    },
    {
      name: "tag findOneAndDelete",
      run: async () =>
        void (await world.tags.findOneAndDelete({
          tag: pick(["a", "b", "c", "e", "r", "z"])!,
        })),
    },
    {
      name: "tag deleteMany",
      run: async () =>
        void (
          random() < 0.3 &&
          (await world.tags.deleteMany({ tag: pick(["e", "z"])! }))
        ),
    },
    {
      name: "tag upsert through updateOne",
      run: async () => {
        const account = pick(await accountIds());
        if (account)
          await world.tags.updateOne(
            { tag: `u${Math.floor(random() * 3)}`, accountId: account },
            { $set: { weight: 5 } },
            { upsert: true },
          );
      },
    },
    {
      name: "tag bulkWrite",
      run: async () => {
        const accounts = await accountIds();
        const tag = pick(await ids(db, "account_tags"));
        if (!accounts.length) return;
        await world.tags.bulkWrite([
          {
            insertOne: {
              document: { accountId: pick(accounts)!, tag: "k", weight: 1 },
            },
          },
          ...(tag
            ? [
                {
                  updateOne: {
                    filter: { _id: tag._id },
                    update: { $set: { accountId: pick(accounts)! } },
                  },
                },
              ]
            : []),
          { deleteMany: { filter: { tag: "u0" } } },
        ] as never);
      },
    },
    {
      name: "tag raw driver write",
      run: async () => {
        const account = pick(await accountIds());
        if (account)
          await world.tags.collection.insertOne({
            accountId: account,
            tag: "raw",
            weight: 1,
          } as never);
      },
    },
    {
      name: "player insertOne",
      run: async () => {
        const account = pick(await accountIds());
        if (account)
          await world.leagues
            .scope(scopeOf())
            .insertOne("player", { name: "P", userId: account });
      },
    },
    {
      name: "player moves to another account",
      run: async () => {
        const scope = scopeOf();
        const player = pick(await playersIn(scope));
        const account = pick(await accountIds());
        if (player && account)
          await world.leagues
            .scope(scope)
            .updateOne("player", player, { userId: account });
      },
    },
    {
      name: "player deleteId",
      run: async () => {
        const scope = scopeOf();
        const player = pick(await playersIn(scope));
        if (player && random() < 0.3)
          await world.leagues.scope(scope).deleteId("player", player);
      },
    },
    {
      name: "membership insertMany",
      run: async () => {
        const scope = scopeOf();
        const view = world.leagues.scope(scope);
        const players = await playersIn(scope);
        const club = pick(
          (
            await ids(db, "+leagues", {
              _type: "club",
              _scope: scope,
            })
          ).map((o) => String(o._id)),
        );
        if (!players.length || !club) return;
        await view.insertMany(
          "club_membership",
          [0, 1].map(() => ({
            playerId: pick(players)!,
            clubId: club,
            status: random() < 0.7 ? ("active" as const) : ("removed" as const),
          })),
        );
      },
    },
    {
      name: "membership status flip",
      run: async () => {
        const scope = scopeOf();
        const membership = pick(
          await ids(db, "+leagues", {
            _type: "club_membership",
            _scope: scope,
          }),
        );
        if (membership)
          await world.leagues
            .scope(scope)
            .updateOne("club_membership", String(membership._id), {
              status: random() < 0.5 ? "active" : "removed",
            });
      },
    },
    {
      name: "membership moves to another player",
      run: async () => {
        const scope = scopeOf();
        const membership = pick(
          await ids(db, "+leagues", {
            _type: "club_membership",
            _scope: scope,
          }),
        );
        const player = pick(await playersIn(scope));
        if (membership && player)
          await world.leagues
            .scope(scope)
            .updateOne("club_membership", String(membership._id), {
              playerId: player,
            });
      },
    },
    {
      name: "membership note only",
      run: async () => {
        const scope = scopeOf();
        const membership = pick(
          await ids(db, "+leagues", {
            _type: "club_membership",
            _scope: scope,
          }),
        );
        if (membership)
          await world.leagues
            .scope(scope)
            .updateOne("club_membership", String(membership._id), {
              note: "n",
            });
      },
    },
    {
      name: "membership updateWhere",
      run: async () =>
        void (await world.leagues
          .scope(scopeOf())
          .updateWhere(
            "club_membership",
            { status: "active" },
            { status: "removed" },
          )),
    },
    {
      name: "membership updateMany by ids",
      run: async () => {
        const scope = scopeOf();
        const memberships = (
          await ids(db, "+leagues", {
            _type: "club_membership",
            _scope: scope,
          })
        ).slice(0, 3);
        const player = pick(await playersIn(scope));
        if (!memberships.length || !player) return;
        await world.leagues.scope(scope).updateMany({
          club_membership: Object.fromEntries(
            memberships.map((m) => [
              String(m._id),
              { playerId: player, status: "active" as const },
            ]),
          ),
        });
      },
    },
    {
      name: "membership findOneAndUpdate",
      run: async () =>
        void (await world.leagues
          .scope(scopeOf())
          .findOneAndUpdate(
            "club_membership",
            { status: "removed" },
            { status: "active" },
          )),
    },
    {
      name: "membership deleteMany",
      run: async () =>
        void (
          random() < 0.3 &&
          (await world.leagues
            .scope(scopeOf())
            .deleteMany("club_membership", { status: "removed" }))
        ),
    },
    {
      name: "membership moves to another club",
      run: async () => {
        const scope = scopeOf();
        const membership = pick(
          await ids(db, "+leagues", {
            _type: "club_membership",
            _scope: scope,
          }),
        );
        const club = pick(
          (
            await ids(db, "+leagues", {
              _type: "club",
              _scope: scope,
            })
          ).map((o) => String(o._id)),
        );
        if (membership && club)
          await world.leagues
            .scope(scope)
            .updateOne("club_membership", String(membership._id), {
              clubId: club,
            });
      },
    },
    {
      name: "club status flip",
      run: async () => {
        const scope = scopeOf();
        const club = pick(
          await ids(db, "+leagues", {
            _type: "club",
            _scope: scope,
          }),
        );
        if (club)
          await world.leagues.scope(scope).updateOne("club", String(club._id), {
            status: random() < 0.5 ? "validated" : "pending",
          });
      },
    },
    {
      name: "club rename",
      run: async () => {
        const scope = scopeOf();
        const club = pick(
          await ids(db, "+leagues", {
            _type: "club",
            _scope: scope,
          }),
        );
        if (club)
          await world.leagues.scope(scope).updateOne("club", String(club._id), {
            name: pick(["O1", "O2", "O3"])!,
          });
      },
    },
    {
      name: "club insertOne",
      run: async () =>
        void (await world.leagues.scope(scopeOf()).insertOne("club", {
          name: pick(["O3", "O4"])!,
          status: random() < 0.5 ? "validated" : "pending",
        })),
    },
    {
      name: "club deleteId",
      run: async () => {
        const scope = scopeOf();
        const club = pick(
          await ids(db, "+leagues", {
            _type: "club",
            _scope: scope,
          }),
        );
        if (club && random() < 0.3)
          await world.leagues.scope(scope).deleteId("club", String(club._id));
      },
    },
    {
      name: "sighting insertOne",
      run: async () => {
        const scope = scopeOf();
        const seen = await somePlayers(scope);
        const foreign = pick(await playersIn(SCOPES.find((s) => s !== scope)!));
        await world.sightings.scope(scope).insertOne("sighting", {
          seenIds: [...seen, ...(foreign && random() < 0.3 ? [foreign] : [])],
          kind: pick(["security", "business", "vip"])!,
        });
      },
    },
    {
      name: "sighting deleteIds",
      run: async () => {
        const scope = scopeOf();
        const sightings = (
          await ids(db, "+sightings", { _scope: scope })
        ).filter(() => random() < 0.3);
        if (sightings.length)
          await world.sightings.scope(scope).deleteIds(
            "sighting",
            sightings.map((s) => String(s._id)),
          );
      },
    },
    {
      name: "ticket insertOne",
      run: async () =>
        void (await world.helpdesk.insertOne("ticket", { title: "L" })),
    },
    {
      name: "comment insertOne",
      run: async () => {
        const ticket = pick(
          (await ids(db, "helpdesk", { _type: "ticket" })).map((l) =>
            String(l._id),
          ),
        );
        if (ticket)
          await world.helpdesk.insertOne("ticket_comment", {
            ticketId: ticket,
            body: "c",
          });
      },
    },
    {
      name: "comment moves to another ticket",
      run: async () => {
        const comment = pick(
          await ids(db, "helpdesk", { _type: "ticket_comment" }),
        );
        const ticket = pick(
          (await ids(db, "helpdesk", { _type: "ticket" })).map((l) =>
            String(l._id),
          ),
        );
        if (comment && ticket)
          await world.helpdesk.updateOne(
            "ticket_comment",
            String(comment._id),
            {
              ticketId: ticket,
            },
          );
      },
    },
    {
      name: "comment deleteAny",
      run: async () => {
        const comment = pick(
          await ids(db, "helpdesk", { _type: "ticket_comment" }),
        );
        if (comment && random() < 0.4)
          await world.helpdesk.deleteAny({ _id: comment._id } as never);
      },
    },
  ];
}

async function seedClubs(world: World): Promise<void> {
  for (const scope of SCOPES) {
    await world.leagues.scope(scope).insertMany("club", [
      { name: "O1", status: "validated" },
      { name: "O2", status: "pending" },
    ]);
  }
}

async function assertNoDrift(db: Db, label: string): Promise<void> {
  const result = await checkComputed(db, computedTopology(schemas));
  assert(
    result.drifts.length === 0,
    `${label}: ${JSON.stringify(result.drifts.slice(0, 3))}`,
  );
}

const ORACLE_BUDGET_MS = 180_000;

for (const [seed, inlineLimit] of [
  [1, undefined],
  [7, undefined],
  [42, undefined],
  [3, 1],
  [11, 1],
] as const) {
  test({
    name: `computed oracle: random writes across every collection kind keep every field equal to a full apply (seed ${seed}${inlineLimit ? `, inline limit ${inlineLimit} with marks drained` : ""})`,
    timeout: ORACLE_BUDGET_MS,
    fn: async (t) => {
      await withDatabase(t.name, async (db) => {
        const random = mulberry32(seed);
        const world = await openAll(db, inlineLimit);
        await seedClubs(world);
        const all = steps(db, world, random);
        const { withSession } = getSessionContext(db.client);
        const applied = new Map<string, number>();
        let markedSteps = 0;
        for (let index = 0; index < 160; index++) {
          const roll = random();
          const chosen = all[Math.floor(random() * all.length)]!;
          const label = `step ${index} ${chosen.name}`;
          if (roll < 0.2) {
            const second = all[Math.floor(random() * all.length)]!;
            await withSession(async () => {
              await chosen.run();
              await second.run();
            });
          } else if (roll < 0.28) {
            await withSession(async () => {
              await chosen.run();
              throw new Error("rolled back on purpose");
            }).catch((error: Error) =>
              assertEquals(error.message, "rolled back on purpose"),
            );
          } else {
            await chosen.run();
          }
          applied.set(chosen.name, (applied.get(chosen.name) ?? 0) + 1);
          if (!inlineLimit) {
            assertEquals(
              (await pendingComputed(db)).count,
              0,
              `${label}: under the inline limit nothing is deferred`,
            );
            await assertNoDrift(db, `${label} before any drain`);
          }
          const drained = await drainComputedPending(db, {
            topology: computedTopology(schemas),
          });
          markedSteps += drained.drained > 0 ? 1 : 0;
          assertEquals(drained.remaining, 0, `${label}: every mark is drained`);
          await assertNoDrift(db, label);
        }
        assert(
          applied.size >= all.length - 3,
          `most kinds of write were exercised: ${[...applied.keys()].length}/${all.length}`,
        );
        if (inlineLimit)
          assert(
            markedSteps >= 10,
            `the marks path was exercised on ${markedSteps} steps`,
          );
      });
    },
  });
}
