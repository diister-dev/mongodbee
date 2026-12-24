import { test } from "../../library/test/+harness.ts";
import { assert, assertEquals } from "../../library/test/+assert.ts";
import * as v from "@diister/mongodbee/schema";
import { refId } from "@diister/mongodbee";
import { defineType } from "@diister/mongodbee";
import { from } from "@diister/mongodbee";
import { typeFields } from "../src/api/schema.ts";
import { diffDocument, editableOf, parseEditable } from "../src/ui/lib/edit.ts";

const Membership = defineType({
  schema: v.object({
    playerId: refId("player"),
    clubId: refId("club"),
    status: v.picklist(["active", "removed"]),
  }),
});

const Player = defineType({
  schema: v.object({ name: v.string() }),
  computed: {
    clubIds: from("membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .collect((m) => m.clubId),
    membershipCount: from("membership", Membership)
      .by((m) => m.playerId)
      .count(),
  },
});

test("typeFields marks _computed and its revision as system fields", () => {
  const fields = typeFields(Player);
  const root = fields._computed;
  assert(root !== undefined);
  assertEquals(root.system, "computed");
  assertEquals(fields.name.system, undefined);
  const entries = root.entries ?? {};
  assertEquals(entries._rev.system, "revision");
  assertEquals(entries.clubIds.system, "computed");
  assertEquals(
    entries.clubIds.computed,
    "clubId of membership by playerId where status = active",
  );
  assertEquals(
    entries.membershipCount.computed,
    "count of membership by playerId",
  );
});

test("typeFields leaves a type without computed fields untouched", () => {
  const fields = typeFields(Membership);
  assertEquals(fields._computed, undefined);
  assertEquals(Object.keys(fields), ["playerId", "clubId", "status"]);
});

test("the editor never offers _computed for editing", () => {
  const stored = {
    _id: "player:1",
    name: "Ada",
    _computed: { clubIds: ["club:1"], _rev: 3 },
  };
  assertEquals(editableOf(stored), { name: "Ada" });
  const change = diffDocument(stored, { name: "Ada Lovelace" });
  assertEquals(change.set, { name: "Ada Lovelace" });
  assertEquals(change.unset, []);
  const parsed = parseEditable(
    JSON.stringify({ name: "Ada", _computed: { _rev: 4 } }),
  );
  assertEquals(parsed.ok, false);
});
