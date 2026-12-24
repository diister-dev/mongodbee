import { test } from "../../library/test/+harness.ts";
import { assertEquals } from "../../library/test/+assert.ts";
import { resolveReference } from "../src/ui/lib/refs.ts";
import * as v from "@diister/mongodbee/schema";
import { refId } from "@diister/mongodbee";
import { idPrefixOf } from "../src/api/overview.ts";

const collections = [
  {
    name: "+users",
    kind: "collection",
    types: [{ name: "+users", count: 30, idPrefix: "user" }],
  },
  { name: "+roles", kind: "collection", types: [{ name: "+roles", count: 5 }] },
  {
    name: "+sponsors",
    kind: "multiCollection",
    types: [
      { name: "sponsor", count: 15 },
      { name: "member", count: 27, idPrefix: "sponsor_member" },
      { name: "contact", count: 0 },
    ],
  },
  {
    name: "+leagues",
    kind: "scopedMultiCollection",
    types: [
      { name: "player", count: 100 },
      { name: "overview", count: 12, meta: true as const },
    ],
  },
];

test("resolveReference follows the id prefix of a plain collection", () => {
  assertEquals(resolveReference(collections, "user"), { collection: "+users" });
  assertEquals(resolveReference(collections, "+roles"), {
    collection: "+roles",
  });
});

test("resolveReference finds typed documents by type name, then by id prefix", () => {
  assertEquals(resolveReference(collections, "player"), {
    collection: "+leagues",
    type: "player",
  });
  assertEquals(resolveReference(collections, "sponsor_member"), {
    collection: "+sponsors",
    type: "member",
  });
});

test("resolveReference skips empty and meta types and unknown prefixes", () => {
  assertEquals(resolveReference(collections, "contact"), undefined);
  assertEquals(resolveReference(collections, "overview"), undefined);
  assertEquals(resolveReference(collections, "ghost"), undefined);
  assertEquals(resolveReference(undefined, "user"), undefined);
});

test("idPrefixOf reads the refId prefix declared on _id", () => {
  assertEquals(
    idPrefixOf({ _id: v.optional(refId("user")), email: v.string() } as never),
    "user",
  );
  assertEquals(idPrefixOf({ email: v.string() } as never), undefined);
  assertEquals(idPrefixOf(undefined), undefined);
});
