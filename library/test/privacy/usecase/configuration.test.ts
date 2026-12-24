import { test } from "../../+harness.ts";
import { defineConfig } from "../../../src/config.ts";
import { assertEquals } from "../../+assert.ts";
import * as v from "../../../src/schema.ts";
import { dbId, refId } from "../../../src/ids.ts";
import {
  buildPrivacyPlan,
  createPrivacyTransformer,
  notPersonal,
  personId,
  remapId,
} from "../../../src/privacy/mod.ts";

const SECRET = "s3cret";
const CLUB = "club:01j5zk3v8n2q4x6y8z0b1c3d5e";
const ROLE = "club_role:01j5zk3vt6bfqh0aer9a9s1nmc";

const SCHEMAS = {
  collections: {
    users: { _id: personId("user"), email: v.pipe(v.string(), v.email()) },
    clubs: { _id: refId("club"), displayName: v.string() },
    roles: {
      _id: notPersonal(refId("club_role"), "role configuration", {
        strict: "keep",
      }),
      clubId: refId("club"),
      permissions: v.array(
        v.object({ key: v.string(), value: v.optional(v.any()) }),
      ),
    },
    flows: {
      _id: notPersonal(dbId("flow"), "flow configuration", { strict: "keep" }),
      name: v.string(),
    },
  },
};

function transform(key: string, doc: Record<string, unknown>) {
  const plan = buildPrivacyPlan({ schemas: SCHEMAS, posture: "strict" });
  return createPrivacyTransformer({
    plan,
    schemas: SCHEMAS,
    secret: SECRET,
    timeShiftMs: 0,
  }).transform(key, doc).doc;
}

test({
  name: "usecase: an id inside an untyped permission payload is remapped, not faked",
  fn: () => {
    const out = transform("collections/roles/", {
      _id: ROLE,
      clubId: CLUB,
      permissions: [
        {
          key: "players.read",
          value: {
            where: { club_of_player: { clubId: CLUB } },
          },
        },
      ],
    });
    const permissions = out.permissions as {
      value: {
        where: { club_of_player: { clubId: string } };
      };
    }[];
    assertEquals(out.clubId, remapId(SECRET, CLUB));
    assertEquals(
      permissions[0].value.where.club_of_player.clubId,
      remapId(SECRET, CLUB),
    );
  },
});

test({
  name: "usecase gap: a document declared not personal with strict keep keeps its strings under the strict posture",
  fn: () => {
    const out = transform("collections/flows/", {
      _id: "flow:01j5zk3v8n2q4x6y8z0b1c3d5e",
      name: "Gabarit de licence",
    });
    assertEquals(out.name, "Gabarit de licence");
    assertEquals(out._id, remapId(SECRET, "flow:01j5zk3v8n2q4x6y8z0b1c3d5e"));
  },
});

test("usecase: defineConfig accepts the privacy hooks the extract reads", () => {
  const resolveDynamic = () => ({});
  const config = defineConfig({ privacy: { resolveDynamic } });
  assertEquals(config.privacy?.resolveDynamic, resolveDynamic);
});
