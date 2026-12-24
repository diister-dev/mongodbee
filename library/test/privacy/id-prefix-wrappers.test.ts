import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import { extractIdPrefix } from "../../src/migration/utils/seed-id.ts";
import { notPersonal, personal, personId } from "../../src/privacy/mod.ts";
import { dbId, refId } from "../../src/ids.ts";

test("extractIdPrefix reads the space through privacy wrappers on a refId or dbId", () => {
  assertEquals(extractIdPrefix(refId("league")), "league");
  assertEquals(
    extractIdPrefix(notPersonal(refId("league"), "event")),
    "league",
  );
  assertEquals(
    extractIdPrefix(personal(refId("sighting"), { of: "player" })),
    "sighting",
  );
  assertEquals(
    extractIdPrefix(personal(dbId("badge"), { of: "playerId" })),
    "badge",
  );
  assertEquals(extractIdPrefix(personId("user")), "user");
  assertEquals(extractIdPrefix(personId("player", { of: ["user"] })), "player");
});
