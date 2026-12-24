/**
 * The documents of `__dbee_migration__` outlive the version that wrote them:
 * these are the ones 0.23.0-beta.50 stored, in BSON. They must keep reading
 * the same, and the same calls must keep writing the same bytes.
 */
import { Buffer } from "node:buffer";
import { BSON } from "mongodb";
import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import {
  getAllMigrationStates,
  getAppliedMigrationIds,
  getLastAppliedMigration,
  markMigrationAsAdopted,
  markMigrationAsApplied,
  markMigrationAsFailed,
  markMigrationAsReverted,
} from "../../src/migration/state.ts";

const LEDGER = "__dbee_migration__";

const WRITTEN = [
  "PQEAAAdfaWQAayyHhSAY/YHxO6H4Am1pZ3JhdGlvbklkABgAAAAyMDI2XzAxXzAxXzAwMDBfQUBmaXJzdAACbWlncmF0aW9uTmFtZQAGAAAAZmlyc3QAAm9wZXJhdGlvbgAIAAAAYXBwbGllZAAQZHVyYXRpb24ADAAAAAJzdGF0dXMACAAAAHN1Y2Nlc3MAAm1vbmdvZGJlZVZlcnNpb24ADwAAADAuMjMuMC1iZXRhLjUwAARzdGVwcwBsAAAAAzAALwAAAAJzaWduYXR1cmUAAwAAAHMxAAJsYWJlbAANAAAAY3JlYXRlIHVzZXJzAAADMQAyAAAAAnNpZ25hdHVyZQADAAAAczIAAmxhYmVsABAAAAB0cmFuc2Zvcm0gdXNlcnMAAAAJZXhlY3V0ZWRBdAD1YvGlogEAAAA=",
  "yAAAAAdfaWQAayyHhSAY/YHxO6H5Am1pZ3JhdGlvbklkABkAAAAyMDI2XzAxXzAyXzAwMDBfQkBzZWNvbmQAAm1pZ3JhdGlvbk5hbWUABwAAAHNlY29uZAACb3BlcmF0aW9uAAgAAABhcHBsaWVkAAJzdGF0dXMACAAAAHN1Y2Nlc3MAAm1vbmdvZGJlZVZlcnNpb24ADwAAADAuMjMuMC1iZXRhLjUwAAhhZG9wdGVkAAEJZXhlY3V0ZWRBdAAHY/GlogEAAAA=",
  "2AAAAAdfaWQAayyHhSAY/YHxO6H6Am1pZ3JhdGlvbklkABgAAAAyMDI2XzAxXzAzXzAwMDBfQ0B0aGlyZAACbWlncmF0aW9uTmFtZQAGAAAAdGhpcmQAAm9wZXJhdGlvbgAHAAAAZmFpbGVkAAJlcnJvcgASAAAAYm9vbQogIGF0ICRsaW5lIDEAAnN0YXR1cwAIAAAAZmFpbHVyZQACbW9uZ29kYmVlVmVyc2lvbgAPAAAAMC4yMy4wLWJldGEuNTAACWV4ZWN1dGVkQXQAE2PxpaIBAAAA",
  "vAAAAAdfaWQAayyHhSAY/YHxO6H7Am1pZ3JhdGlvbklkABgAAAAyMDI2XzAxXzAzXzAwMDBfQ0B0aGlyZAACbWlncmF0aW9uTmFtZQAGAAAAdGhpcmQAAm9wZXJhdGlvbgAIAAAAYXBwbGllZAACc3RhdHVzAAgAAABzdWNjZXNzAAJtb25nb2RiZWVWZXJzaW9uAA8AAAAwLjIzLjAtYmV0YS41MAAJZXhlY3V0ZWRBdAAeY/GlogEAAAA=",
  "vQAAAAdfaWQAayyHhSAY/YHxO6H8Am1pZ3JhdGlvbklkABgAAAAyMDI2XzAxXzAzXzAwMDBfQ0B0aGlyZAACbWlncmF0aW9uTmFtZQAGAAAAdGhpcmQAAm9wZXJhdGlvbgAJAAAAcmV2ZXJ0ZWQAAnN0YXR1cwAIAAAAc3VjY2VzcwACbW9uZ29kYmVlVmVyc2lvbgAPAAAAMC4yMy4wLWJldGEuNTAACWV4ZWN1dGVkQXQANmPxpaIBAAAA",
  "zQAAAAdfaWQAayyHhSAY/YHxO6H9Am1pZ3JhdGlvbklkABkAAAAyMDI2XzAxXzAyXzAwMDBfQkBzZWNvbmQAAm1pZ3JhdGlvbk5hbWUABwAAAHNlY29uZAACb3BlcmF0aW9uAAkAAAByZXZlcnRlZAAQZHVyYXRpb24ABwAAAAJzdGF0dXMACAAAAHN1Y2Nlc3MAAm1vbmdvZGJlZVZlcnNpb24ADwAAADAuMjMuMC1iZXRhLjUwAAlleGVjdXRlZEF0AEBj8aWiAQAAAA==",
  "2AAAAAdfaWQAayyHhSAY/YHxO6H+Am1pZ3JhdGlvbklkABkAAAAyMDI2XzAxXzAyXzAwMDBfQkBzZWNvbmQAAm1pZ3JhdGlvbk5hbWUABwAAAHNlY29uZAACb3BlcmF0aW9uAAgAAABhcHBsaWVkABBkdXJhdGlvbgADAAAAAnN0YXR1cwAIAAAAc3VjY2VzcwACbW9uZ29kYmVlVmVyc2lvbgAPAAAAMC4yMy4wLWJldGEuNTAABHN0ZXBzAAUAAAAACWV4ZWN1dGVkQXQATGPxpaIBAAAA",
  "0AAAAAdfaWQAayyHhSAY/YHxO6H/Am1pZ3JhdGlvbklkABkAAAAyMDI2XzAxXzA0XzAwMDBfREBmb3VydGgAAm1pZ3JhdGlvbk5hbWUABwAAAGZvdXJ0aAACb3BlcmF0aW9uAAcAAABmYWlsZWQAAmVycm9yAAgAAAByZWZ1c2VkAAJzdGF0dXMACAAAAGZhaWx1cmUAAm1vbmdvZGJlZVZlcnNpb24ADwAAADAuMjMuMC1iZXRhLjUwAAlleGVjdXRlZEF0AFdj8aWiAQAAAA==",
].map((document) => Buffer.from(document, "base64"));

const FIRST = "2026_01_01_0000_A@first";
const SECOND = "2026_01_02_0000_B@second";
const THIRD = "2026_01_03_0000_C@third";
const FOURTH = "2026_01_04_0000_D@fourth";

const at = (milliseconds: string) =>
  new Date(`2026-12-24T02:46:29.${milliseconds}Z`);

test("ledger: the documents a previous version wrote read as they did", async (t) => {
  await withDatabase(t.name, async (db) => {
    await db
      .collection(LEDGER)
      .insertMany(WRITTEN.map((document) => BSON.deserialize(document)));

    const second = {
      id: SECOND,
      name: "second",
      status: "applied" as const,
      appliedAt: at("964"),
      revertedAt: at("952"),
      duration: 3,
      error: undefined,
    };
    assertEquals(await getAppliedMigrationIds(db), [FIRST, SECOND]);
    assertEquals(await getLastAppliedMigration(db), second);
    assertEquals(await getAllMigrationStates(db), [
      {
        id: FOURTH,
        name: "fourth",
        status: "failed",
        appliedAt: undefined,
        revertedAt: undefined,
        duration: undefined,
        error: "refused",
      },
      {
        id: FIRST,
        name: "first",
        status: "applied",
        appliedAt: at("877"),
        revertedAt: undefined,
        duration: 12,
        error: undefined,
      },
      {
        id: THIRD,
        name: "third",
        status: "reverted",
        appliedAt: at("918"),
        revertedAt: at("942"),
        duration: undefined,
        error: "boom\n  at $line 1",
      },
      second,
    ]);
  });
});

test("ledger: the same calls write the same bytes as a previous version", async (t) => {
  await withDatabase(t.name, async (db) => {
    await markMigrationAsApplied(db, FIRST, "first", 12, [
      { signature: "s1", label: "create users" },
      { signature: "s2", label: "transform users" },
    ]);
    await markMigrationAsAdopted(db, SECOND, "second");
    await markMigrationAsFailed(db, THIRD, "third", "boom\n  at $line 1");
    await markMigrationAsApplied(db, THIRD, "third");
    await markMigrationAsReverted(db, THIRD);
    await markMigrationAsReverted(db, SECOND, "second", 7);
    await markMigrationAsApplied(db, SECOND, "second", 3, []);
    await markMigrationAsFailed(db, FOURTH, "fourth", "refused");

    const stored = (await db
      .collection(LEDGER)
      .find({}, { raw: true })
      .sort({ _id: 1 })
      .toArray()) as unknown as Buffer[];
    assertEquals(stored.length, WRITTEN.length);
    const keepBsonTypes = { promoteValues: false };
    for (const [i, document] of stored.entries()) {
      const before = BSON.deserialize(WRITTEN[i], keepBsonTypes);
      const now = BSON.deserialize(document, keepBsonTypes);
      // What a run decides, aside: the id, the server's date, the version.
      for (const own of ["_id", "executedAt", "mongodbeeVersion"]) {
        assertEquals(typeof now[own], typeof before[own]);
        assertEquals(now[own]?.constructor, before[own]?.constructor);
        now[own] = before[own];
      }
      assertEquals(
        Buffer.from(BSON.serialize(now)).toString("hex"),
        WRITTEN[i].toString("hex"),
      );
    }
  });
});
