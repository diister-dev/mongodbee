import { dbId, refId } from "../../../src/ids.ts";
import { withIndex } from "../../../src/indexes.ts";
import {
  type DynamicResolution,
  type DynamicUnit,
  dynamic,
  notPersonal,
  PRIVACY_SYMBOL,
  personal,
  personId,
  SKIP_DYNAMIC,
} from "../../../src/privacy/mod.ts";
import * as v from "../../../src/schema.ts";

type Schema = v.GenericSchema;

const EmailSchema = v.pipe(
  v.string(),
  v.trim(),
  v.toLowerCase(),
  v.email(),
  v.maxLength(254),
);
const NameSchema = v.pipe(
  v.string(),
  v.trim(),
  v.minLength(1),
  v.maxLength(128),
);

const personEmail = <T extends Schema>(schema: T) =>
  personal(schema, { role: "direct", space: "email", consistent: "person" });
const personName = <T extends Schema>(
  schema: T,
  space: "firstname" | "lastname",
) => personal(schema, { role: "direct", space, consistent: "person" });
const personPhone = <T extends Schema>(schema: T) =>
  personal(schema, { role: "direct", space: "phone", consistent: "person" });
const idString = <T extends Schema>(schema: T) =>
  personal(schema, { role: "technical", treatment: { extract: "remap" } });
const vocabulary = <T extends Schema>(schema: T) =>
  notPersonal(schema, "fixed vocabulary, joins on its value");
const holderId = <T extends Schema>(schema: T) =>
  v.pipe(schema, v.metadata({ [PRIVACY_SYMBOL]: { kind: "person", of: [] } }));

const AnswerSchema = v.object({
  kind: vocabulary(v.string()),
  value: v.unknown(),
  by: v.object({
    channel: v.picklist(["form", "coach", "file", "robot"]),
    ref: v.string(),
  }),
});

export const SCHEMAS = {
  collections: {
    "+users": {
      _id: personId("user"),
      email: withIndex(personEmail(EmailSchema), { unique: true }),
      firstname: v.optional(personName(NameSchema, "firstname")),
      lastname: v.optional(personName(NameSchema, "lastname")),
      status: v.picklist(["active", "suspended", "deleted"]),
      notes: v.optional(
        v.array(
          v.object({
            authorId: refId("user"),
            body: v.pipe(v.string(), v.maxLength(5000)),
            createdAt: v.date(),
          }),
        ),
      ),
    },
    "+letters": {
      _id: dbId("letter"),
      letter: vocabulary(v.string()),
      leagueId: v.nullable(idString(v.string())),
      to: personEmail(EmailSchema),
      toUserId: v.nullable(idString(v.string())),
      status: v.picklist(["queued", "sent"]),
      dedupeKey: withIndex(v.string(), { unique: true }),
      preview: v.optional(
        v.object({ subject: v.string(), html: v.string(), text: v.string() }),
      ),
      createdAt: v.date(),
    },
  },
  multiCollections: {
    "+sponsors": {
      sponsor: {
        _id: dbId("sponsor"),
        identity: v.object({
          displayName: v.string(),
          registeredName: v.nullable(v.string()),
        }),
        contact: v.object({
          email: personEmail(EmailSchema),
          phone: v.nullable(v.string()),
        }),
        foundedBy: refId("user"),
      },
      delegate: {
        _id: personal(dbId("delegate"), { of: "userId" }),
        sponsorId: refId("sponsor"),
        userId: refId("user"),
        role: vocabulary(v.string()),
      },
    },
  },
  scopedMultiCollections: {
    "+leagues": {
      scope: refId("league"),
      types: {
        overview: {
          _id: refId("league"),
          name: v.pipe(v.string(), v.minLength(3)),
          openedBy: refId("user"),
          mainSponsor: refId("sponsor"),
        },
        question: {
          _id: dbId("question"),
          key: vocabulary(v.string()),
          answerKind: vocabulary(v.string()),
          label: v.record(v.string(), v.string()),
        },
        club: {
          _id: refId("club"),
          sponsorId: v.optional(refId("sponsor")),
          displayName: v.string(),
        },
        guest_profile: {
          _id: holderId(refId("guest_profile")),
          email: personEmail(EmailSchema),
          firstname: personName(v.string(), "firstname"),
          lastname: personName(v.string(), "lastname"),
          phone: v.optional(personPhone(v.string())),
        },
        player: {
          _id: personId("player", {
            of: ["user", "guest_profile"],
          }),
          holder: v.variant("kind", [
            v.object({ kind: v.literal("user"), userId: refId("user") }),
            v.object({
              kind: v.literal("guest"),
              guestProfileId: refId("guest_profile"),
            }),
          ]),
          status: v.picklist(["pending", "active", "withdrawn"]),
          fields: dynamic(v.record(v.string(), AnswerSchema)),
          updatedAt: v.date(),
        },
        scout_note: {
          _id: personal(dbId("scout_note"), { of: "playerId" }),
          scoutId: refId("club"),
          playerId: refId("player"),
          comments: v.array(
            v.object({
              from: refId("user"),
              content: v.pipe(v.string(), v.minLength(1), v.maxLength(2000)),
            }),
          ),
        },
      },
    },
    "+sightings": {
      scope: refId("league"),
      types: {
        sighting: {
          _id: personal(dbId("sighting"), { of: "playerId" }),
          playerId: refId("player"),
          seenBy: refId("user"),
          scoutId: refId("club"),
          at: v.date(),
        },
      },
    },
  },
};

const origin = {
  "by.ref": { role: "technical", treatment: { extract: "remap" } },
} satisfies DynamicResolution;

const NAME_KEYS: Readonly<Record<string, "firstname" | "lastname">> = {
  firstname: "firstname",
  lastname: "lastname",
};
const KEPT_TYPES: ReadonlySet<string> = new Set([
  "number",
  "boolean",
  "date",
  "choice",
  "choices",
]);

function isAnswer(value: unknown): value is { kind: string } {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as { kind?: unknown }).kind === "string"
  );
}

export function resolveDynamic(
  unit: DynamicUnit,
): DynamicResolution | typeof SKIP_DYNAMIC {
  if (!isAnswer(unit.value)) return SKIP_DYNAMIC;
  const type = unit.value.kind;
  const name = NAME_KEYS[unit.key];
  if (type === "email") {
    return {
      ...origin,
      value: {
        role: "direct",
        space: "email",
        consistent: "person",
        schema: EmailSchema,
      },
    };
  }
  if (type === "phone") {
    return {
      ...origin,
      value: {
        role: "direct",
        space: "phone",
        consistent: "person",
        schema: v.string(),
      },
    };
  }
  if (type === "text" && name !== undefined) {
    return {
      ...origin,
      value: {
        role: "direct",
        space: name,
        consistent: "person",
        schema: v.string(),
      },
    };
  }
  if (KEPT_TYPES.has(type)) return { ...origin, value: { role: "technical" } };
  if (type === "player_link") {
    return {
      ...origin,
      value: { role: "technical", treatment: { extract: "remap" } },
    };
  }
  return { ...origin, value: { role: "content", schema: v.string() } };
}

const FIRSTNAMES = [
  "Ysolde",
  "Aldric",
  "Bérangère",
  "Corentin",
  "Eulalie",
  "Fulbert",
  "Gwenaëlle",
  "Hildebert",
  "Iseult",
  "Jocelyn",
  "Klervi",
  "Ludovine",
  "Maëlig",
  "Nolwenn",
  "Oriane",
  "Prosper",
  "Quitterie",
  "Romuald",
  "Sixtine",
  "Tanguy",
];
const LASTNAMES = [
  "Kerjean",
  "Abgrall",
  "Le Floc'h",
  "Quéméner",
  "Trébaol",
  "Guivarc'h",
  "Pennanéac'h",
  "Riou",
  "Tanguy-Morvan",
  "Coatanéa",
  "Huitric",
  "Prigent",
  "Le Goff",
  "Bourhis",
  "Cozic",
  "Derrien",
  "Gourmelon",
  "Jaouen",
];

function rng(seed: number): () => number {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = s;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const CROCKFORD = "0123456789abcdefghjkmnpqrstvwxyz";

function ulidAt(time: number, random: () => number): string {
  let out = "";
  let t = time;
  for (let i = 0; i < 10; i++) {
    out = CROCKFORD[t % 32] + out;
    t = Math.floor(t / 32);
  }
  for (let i = 0; i < 16; i++) out += CROCKFORD[Math.floor(random() * 32)];
  return out;
}

export interface World {
  readonly users: Record<string, unknown>[];
  readonly letters: Record<string, unknown>[];
  readonly sponsors: Record<string, unknown>[];
  readonly leagues: Record<string, unknown>[];
  readonly sightings: Record<string, unknown>[];
}

export const SIZES = {
  leagues: 5,
  users: 200,
  guest: 50,
  sightings: 2000,
} as const;

export function buildWorld(seed = 1): World {
  const random = rng(seed);
  const pick = <T>(list: readonly T[]): T =>
    list[Math.floor(random() * list.length)];
  let clock = Date.UTC(2025, 0, 6, 8, 0, 0);
  const id = (space: string) => {
    clock += 1000 + Math.floor(random() * 60_000);
    return `${space}:${ulidAt(clock, random)}`;
  };
  const at = () => new Date(clock + Math.floor(random() * 86_400_000));

  const users = Array.from({ length: SIZES.users }, (_, i) => {
    const firstname = pick(FIRSTNAMES);
    const lastname = pick(LASTNAMES);
    return {
      _id: id("user"),
      email: `${firstname}.${lastname}.${i}@corp-${i % 7}.fr`
        .normalize("NFD")
        .replace(/[^\x20-\x7e]/g, "")
        .replace(/[' ]/g, "")
        .toLowerCase(),
      firstname,
      lastname,
      status: "active",
    } satisfies Record<string, unknown>;
  });
  for (const user of users.slice(0, 20)) {
    Object.assign(user, {
      notes: [
        {
          authorId: users[0]._id,
          body: `Appelé ${user.firstname} ${user.lastname} au sujet de son match`,
          createdAt: at(),
        },
      ],
    });
  }

  const sponsors: Record<string, unknown>[] = [];
  for (let i = 0; i < 10; i++) {
    const owner = users[i];
    const sponsorId = id("sponsor");
    sponsors.push({
      _id: sponsorId,
      _type: "sponsor",
      identity: {
        displayName: `Ateliers ${owner.lastname} ${i}`,
        registeredName: null,
      },
      contact: {
        email: owner.email,
        phone: `+3361234${String(i).padStart(4, "0")}`,
      },
      foundedBy: owner._id,
    });
    sponsors.push({
      _id: id("delegate"),
      _type: "delegate",
      sponsorId,
      userId: owner._id,
      role: "admin",
    });
  }

  const persons = Array.from({ length: 35 }, (_, i) => ({
    email: `invite.${i}@gmail.example`,
    firstname: pick(FIRSTNAMES),
    lastname: pick(LASTNAMES),
    phone: `+3370000${String(i).padStart(4, "0")}`,
  }));
  const leagues: Record<string, unknown>[] = [];
  const sightings: Record<string, unknown>[] = [];
  const letters: Record<string, unknown>[] = [];
  const leagueIds = Array.from({ length: SIZES.leagues }, () => id("league"));
  let guestLeft = SIZES.guest;
  leagueIds.forEach((league, e) => {
    const push = (
      type: string,
      doc: Record<string, unknown>,
    ): Record<string, unknown> => {
      const full = { ...doc, _type: type, _scope: league };
      leagues.push(full);
      return full;
    };
    push("overview", {
      _id: league,
      name: `Ligue ${e + 1} du dimanche`,
      openedBy: users[e]._id,
      mainSponsor: sponsors[0]._id,
    });
    for (const [key, answerKind] of [
      ["firstname", "text"],
      ["lastname", "text"],
      ["email", "email"],
      ["phone", "phone"],
    ]) {
      push("question", {
        _id: id("question"),
        key,
        answerKind,
        label: { fr: key },
      });
    }
    const clubs = Array.from({ length: 6 }, (_, o) =>
      push("club", {
        _id: id("club"),
        sponsorId: sponsors[(o % 10) * 2]._id,
        displayName: `Club ${o} ${pick(LASTNAMES)}`,
      }),
    );
    const players: Record<string, unknown>[] = [];
    const fieldsOf = (
      person: { email: unknown; firstname: unknown; lastname: unknown },
      i: number,
    ) => {
      const by = { channel: "coach", ref: users[i % 20]._id as string };
      const fields: Record<string, unknown> = {
        firstname: { kind: "text", value: person.firstname, by },
        lastname: { kind: "text", value: person.lastname, by },
        email: { kind: "email", value: person.email, by },
      };
      if (i % 3 === 0) {
        Object.assign(fields, {
          position: {
            kind: "text",
            value: `Ailier chez les ${pick(LASTNAMES)}`,
            by,
          },
          captain: { kind: "boolean", value: i % 2 === 0, by },
          first_game: { kind: "date", value: `2025-03-1${i % 9}`, by },
          strokes: { kind: "choices", value: ["forehand", "volley"], by },
          bio: {
            kind: "paragraph",
            value: `Je suis ${person.firstname}, joignable au ${person.email}`,
            by,
          },
        });
      }
      if (i % 3 === 0 && players.length > 0) {
        fields.referrer = { kind: "player_link", value: players[0]._id, by };
      }
      return fields;
    };
    users.forEach((user, i) => {
      if (random() > 0.95) return;
      const player = push("player", {
        _id: id("player"),
        holder: { kind: "user", userId: user._id },
        status: "active",
        fields: fieldsOf(user, i),
        updatedAt: at(),
      });
      players.push(player);
      if (i % 2 === 0) {
        letters.push({
          _id: id("letter"),
          letter: "player_welcome",
          leagueId: league,
          to: user.email,
          toUserId: user._id,
          status: "sent",
          dedupeKey: `welcome:${player._id}`,
          preview: {
            subject: `Bienvenue ${user.firstname}`,
            html: `<p>Bonjour ${user.firstname} ${user.lastname}, votre licence (${user.email}) est prête.</p>`,
            text: `Bonjour ${user.firstname} ${user.lastname}`,
          },
          createdAt: at(),
        });
      }
    });
    const share =
      e === leagueIds.length - 1
        ? guestLeft
        : Math.floor(SIZES.guest / leagueIds.length);
    guestLeft -= share;
    for (let a = 0; a < share; a++) {
      const person = persons[(e * 7 + a) % persons.length];
      const identity = push("guest_profile", {
        _id: id("guest_profile"),
        ...person,
      });
      players.push(
        push("player", {
          _id: id("player"),
          holder: {
            kind: "guest",
            guestProfileId: identity._id,
          },
          status: "pending",
          fields: {
            ...fieldsOf(person, a),
            phone: {
              kind: "phone",
              value: person.phone,
              by: { channel: "form", ref: "form_entry:x" },
            },
          },
          updatedAt: at(),
        }),
      );
    }
    players.slice(0, 30).forEach((player, c) => {
      push("scout_note", {
        _id: id("scout_note"),
        scoutId: clubs[c % clubs.length]._id,
        playerId: player._id,
        comments: [
          {
            from: users[c]._id,
            content: `Rappeler ${(player.fields as Record<string, { value: unknown }>).firstname.value} mardi`,
          },
        ],
      });
    });
    const perLeague = SIZES.sightings / SIZES.leagues;
    for (let s = 0; s < perLeague; s++) {
      sightings.push({
        _id: id("sighting"),
        _type: "sighting",
        _scope: league,
        playerId: pick(players)._id,
        seenBy: pick(users)._id,
        scoutId: pick(clubs)._id,
        at: at(),
      });
    }
  });
  for (const user of users.slice(0, 100)) {
    letters.push({
      _id: id("letter"),
      letter: "password_reset",
      leagueId: null,
      to: user.email,
      toUserId: user._id,
      status: "queued",
      dedupeKey: `reset:${user._id}`,
      createdAt: at(),
    });
  }
  return { users, letters, sponsors, leagues, sightings };
}
