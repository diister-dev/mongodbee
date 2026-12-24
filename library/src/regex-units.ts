/**
 * Whether a JavaScript regex without the `u` flag can accept a string that the
 * same pattern, read code point by code point, refuses.
 *
 * Without `u`, JavaScript matches UTF-16 units: `.` takes half of `😀`, so
 * `/^.{2}$/` accepts it. A server matches the whole character once and refuses.
 * The two agree when the halves of a character always fall to one repetition of
 * one atom: two required wildcards side by side, or one counted from two, break
 * that.
 */

/** What a part of a pattern can do with the units of its text. */
interface Part {
  nullable: boolean;
  /**
   * Its first, its last unit can be taken by a wildcard that must take one. An
   * optional one (`.*`, `.?`) gives its half back, so it never needs to split.
   */
  first: boolean;
  last: boolean;
  /** Holds a wildcard that stops at a count: whole characters fit where halves do not. */
  bounded: boolean;
  /** Splits a character already. */
  splits: boolean;
}

const EMPTY: Part = {
  nullable: true,
  first: false,
  last: false,
  bounded: false,
  splits: false,
};
const LITERAL: Part = { ...EMPTY, nullable: false };
const WILDCARD: Part = {
  ...LITERAL,
  first: true,
  last: true,
  bounded: true,
};

const TOKEN =
  /\\u[\da-fA-F]{4}|\\x[\da-fA-F]{2}|\\c[A-Za-z]|\\k<[^>]*>|\\[1-9]\d*|\\[\s\S]|\[(?:\\[\s\S]|[^\]\\])*\]|\(\?(?:[:=!]|<[=!]|<[^>]*>|[a-z-]+:)|(?:[*+?]|\{\d+(?:,\d*)?\})\??|[\s\S]/g;
const QUANTIFIER = /^(?:([*+?])|\{(\d+)(,(\d*))?\})\??$/;
const CLASS_RANGE =
  /(\\u[\da-fA-F]{4}|\\x[\da-fA-F]{2}|[^\\])-(\\u[\da-fA-F]{4}|[^\\\]])/g;

function codeUnitOf(member: string): number {
  return member.length > 1
    ? Number.parseInt(member.slice(2), 16)
    : member.charCodeAt(0);
}

function classPart(source: string): Part {
  const spansSurrogates = [...source.matchAll(CLASS_RANGE)].some(
    ([, from, to]) => codeUnitOf(from) < 0xd800 && codeUnitOf(to) > 0xdfff,
  );
  if (spansSurrogates || /[\ud800-\udfff]/.test(source)) {
    return { ...WILDCARD, splits: true };
  }
  return source.startsWith("[^") || /\\[WSD]/.test(source) ? WILDCARD : LITERAL;
}

function atomPart(token: string): Part {
  if (token.startsWith("[")) return classPart(token);
  if (token === "." || /^\\[WSD]$/.test(token)) return WILDCARD;
  if (/^(?:\^|\$|\\[bB])$/.test(token)) return EMPTY;
  if (/^\\(?:k<|[1-9])/.test(token)) return EMPTY;
  return LITERAL;
}

function sequence(before: Part, next: Part): Part {
  return {
    nullable: before.nullable && next.nullable,
    first: before.first || (before.nullable && next.first),
    last: next.last || (next.nullable && before.last),
    bounded: before.bounded || next.bounded,
    splits: before.splits || next.splits || (before.last && next.first),
  };
}

function either(one: Part, other: Part): Part {
  return {
    nullable: one.nullable || other.nullable,
    first: one.first || other.first,
    last: one.last || other.last,
    bounded: one.bounded || other.bounded,
    splits: one.splits || other.splits,
  };
}

function repeated(part: Part, quantifier: string, isAtom: boolean): Part {
  const [, sign, from, range, to] = quantifier.match(QUANTIFIER) ?? [];
  const min = sign ? Number(sign === "+") : Number(from);
  const isUnbounded = sign ? sign !== "?" : range !== undefined && to === "";
  const isRepeated = isUnbounded || Number(to ?? from ?? 1) > 1;
  const isOptionalAtom = isAtom && min === 0;
  return {
    ...part,
    first: part.first && !isOptionalAtom,
    last: part.last && !isOptionalAtom,
    nullable: part.nullable || min === 0,
    bounded: isAtom ? part.bounded && !isUnbounded : part.bounded,
    splits:
      part.splits ||
      (part.first && part.last && (isAtom ? min >= 2 : isRepeated)),
  };
}

/** An assertion takes nothing, but its wildcard can stand on half a character. */
function lookaround(opening: string, inner: Part): Part {
  switch (opening) {
    case "(?=":
      return { ...EMPTY, first: inner.first, splits: inner.splits };
    case "(?<=":
      return { ...EMPTY, splits: inner.splits || inner.last };
    default:
      return { ...EMPTY, splits: inner.bounded };
  }
}

export function splitsCharacters({ source, unicode }: RegExp): boolean {
  if (unicode) return false;
  const tokens = source.match(TOKEN) ?? [];
  let position = 0;

  const alternatives = (): Part => {
    let result: Part | undefined;
    let branch = EMPTY;
    while (position < tokens.length && tokens[position] !== ")") {
      const token = tokens[position++];
      if (token === "|") {
        result = result ? either(result, branch) : branch;
        branch = EMPTY;
        continue;
      }
      let part: Part;
      const isGroup = token.startsWith("(");
      if (isGroup) {
        const inner = alternatives();
        position++;
        if (/^\(\?<?[=!]$/.test(token)) {
          part = lookaround(token, inner);
        } else {
          part = inner;
        }
      } else {
        part = atomPart(token);
      }
      if (QUANTIFIER.test(tokens[position] ?? "")) {
        part = repeated(part, tokens[position++], !isGroup);
      }
      branch = sequence(branch, part);
    }
    return result ? either(result, branch) : branch;
  };

  return alternatives().splits;
}
