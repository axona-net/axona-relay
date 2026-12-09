// =====================================================================
// wire.js — shared JSON codec for Axona wire frames.
//
// Axona protocol values include `bigint` (XOR distances, low-level
// routing math) and `Set` (per-lookup `queried`) — neither survives a
// vanilla `JSON.stringify`.  We work around with a string-suffix
// convention:
//
//   BigInt 0xabc        →  "2748n"   (decimal digits + "n" sentinel)
//   Set([id1, id2, …])  →  [id1, id2, …]
//
// At the API boundary node IDs are 66-char hex strings — they need no
// special encoding.  The codec is for the internal payload types the
// protocol carries (XOR-distance bigints inside routing-decision
// envelopes, queried-set membership maps).
//
// Used by:
//   - src/transport/web/  (WebRTC data channels + bridge WebSocket)
//   - src/transport/node/ (WebSocket transport in the bridge)
//
// The bridge mirrors these conventions so every WS / DC channel uses
// the same wire format.  The protocol layer is responsible for
// wrapping incoming arrays back into a `Set` where it expects one
// (e.g., the `lookup_step` handler re-coerces `payload.queried`).
// =====================================================================

/** JSON.stringify replacer.  Emits BigInt as "<digits>n", Set as array. */
export function bigintReplacer(_key, value) {
  if (typeof value === 'bigint') return value.toString() + 'n';
  if (value instanceof Set)      return [...value];
  return value;
}

/** JSON.parse reviver.  Inverts the "<digits>n" suffix back to BigInt. */
export function bigintReviver(_key, value) {
  if (typeof value === 'string' && /^-?\d+n$/.test(value)) {
    return BigInt(value.slice(0, -1));
  }
  return value;
}

/** Convenience: `JSON.stringify` with the Axona replacer. */
export function encode(msg) {
  return JSON.stringify(msg, bigintReplacer);
}

/** Convenience: `JSON.parse` with the Axona reviver. */
export function decode(text) {
  return JSON.parse(text, bigintReviver);
}

// WIRE_FRAME_CEILING — 4.164.0 (David 2026-12-08: "the full package is always
// under a hard limit of 64K"; the frame on the wire is the unit). The largest
// frame, in UTF-8 BYTES as serialized onto a channel, that carries ONE published
// message. 64 KiB is what RFC 8841 6.1 says a peer accepts when it advertises
// nothing, so it is the only size a sender can rely on across hops it does not
// know. peer.pub enforces it today. The frames the kernel builds from a whole
// cache (REPLICATE, HANDOFF, replay, merge export) are NOT yet cut to it; that
// is the next change, and until it lands this constant is not a send-side
// refusal for those types.
export const WIRE_FRAME_CEILING = 64 * 1024;
// WIRE_FRAME_RESERVE — bytes of every frame kept for what wraps the message
// body: the request envelope, the routed header (target, origin, hops, a path
// of up to 16 ids, a return path of up to 16 ids, a via id, a hop-attempt id)
// and the PUB or DELIVER payload fields. Measured by test/fence_wire_frame_
// publish.mjs on real frames; that fence fails if a frame needs more.
export const WIRE_FRAME_RESERVE = 4 * 1024;
/** The most UTF-8 bytes one message body may cost INSIDE a frame. */
export const WIRE_BODY_MAX = WIRE_FRAME_CEILING - WIRE_FRAME_RESERVE;

const _wireEnc = new TextEncoder();
/** UTF-8 bytes of a string. `.length` counts 16-bit units and reads up to 3x low. */
export function utf8Bytes(s) { return _wireEnc.encode(s).length; }
/**
 * What a message body costs inside a frame: it rides as a JSON STRING VALUE in
 * the payload, so every quote and backslash in it is escaped once more and it
 * gains two quotes. Exact, not an estimate: it serializes the body the way the
 * frame will and counts the bytes.
 */
export function wireBodyBytes(json) { return utf8Bytes(JSON.stringify(json)); }

// ── 4.164.0: cutting what the kernel builds from a cache ──────────────────
// WIRE_FRAME_TARGET — what the kernel's own builders pack to (REPLICATE,
// HANDOFF, the answer to a pull, a replay to a subscriber). Under the ceiling
// so a frame of many small messages leaves room, and so a channel's send queue
// holds several frames where it held one. ONE message larger than the target
// rides alone, up to the ceiling. Wire-Frame-Bound v0.5 proposed 16 KiB and
// recorded Orion's measurement that 32 to 48 KiB is flat with a bounded queue.
export const WIRE_FRAME_TARGET = 32 * 1024;
/** Bytes of entries one packed frame may carry, before its own fixed fields. */
export const WIRE_PACK_BODY = WIRE_FRAME_TARGET - WIRE_FRAME_RESERVE;

/**
 * wireBodyBytes without building the string: the UTF-8 bytes JSON.stringify(s)
 * would produce, counted from the code units. Equal to wireBodyBytes(s) for
 * every string (test/fence_wire_frame_parts.mjs checks it on hostile input).
 */
export function wireStringBytes(s) {
  let n = 2;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c < 0x80) {
      if (c === 0x22 || c === 0x5c) n += 2;
      else if (c >= 0x20) n += 1;
      else n += (c === 8 || c === 9 || c === 10 || c === 12 || c === 13) ? 2 : 6;
    } else if (c < 0x800) n += 2;
    else if (c >= 0xd800 && c <= 0xdbff) {
      const d = i + 1 < s.length ? s.charCodeAt(i + 1) : 0;
      if (d >= 0xdc00 && d <= 0xdfff) { n += 4; i++; } else n += 6;   // a lone surrogate is written \udXXX
    } else if (c >= 0xdc00 && c <= 0xdfff) n += 6;
    else n += 3;
  }
  return n;
}
/**
 * What one entry of a `msgs` or `dels` list costs inside a frame, with its
 * comma. An entry is an object nested in the payload, so its cost is the bytes
 * of its own JSON. A cache entry's body (`json`) is counted without building
 * a second copy of it. Reads a few bytes high, never low.
 */
export function wireEntryBytes(e) {
  if (e && typeof e === 'object' && typeof e.json === 'string') {
    return wireStringBytes(e.json) + utf8Bytes(JSON.stringify({ ...e, json: '' }, bigintReplacer)) + 1;
  }
  return utf8Bytes(JSON.stringify(e, bigintReplacer)) + 1;
}
/**
 * Cut one push into parts. `dels` go FIRST and `msgs` after, in order, so a
 * deletion is never applied after the body it retracts when parts arrive in
 * the order they were sent. Part 1 has `firstBudget` bytes of entries and each
 * later part `budget`. An entry larger than the budget rides alone: nothing is
 * dropped here, and a frame that ends over the ceiling is the door's to report.
 * Always returns at least one part, so an empty push stays one empty frame.
 * @returns {{msgs: object[], dels: object[]}[]}
 */
export function packWireParts(msgs, dels, firstBudget, budget, costOf = wireEntryBytes, firstHard = Infinity) {
  const parts = [];
  let cur = { msgs: [], dels: [] }, used = 0, room = firstBudget;
  const put = (key, e) => {
    const c = costOf(e);
    if (used > 0 && used + c > room) { parts.push(cur); cur = { msgs: [], dels: [] }; used = 0; room = budget; }
    // WF-1 (Orion d44026ba): an entry alone in a part may pass the soft budget,
    // never the ceiling. Part 1 also carries the push's first-only fields (up to
    // 256 subscribers, about 28 KB). `firstHard` is what the ceiling leaves part
    // 1 for entries. A first entry larger than that starts part 2, and part 1
    // leaves with the first-only fields and no entry.
    else if (used === 0 && parts.length === 0 && c > room && c > firstHard) { parts.push(cur); cur = { msgs: [], dels: [] }; room = budget; }
    cur[key].push(e); used += c;
  };
  for (const d of (dels || [])) put('dels', d);
  for (const m of (msgs || [])) put('msgs', m);
  parts.push(cur);
  return parts;
}

// MAX_FRAME_BYTES — the transport contract's HARD pre-parse ceiling on a single
// inbound wire frame, in UTF-8 BYTES. This is the frame/envelope guard that the
// decoders (node/index.js, web/index.js, web/mesh.js) own; it is NOT the
// registry's per-scalar budget cap (registry/types.js MAX_BYTES_CEILING = 64 KiB),
// which bounds one projected scalar, a different resource.
//
// *** PROVISIONAL VALUE — REF-1.1 S2.0c Finding 2 is OPEN (Aster seq 708). ***
// A single decode-site ceiling must admit the LARGEST legitimate frame across
// EVERY producer sharing the ingress, because the family is unknown before parse.
// peer.pub (256 KiB-char envelope) is NOT the largest: REPLICATE / HANDOFF /
// REPLAYUP carry the whole role cache (topicStore CACHE_BYTES = 16 MiB chars,
// CACHE_MAX = 1024), so a legitimate full-state sync frame reaches ~16 MiB chars
// (up to ~48 MiB UTF-8 with a multibyte body) — far above this 1 MiB. Aster
// reproduced a 1,076,365-byte legitimate REPLICATE from 70 cache entries.
// The final value is a protocol-design FORK (chunk the full-state producers below
// a small documented ceiling, vs. a ~CACHE_BYTES-scale ceiling) recorded in
// axona-docs/architecture/REF-1.1-S2.0c-Frame-Ceiling-Inventory.md and pending a
// council/David scope decision. Until then this constant is NOT wired to any live
// decode path (flag OFF, S2.1 blocked) and MUST NOT be treated as justified.
//
// The invariance and rejection semantics below are settled regardless of value:
// a registered row / decoder variant MAY pass a TIGHTER ceiling, but the hard cap
// can never be raised past — a supplied ceiling above it is rejected, not honored
// (see snapshotMint._certify).
export const MAX_FRAME_BYTES = 1 << 20;   // 1048576 — PROVISIONAL, see Finding 2
