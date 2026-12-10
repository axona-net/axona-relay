// =====================================================================
// bridgeReturn.js — the POLICY of the periodic bridge return (4.163.0,
// axona-docs architecture/Bridge-Return-v0.4.md, item 5).
//
// THE QUESTION. A mesh splits in two and every node in each half holds
// enough peers. Nothing local reports a fault, so nothing looks outside.
// A relay therefore goes back to a bridge on a timer, whatever its peer
// count, takes that bridge's sample and tries ONE name from it.
//
// WHAT IS HERE. Only the decisions, with no socket, no timer and no clock
// of their own: every function takes `now` and a random source, so a fence
// drives them with a fake clock. The session that opens a socket lives in
// the web transport; the admission and the reach probe live in AxonaPeer.
//
//   * the timer lattice     fixed period, ONE stable phase per node,
//                           missed ticks skipped (v0.4 5.3)
//   * which bridge          random among the operator's seeds, never the
//                           bridge the node entered through unless it is
//                           the only one or the pick failed (5.5; David
//                           2026-12-07: seeds only for the first run)
//   * per-address cooldown  1, 2, 4 … periods, ceiling 6 h (5.5)
//   * the book              verified directory entries, per address,
//                           never a node id, timestamp-bounded, and a
//                           partial replay never shrinks it (5.4)
//   * the exploratory name  one sampled id not held and not in a BOUNDED
//                           set of recent attempts (5.6)
//
// WHAT IS NOT HERE. No directory entry is ever returned by `pickBridge`:
// the first run dials seeds only. The book is kept so a run can report
// what the directory WOULD have offered.
// =====================================================================

import { validateBridgeEntry, BRIDGE_ENTRY_MAX_AGE_MS } from './bridgeDirectory.js';

export const BRIDGE_RETURN_DEFAULTS = Object.freeze({
  periodMs:        20 * 60 * 1000,      // 5.3: fixed for the first trial
  sessionMs:       15 * 1000,           // 5.2: the whole session's bound
  maxDials:        2,                   // 5.2: the pick, then at most the first bridge
  cooldownCeilMs:  6 * 60 * 60 * 1000,  // 5.5
  maxCandidates:   3,                   // names tried in one return, one at a time, until one binds
  keepOneIn:       6,                   // 4.166.0: about one node in this many keeps the bridge it returned to (0 = none, 1 = every node)
  earlyMinMs:      30 * 1000,           // 4.171.0: no early return sooner than this after a bridge is lost (a restarting bridge comes back first)
  earlySpreadMs:   10 * 60 * 1000,      // 4.171.0: each node draws its delay uniformly over this window (the stagger)
  earlyCooldownMs: 10 * 60 * 1000,      // 4.171.0: at most one early return per node in this long
  recentMax:       64,                  // 5.6: bounded set of recent attempts
  recentTtlMs:     6 * 60 * 60 * 1000,
  skewMs:          5 * 60 * 1000,       // 5.4: a timestamp this far ahead is refused
  maxAgeMs:        BRIDGE_ENTRY_MAX_AGE_MS,
  bookMax:         256,                 // the book is bounded like every other table
});

const isPosInt = (v) => Number.isSafeInteger(v) && v > 0;

/**
 * 4.166.0 THE STANDING BRIDGE (David 2026-12-08: "A node should check in with
 * a bridge on a regular basis no matter how many connections they have").
 *
 * A return used to give the bridge's channel back when it ended. After a
 * bridge restarted, no meshed node held it: the bridge could not carry an
 * offer into the mesh, and a newcomer at its door was handed the other
 * newcomers. On 2026-12-08 that stood for hours beside a relay mesh that was
 * whole, with every relay returning every 20 minutes.
 *
 * Now about one node in `keepOneIn` KEEPS the bridge it returned to. The
 * choice is a pure function of the two ids: no coordination, the same answer
 * at every return, and a different set of keepers for each bridge. A bridge
 * that restarts has a new id or no channel, and the next return of each of
 * its keepers puts the channel back.
 *
 * NOT a role and NOT routing: the bridge is one more peer in the table.
 */
export function keepsBridge(selfBig, bridgeBig, keepOneIn = BRIDGE_RETURN_DEFAULTS.keepOneIn) {
  if (typeof selfBig !== 'bigint' || typeof bridgeBig !== 'bigint') return false;
  if (!Number.isSafeInteger(keepOneIn) || keepOneIn <= 0) return false;
  if (keepOneIn === 1) return true;
  // Mix the two ids' low 64 bits, then fold: ids are hashes, the mix keeps one
  // node from being a keeper of every bridge.
  const m = 0xffffffffffffffffn;
  let x = ((selfBig & m) * 0x9e3779b97f4a7c15n + (bridgeBig & m)) & m;
  x ^= x >> 31n; x = (x * 0xbf58476d1ce4e5b9n) & m; x ^= x >> 29n;
  return (x % BigInt(keepOneIn)) === 0n;
}
const isWss = (u) => typeof u === 'string' && /^wss?:\/\/[^\s]+$/.test(u);

/** One phase per node, uniform over the period, drawn ONCE and kept. */
export function drawPhase(periodMs, rnd = Math.random) {
  if (!isPosInt(periodMs)) throw new TypeError('bridgeReturn.drawPhase: periodMs must be a positive integer');
  const r = rnd();
  if (!(r >= 0 && r < 1)) throw new RangeError('bridgeReturn.drawPhase: rnd() must be in [0, 1)');
  return Math.floor(r * periodMs);
}

/**
 * The next tick on the lattice `originMs + phaseMs + k·periodMs`, strictly
 * after `now`. A node that slept through ticks gets the NEXT one, never a
 * backlog: the mean interval stays the period and a fleet that wakes
 * together does not return together.
 */
export function nextTickAt({ originMs, phaseMs, periodMs, now }) {
  if (!isPosInt(periodMs)) throw new TypeError('bridgeReturn.nextTickAt: periodMs must be a positive integer');
  if (!Number.isFinite(originMs) || !Number.isFinite(now)) throw new TypeError('bridgeReturn.nextTickAt: originMs and now must be finite');
  if (!(Number.isSafeInteger(phaseMs) && phaseMs >= 0 && phaseMs < periodMs)) throw new RangeError('bridgeReturn.nextTickAt: phaseMs must be in [0, periodMs)');
  const first = originMs + phaseMs;
  if (now < first) return first;
  const k = Math.floor((now - first) / periodMs) + 1;
  return first + k * periodMs;
}

/** Is this directory timestamp inside the window a book accepts? */
export function entryTimestampOk(ts, now, { maxAgeMs = BRIDGE_RETURN_DEFAULTS.maxAgeMs, skewMs = BRIDGE_RETURN_DEFAULTS.skewMs } = {}) {
  if (typeof ts !== 'number' || !Number.isFinite(ts) || ts <= 0) return false;   // 0 never ages today
  if (ts > now + skewMs) return false;                                          // nor does the future
  return now - ts <= maxAgeMs;
}

/**
 * Which bridge may the timer dial, and in what state is each address.
 * Seeds never expire. `firstBridgeUrl` is fixed at construction and no
 * later call changes it.
 */
export class BridgeReturnPlan {
  constructor({ seeds = [], firstBridgeUrl = null, periodMs = BRIDGE_RETURN_DEFAULTS.periodMs, cooldownCeilMs = BRIDGE_RETURN_DEFAULTS.cooldownCeilMs } = {}) {
    if (!isPosInt(periodMs)) throw new TypeError('BridgeReturnPlan: periodMs must be a positive integer');
    if (!isPosInt(cooldownCeilMs)) throw new TypeError('BridgeReturnPlan: cooldownCeilMs must be a positive integer');
    if (!Array.isArray(seeds)) throw new TypeError('BridgeReturnPlan: seeds must be an array');
    for (const s of seeds) if (!isWss(s)) throw new TypeError(`BridgeReturnPlan: seed is not a ws(s) address: ${JSON.stringify(s)}`);
    if (firstBridgeUrl != null && !isWss(firstBridgeUrl)) throw new TypeError('BridgeReturnPlan: firstBridgeUrl is not a ws(s) address');
    this._seeds = Object.freeze([...new Set(seeds)]);
    this._first = firstBridgeUrl;
    this._periodMs = periodMs;
    this._ceilMs = cooldownCeilMs;
    this._fail = new Map();          // url → { n, until }
    Object.defineProperty(this, 'firstBridgeUrl', { value: firstBridgeUrl, writable: false, enumerable: true });
  }

  get seeds() { return this._seeds; }

  coolingUntil(url) { return this._fail.get(url)?.until ?? 0; }
  isCooling(url, now) { return this.coolingUntil(url) > now; }

  /**
   * The session's dial order: the pick, then (only if the pick fails) the
   * first bridge. `[]` means no address may be dialled this period.
   *
   *   - other seeds not cooling → one at random, then the first bridge as
   *     the fallback when it is not cooling;
   *   - no other seed usable → the first bridge alone, when it is not cooling.
   */
  pick(now, rnd = Math.random, { held = null } = {}) {
    // 4.167.0 A BRIDGE THIS NODE HAS LOST COMES FIRST (David 2026-12-08 "A node
    // should check in with a bridge on a regular basis"). The rule below never
    // picks the first bridge while another seed answers: it was written when a
    // node's first bridge was assumed held. On 2026-12-08 all 48 production
    // relays had the east bridge as their first bridge; it restarted, every
    // relay kept returning to the WEST bridge, and nobody went back to east.
    // The testnet run of 4.166.0 showed the same: three relays whose first
    // bridge restarted returned five times each to the other one.
    // With `held(url)` (does this node hold the bridge at that address now?),
    // a bridge that is NOT held is picked before any that is, the first bridge
    // included. When every bridge is held the old rule stands.
    if (typeof held === 'function') {
      const all = [...new Set([...(this._first != null ? [this._first] : []), ...this._seeds])].filter((u) => !this.isCooling(u, now));
      const lost = all.filter((u) => { try { return held(u) !== true; } catch { return true; } });
      if (lost.length > 0) {
        const r0 = rnd();
        if (!(r0 >= 0 && r0 < 1)) throw new RangeError('BridgeReturnPlan.pick: rnd() must be in [0, 1)');
        const chosen = lost[Math.floor(r0 * lost.length)];
        const fb = lost.find((u) => u !== chosen) ?? all.find((u) => u !== chosen);
        return fb !== undefined ? [chosen, fb] : [chosen];
      }
    }
    const others = this._seeds.filter((u) => u !== this._first && !this.isCooling(u, now));
    const firstOk = this._first != null && !this.isCooling(this._first, now);
    if (others.length === 0) return firstOk ? [this._first] : [];
    const r = rnd();
    if (!(r >= 0 && r < 1)) throw new RangeError('BridgeReturnPlan.pick: rnd() must be in [0, 1)');
    const chosen = others[Math.floor(r * others.length)];
    return firstOk ? [chosen, this._first] : [chosen];
  }

  /** A failed address cools for 1 period, then 2, then 4 …, to the ceiling. */
  recordFailure(url, now) {
    const prev = this._fail.get(url);
    const n = (prev?.n ?? 0) + 1;
    const ms = Math.min(this._ceilMs, this._periodMs * 2 ** Math.min(n - 1, 30));
    this._fail.set(url, { n, until: now + ms });
    return ms;
  }

  recordSuccess(url) { this._fail.delete(url); }

  snapshot(now) {
    return {
      firstBridgeUrl: this._first,
      seeds: this._seeds.length,
      cooling: [...this._fail].filter(([, v]) => v.until > now).map(([url, v]) => ({ url, failures: v.n, forMs: v.until - now })),
    };
  }
}

/**
 * A bounded memory of ids recently tried as the exploratory name. Bounded
 * on purpose: a lifetime "never held" filter on a fleet of a few dozen
 * nodes ends with every id excluded and the node deaf to the next split.
 */
export class RecentAttempts {
  constructor({ max = BRIDGE_RETURN_DEFAULTS.recentMax, ttlMs = BRIDGE_RETURN_DEFAULTS.recentTtlMs } = {}) {
    if (!isPosInt(max)) throw new TypeError('RecentAttempts: max must be a positive integer');
    if (!isPosInt(ttlMs)) throw new TypeError('RecentAttempts: ttlMs must be a positive integer');
    this._max = max; this._ttl = ttlMs; this._at = new Map();   // insertion order = age order
  }
  get size() { return this._at.size; }
  add(id, now) {
    const k = String(id);
    this._at.delete(k);
    this._at.set(k, now);
    while (this._at.size > this._max) this._at.delete(this._at.keys().next().value);
  }
  has(id, now) {
    const k = String(id);
    const at = this._at.get(k);
    if (at === undefined) return false;
    if (now - at > this._ttl) { this._at.delete(k); return false; }
    return true;
  }
}

/**
 * ONE exploratory name from a bridge's sample: not self, not held, not a
 * reserved bridge handle, not recently tried. `null` when the sample has
 * none; the session then ends with an empty-sample outcome, not a dial.
 */
export function chooseExploratory(sample, { self = null, isHeld = () => false, recent = null, now = Date.now(), rnd = Math.random, prefer = 'random' } = {}) {
  if (!Array.isArray(sample)) return null;
  const seen = new Set();
  const ok = [];
  for (const raw of sample) {
    if (typeof raw !== 'string' || raw.length === 0 || raw.length > 128) continue;
    if (raw.startsWith('c-self-')) continue;                 // the bridge's own handle is not a peer to explore
    const id = raw.toLowerCase();
    if (seen.has(id)) continue; seen.add(id);
    if (self != null && id === String(self).toLowerCase()) continue;
    if (isHeld(id)) continue;
    if (recent && recent.has(id, now)) continue;
    ok.push(id);
  }
  if (ok.length === 0) return null;
  // prefer 'first': the bridge's own order. A bridge that knows which of its
  // names are live puts them first (2.197.0: the peers it holds a channel to,
  // then its registry, whose ids may have left up to a day ago). The bridge
  // already draws each list at random, so taking the first eligible entry is
  // still a random draw among the live names, and it never picks a registry
  // id while a live one is offered.
  if (prefer === 'first') return ok[0];
  const r = rnd();
  if (!(r >= 0 && r < 1)) throw new RangeError('bridgeReturn.chooseExploratory: rnd() must be in [0, 1)');
  return ok[Math.floor(r * ok.length)];
}

/**
 * The book: verified directory entries kept across restarts, one record
 * per ADDRESS. It never holds a node id (a transport id is re-minted on
 * every start and must never be persisted). `author` is the directory
 * signer of the entry, kept so a later run can rule on listed authors.
 *
 * The book is never dialled by the timer in the first run.
 */
export class BridgeBook {
  constructor({ maxAgeMs = BRIDGE_RETURN_DEFAULTS.maxAgeMs, skewMs = BRIDGE_RETURN_DEFAULTS.skewMs, max = BRIDGE_RETURN_DEFAULTS.bookMax } = {}) {
    if (!isPosInt(maxAgeMs) || !isPosInt(skewMs) || !isPosInt(max)) throw new TypeError('BridgeBook: maxAgeMs, skewMs and max must be positive integers');
    this._maxAge = maxAgeMs; this._skew = skewMs; this._max = max;
    this._byUrl = new Map();
    this.refused = { malformed: 0, timestamp: 0, older: 0, full: 0 };
  }

  get size() { return this._byUrl.size; }

  /**
   * Take one entry as received from the directory topic. Returns true when
   * the book changed. An entry is refused when it is malformed, when its
   * timestamp is 0, ahead of the clock by more than the skew, or older than
   * the age limit, and when the book already holds a newer one for the
   * address. A replay is a sequence of these calls: an entry that is absent
   * from a replay removes nothing.
   */
  ingest(msg, { author = null, now = Date.now() } = {}) {
    const e = validateBridgeEntry(msg);
    if (!e) { this.refused.malformed++; return false; }
    if (!entryTimestampOk(e.ts, now, { maxAgeMs: this._maxAge, skewMs: this._skew })) { this.refused.timestamp++; return false; }
    const prev = this._byUrl.get(e.url);
    if (prev && prev.ts >= e.ts) { this.refused.older++; return false; }
    if (!prev && this._byUrl.size >= this._max) {
      this.prune(now);
      if (this._byUrl.size >= this._max) { this.refused.full++; return false; }
    }
    const rec = { url: e.url, lat: e.lat, lng: e.lng, label: e.label, ver: e.ver, ts: e.ts, author: typeof author === 'string' ? author.slice(0, 128) : null };
    if (e.turn) rec.turn = e.turn;
    this._byUrl.set(e.url, rec);
    return true;
  }

  /** Drop what has aged out. Checked again at every read, so a book loaded
   *  from disk after a long stop offers nothing stale. */
  prune(now = Date.now()) {
    let n = 0;
    for (const [url, rec] of this._byUrl) {
      if (!entryTimestampOk(rec.ts, now, { maxAgeMs: this._maxAge, skewMs: this._skew })) { this._byUrl.delete(url); n++; }
    }
    return n;
  }

  /** The live entries, newest first. */
  entries(now = Date.now()) {
    this.prune(now);
    return [...this._byUrl.values()].sort((a, b) => b.ts - a.ts).map((r) => ({ ...r }));
  }

  toJSON() { return { v: 1, entries: [...this._byUrl.values()].map((r) => ({ ...r })) }; }

  /**
   * Load a saved book. Every record passes the same checks as a received
   * entry, so a hand-edited or corrupt file cannot plant a timestamp that
   * never ages or anything that is not an address record.
   */
  load(saved, { now = Date.now() } = {}) {
    if (!saved || typeof saved !== 'object' || saved.v !== 1 || !Array.isArray(saved.entries)) return 0;
    let n = 0;
    for (const r of saved.entries.slice(0, this._max * 2)) {
      if (r && typeof r === 'object' && this.ingest(r, { author: r.author ?? null, now })) n++;
    }
    return n;
  }
}

/**
 * The four outcomes a return is counted under (5.7), plus the two ways it
 * ends before any of them. A session reports exactly one.
 */
export const RETURN_OUTCOMES = Object.freeze([
  'no-address',       // nothing may be dialled this period
  'no-hello',         // no bridge answered inside the bound
  'hello',            // a bridge answered; the sample was empty or unusable
  'usable-sample',    // an exploratory name was chosen and dialled
  'candidate-bound',  // that name bound and authenticated
  'released',         // the trial released the candidate
  'promoted',         // the trial promoted it
]);

/** Counters of a node's returns, one row per outcome and per address. */
export class ReturnStats {
  constructor() {
    this.sessions = 0; this.skippedOverlap = 0;
    this.outcomes = Object.fromEntries(RETURN_OUTCOMES.map((o) => [o, 0]));
    this.byUrl = new Map();      // url → { attempts, hellos, timeouts, fallbackTo }
  }
  _row(url) { let r = this.byUrl.get(url); if (!r) { r = { attempts: 0, hellos: 0, timeouts: 0, fallbackTo: 0 }; this.byUrl.set(url, r); } return r; }
  attempt(url, { fallback = false } = {}) { const r = this._row(url); r.attempts++; if (fallback) r.fallbackTo++; }
  hello(url) { this._row(url).hellos++; }
  timeout(url) { this._row(url).timeouts++; }
  end(outcome) {
    if (!(outcome in this.outcomes)) throw new RangeError(`ReturnStats.end: unknown outcome ${outcome}`);
    this.sessions++; this.outcomes[outcome]++;
  }
  snapshot() { return { sessions: this.sessions, skippedOverlap: this.skippedOverlap, outcomes: { ...this.outcomes }, byUrl: Object.fromEntries([...this.byUrl].map(([u, r]) => [u, { ...r }])) }; }
}
