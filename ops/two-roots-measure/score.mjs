// two-roots-measure / score.mjs
// =====================================================================
// Reads what a run left behind and says what happened, per hand-over round.
// PURE: lines in, objects out. It starts nothing and connects to nothing.
//
// SOURCES
//   relay log lines   "[YYYY-MM-DD HH:MM:SS] pubsub:<event> {json}"
//                     The stamp is WHOLE SECONDS. merge-frame,
//                     merge-frame-applied and merge-sweep also carry `at` in
//                     ms and that is used when present; every other row is
//                     known to within a second, and an interval built on one
//                     says so (`resMs: 1000`).
//   fault-switch rows the JSONL the switch writes (pass, drop, delay,
//                     release, discard).
//
// A ROUND is one (topic, round id). It is counted ONCE, whichever relay
// logged it. Rounds that completed and rounds the stall clock ended are
// reported side by side: a largest gap read from survivors alone would hide
// every round the bound cut short.
// =====================================================================

const LINE = /^\[(\d{4})-(\d\d)-(\d\d) (\d\d):(\d\d):(\d\d)\] (?:pubsub:)?([a-z0-9-]+) (\{.*\})\s*$/;

/** One relay log line -> { t, ev, ctx, relay } or null. `stampOffsetMin` is the log clock's offset from UTC (0 when the relay logs UTC). */
export function parseRelayLine(line, relay, stampOffsetMin = 0) {
  const m = LINE.exec(line); if (!m) return null;
  let ctx; try { ctx = JSON.parse(m[8]); } catch { return null; }
  const t = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]) - stampOffsetMin * 60_000;
  return { t, ev: m[7], ctx, relay };
}
export const parseRelayLog = (text, relay, off = 0) => text.split('\n').map((l) => parseRelayLine(l, relay, off)).filter(Boolean);

/** Observation-log rows (fault-switch.mjs installObservationLog) -> the same shape, with ms times LABELLED as observation times. */
export function parseObsLog(text, relay) {
  const out = [];
  for (const l of text.split('\n')) { if (!l.trim()) continue; let r; try { r = JSON.parse(l); } catch { continue; } if (!Number.isFinite(r?.obsAt) || typeof r.ev !== 'string') continue; out.push({ t: r.obsAt, ev: r.ev.replace(/^pubsub:/, ''), ctx: r.ctx ?? {}, relay, obs: true }); }
  return out;
}
/**
 * Is an interval above a threshold? When the interval's resolution spans the
 * threshold the answer is INCONCLUSIVE, and it is reported as that.
 */
export function judge(interval, thresholdMs) {
  if (!interval) return { verdict: 'not-measured', thresholdMs };
  const lo = interval.ms - interval.resMs, hi = interval.ms + interval.resMs;
  return { verdict: lo > thresholdMs ? 'above' : (hi < thresholdMs ? 'below' : 'inconclusive'), ms: interval.ms, resMs: interval.resMs, thresholdMs, timeKind: interval.timeKind ?? null };
}

const STEPS = ['merge-offer', 'merge-pull-start', 'merge-bound', 'merge-frame', 'merge-frame-applied', 'merge-step5', 'merge-complete', 'merge-closed'];
// A row's time: the kernel's own ms time when the row carries one; else the observation time (ms) when the row came from the
// observation log; else the relay log's whole-second stamp.
const at = (r) => (Number.isFinite(r.ctx?.at) ? r.ctx.at : r.t);
const res = (r) => (Number.isFinite(r.ctx?.at) || r.obs ? 1 : 1000);
const kind = (r) => (Number.isFinite(r.ctx?.at) ? 'kernel' : (r.obs ? 'observation' : 'log-stamp'));
const worst = (a, b) => (['log-stamp', 'observation', 'kernel'].find((k) => kind(a) === k || kind(b) === k));

/** Every round seen in `rows`, in order of first appearance. */
export function scoreRounds(rows) {
  const by = new Map();
  for (const r of rows) {
    const corr = r.ctx?.corr; const topic = r.ctx?.topic;
    if (typeof corr !== 'string' || typeof topic !== 'string' || !r.ev.startsWith('merge-')) continue;
    const key = `${topic}|${corr}`;
    if (!by.has(key)) by.set(key, { topic, corr, rows: [] });
    by.get(key).rows.push(r);
  }
  const out = [];
  for (const R of by.values()) {
    // ONE SOURCE PER RELAY. A relay's rows may arrive from its log AND its observation log. Rows are
    // never matched by content (two frames of one round can carry identical fields): where a relay has
    // observation rows for this round, its log-stamp rows for the round are set aside whole.
    const hasObs = new Set(R.rows.filter((r) => r.obs).map((r) => r.relay));
    const rs = R.rows.filter((r) => r.obs || !hasObs.has(r.relay)).sort((a, b) => at(a) - at(b));
    const of = (ev) => rs.filter((r) => r.ev === ev);
    const first = (ev) => of(ev)[0] ?? null;
    const sent = of('merge-frame'), applied = of('merge-frame-applied');
    const bound = first('merge-bound'), step5 = first('merge-step5'), complete = first('merge-complete');
    const gap = (a, b) => (a && b ? { ms: at(b) - at(a), resMs: Math.max(res(a), res(b)), timeKind: worst(a, b) } : null);
    const maxGap = (list) => { let g = null; for (let i = 1; i < list.length; i++) { const d = at(list[i]) - at(list[i - 1]); if (!g || d > g.ms) g = { ms: d, resMs: Math.max(res(list[i]), res(list[i - 1])), timeKind: worst(list[i], list[i - 1]), afterFrame: i }; } return g; };
    const abort = first('merge-abort'), pullStalled = first('merge-pull-stalled'), offerTimeout = first('merge-offer-timeout');
    let end = 'open';
    if (complete || (step5 && first('merge-closed'))) end = 'complete';
    else if (abort?.ctx?.why === 'stalled') end = 'stalled-at-old-root';
    else if (pullStalled) end = 'stalled-at-new-root';
    else if (offerTimeout) end = 'offer-unanswered';
    else if (abort) end = `aborted:${abort.ctx?.why ?? 'unknown'}`;
    else if (step5) end = 'stepped-down-unclosed';
    // the sweep that ended a stalled round, and the one before it: a gap is never reported without them
    const sweeps = of('merge-sweep');
    const endRow = abort ?? pullStalled ?? null;
    const sweepAtEnd = endRow ? sweeps.filter((s) => at(s) <= at(endRow) + 1000).slice(-2).map((s) => ({ side: s.ctx.side, at: s.ctx.at, idleMs: s.ctx.idleMs, boundMs: s.ctx.boundMs })) : [];
    out.push({
      topic: R.topic, corr: R.corr, end,
      relays: [...new Set(rs.map((r) => r.relay))],
      firstMissing: STEPS.find((s) => !first(s)) ?? null,
      framesSent: sent.length, framesApplied: applied.length,
      // the three intervals the stall clock bounds
      boundToFirstFrame: gap(bound, sent[0] ?? null),
      maxSendGap: maxGap(sent),
      maxApplyGap: maxGap(applied),
      lastFrameToStep5: gap(sent[sent.length - 1] ?? null, step5),
      step5: !!step5, movedRoot: !!step5,
      stalledIdleMs: abort?.ctx?.why === 'stalled' ? (sweepAtEnd.slice(-1)[0]?.idleMs ?? null) : (pullStalled?.ctx?.idleMs ?? null),
      sweepAtEnd,
      unanswered: offerTimeout ? { n: offerTimeout.ctx.unanswered ?? null, sinceMs: offerTimeout.ctx.sinceMs ?? null } : null,
      closedAgain: of('merge-closed-again').length, completionUnclosed: of('merge-completion-unclosed').length, stale: of('merge-stale').map((r) => r.ctx.why),
      startedAt: at(rs[0]), endedAt: at(rs[rs.length - 1]),
    });
  }
  return out;
}

/** The run's figures: completed against stalled, and the largest of each interval AMONG COMPLETED rounds, each with its resolution. */
export function summarize(rounds) {
  const done = rounds.filter((r) => r.end === 'complete');
  const largest = (k) => done.map((r) => r[k]).filter(Boolean).sort((a, b) => b.ms - a.ms)[0] ?? null;
  const ends = {}; for (const r of rounds) ends[r.end] = (ends[r.end] || 0) + 1;
  const moves = {}; for (const r of rounds) if (r.movedRoot) moves[r.topic] = (moves[r.topic] || 0) + 1;
  return { rounds: rounds.length, ends, completed: done.length, endedByStallClock: (ends['stalled-at-old-root'] || 0) + (ends['stalled-at-new-root'] || 0),
    largest: { boundToFirstFrame: largest('boundToFirstFrame'), sendGap: largest('maxSendGap'), applyGap: largest('maxApplyGap'), lastFrameToStep5: largest('lastFrameToStep5') },
    rootMovesPerTopic: moves, oneFrameRounds: done.filter((r) => r.framesSent <= 1).length };   // a one-frame round has NO frame-to-frame gap
}

/**
 * Zero-root and several-root intervals for one topic, from the relays' own
 * root-transition rows. `initialRoots` is the set of relays that were root at
 * `from` (read by the controller's census); without it the state before each
 * relay's first row is UNKNOWN and no interval is claimed before then.
 * Resolution: one second.
 */
export function rootIntervals(rows, topic, { from, to, initialRoots = null } = {}) {
  const tr = rows.filter((r) => r.ev === 'root-transition' && r.ctx?.topic === topic && r.t >= from && r.t <= to).sort((a, b) => a.t - b.t);
  const state = new Set(initialRoots ?? []);
  let known = initialRoots !== null; let cursor = from;
  const zero = [], several = [];
  const close = (until) => { if (!known || until <= cursor) return; const n = state.size; if (n === 0) zero.push({ from: cursor, to: until, ms: until - cursor }); else if (n > 1) several.push({ from: cursor, to: until, ms: until - cursor, n }); };
  for (const r of tr) {
    close(r.t);
    if (r.ctx.isRoot) state.add(r.relay); else state.delete(r.relay);
    known = known || true; cursor = r.t;
  }
  close(to);
  const max = (l) => l.reduce((m, x) => Math.max(m, x.ms), 0);
  return { transitions: tr.length, zero, several, maxZeroMs: max(zero), maxSeveralMs: max(several), rootsAtEnd: [...state], resMs: 1000, knownFrom: initialRoots !== null ? from : (tr[0]?.t ?? null) };
}

/** What the switch did, with DELAY and ERASURE kept apart, per direction (the target) and frame type. */
export function faultSummary(faultRows) {
  const by = {};
  for (const r of faultRows) {
    const k = `${r.to}|${r.type}${r.sync ? '|sync' : ''}`;   // ordinary sync rows (the paired control) are never mixed with hand-over frames
    by[k] = by[k] || { to: r.to, type: r.type, sync: r.sync === true, decided: 0, passed: 0, dropped: 0, delayed: 0, released: 0, discarded: 0, dropWhy: {}, waits: [] };
    const b = by[k];
    if (r.action === 'pass') { b.decided++; b.passed++; }
    else if (r.action === 'drop') { b.decided++; b.dropped++; b.dropWhy[r.why] = (b.dropWhy[r.why] || 0) + 1; }
    else if (r.action === 'delay') { b.decided++; b.delayed++; }
    else if (r.action === 'release') { b.released++; b.waits.push(r.delayMs); }
    else if (r.action === 'discard') b.discarded++;
  }
  const rowsOut = Object.values(by).map((b) => ({ ...b, minWaitMs: b.waits.length ? Math.min(...b.waits) : null, maxWaitMs: b.waits.length ? Math.max(...b.waits) : null, waits: undefined }));
  const tot = (k) => rowsOut.reduce((n, b) => n + b[k], 0);
  return { byDirection: rowsOut, erasure: { frames: tot('dropped'), unit: 'frame' }, delay: { frames: tot('delayed'), released: tot('released'), discarded: tot('discarded') }, decided: tot('decided'), accounted: tot('delayed') === tot('released') + tot('discarded') };
}
