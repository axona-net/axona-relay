#!/usr/bin/env node
// Local validation of score.mjs. Synthetic relay lines in the relay's own
// format, plus REAL rows from two managers of the kernel under test.
//   node ops/two-roots-measure/test-score.mjs /abs/path/to/kernel-worktree
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseRelayLine, parseRelayLog, parseObsLog, judge, scoreRounds, summarize, rootIntervals, faultSummary } from './score.mjs';
import { createFaultSwitch, installObservationLog } from './fault-switch.mjs';

const K = process.argv[2];
if (!K) { console.error('usage: test-score.mjs <kernel worktree>'); process.exit(2); }
let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const stamp = (ms) => { const d = new Date(ms); const p = (n) => String(n).padStart(2, '0'); return `[${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())} ${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}]`; };
const line = (ms, ev, ctx) => `${stamp(ms)} pubsub:${ev} ${JSON.stringify(ctx)}`;
const T0 = Date.UTC(2026, 11, 23, 20, 0, 0);
console.log('test-score: reading a run from relay log lines and fault-switch rows (no network)');

{ // 1 the line format
  const a = parseRelayLine('[2026-12-23 19:53:37] pubsub:root-transition {"topic":"800c1cb15246","isRoot":true,"why":"terminal-promote","subs":0,"kids":0}', 'b1-1');
  const bad = [parseRelayLine('[2026-12-23 19:53:37] relay started', 'x'), parseRelayLine('[2026-12-23 19:53:37] pubsub:merge-frame {not json', 'x'), parseRelayLine('', 'x')];
  check('1 a relay log line in the relay\'s own format is read to its event, its fields, its relay and its time in UTC to the second; a line that is not an event row, or whose fields do not parse, is skipped and never guessed at',
    a && a.ev === 'root-transition' && a.ctx.isRoot === true && a.relay === 'b1-1' && a.t === Date.UTC(2026, 11, 23, 19, 53, 37) && bad.every((x) => x === null), JSON.stringify(a));
}
{ // 2 a completed round and a stalled one, side by side
  const c1 = 'aaaaaaaa', c2 = 'bbbbbbbb', t = 'tttttttttttt';
  const L = [   // loser = b1-1
    line(T0, 'merge-offer', { topic: t, corr: c1 }), line(T0 + 1000, 'merge-bound', { topic: t, corr: c1 }),
    line(T0 + 1000, 'merge-frame', { topic: t, corr: c1, more: true, at: T0 + 1400, sincePrevMs: 400 }),
    line(T0 + 13000, 'merge-frame', { topic: t, corr: c1, more: true, at: T0 + 13400, sincePrevMs: 12000 }),
    line(T0 + 14000, 'merge-frame', { topic: t, corr: c1, more: false, at: T0 + 14100, sincePrevMs: 700 }),
    line(T0 + 16000, 'merge-step5', { topic: t, corr: c1 }), line(T0 + 17000, 'merge-closed', { topic: t, corr: c1 }),
    // the second round: bound, one frame, then nothing; ended by the old root's sweep
    line(T0 + 60000, 'merge-offer', { topic: t, corr: c2 }), line(T0 + 61000, 'merge-bound', { topic: t, corr: c2 }),
    line(T0 + 61000, 'merge-frame', { topic: t, corr: c2, more: true, at: T0 + 61200, sincePrevMs: 200 }),
    line(T0 + 90000, 'merge-sweep', { topic: t, corr: c2, side: 'loser', at: T0 + 90200, idleMs: 29000, boundMs: 30000 }),
    line(T0 + 95000, 'merge-sweep', { topic: t, corr: c2, side: 'loser', at: T0 + 95200, idleMs: 34000, boundMs: 30000 }),
    line(T0 + 95000, 'merge-abort', { topic: t, corr: c2, why: 'stalled' }),
  ].join('\n');
  const W = [   // winner = b2-1
    line(T0, 'merge-pull-start', { topic: t, corr: c1 }),
    line(T0 + 1000, 'merge-frame-applied', { topic: t, corr: c1, n: 1, at: T0 + 1600, sincePrevMs: 600 }),
    line(T0 + 13000, 'merge-frame-applied', { topic: t, corr: c1, n: 2, at: T0 + 13700, sincePrevMs: 12100 }),
    line(T0 + 14000, 'merge-frame-applied', { topic: t, corr: c1, n: 3, at: T0 + 14300, sincePrevMs: 600 }),
    line(T0 + 17000, 'merge-complete', { topic: t, corr: c1 }),
    line(T0 + 60000, 'merge-pull-start', { topic: t, corr: c2 }),
    line(T0 + 61000, 'merge-frame-applied', { topic: t, corr: c2, n: 1, at: T0 + 61400, sincePrevMs: 400 }),
  ].join('\n');
  const rows = [...parseRelayLog(L, 'b1-1'), ...parseRelayLog(W, 'b2-1')];
  const rounds = scoreRounds(rows), [r1, r2] = rounds, sum = summarize(rounds);
  check('2 TWO ROUNDS, EACH COUNTED ONCE though two relays logged them. The completed one: three frames sent and applied, the largest gap between sends 12 000 ms and between applies 12 100 ms (both from ms times), bound-to-first-frame 400 ms and last-frame-to-step-5 1 900 ms (each marked as known only to the second), the root moved once',
    rounds.length === 2 && r1.end === 'complete' && r1.relays.length === 2 && r1.framesSent === 3 && r1.framesApplied === 3 && r1.maxSendGap.ms === 12000 && r1.maxSendGap.resMs === 1 && r1.maxApplyGap.ms === 12100 && r1.boundToFirstFrame.ms === 400 && r1.boundToFirstFrame.resMs === 1000 && r1.lastFrameToStep5.ms === 1900 && r1.lastFrameToStep5.resMs === 1000 && r1.movedRoot && r1.firstMissing === null,
    JSON.stringify(r1));
  check('2b the STALLED one is not dropped from the report: ended by the old root\'s stall clock, first missing step is step 5, the root did not move, and it carries the two sweeps around its end (idle 29 000 ms: not yet; idle 34 000 ms: ended), so the gap is never quoted without the sweep phase. The summary counts one completed and one ended by the stall clock, and takes its largest gaps from the completed round only',
    r2.end === 'stalled-at-old-root' && r2.firstMissing === 'merge-step5' && r2.movedRoot === false && r2.sweepAtEnd.length === 2 && r2.sweepAtEnd[0].idleMs === 29000 && r2.sweepAtEnd[1].idleMs === 34000 && r2.stalledIdleMs === 34000
    && sum.rounds === 2 && sum.completed === 1 && sum.endedByStallClock === 1 && sum.largest.sendGap.ms === 12000 && sum.rootMovesPerTopic[t] === 1,
    JSON.stringify({ r2, sum }));
}
{ // 3 other endings
  const t = 'uuuuuuuuuuuu';
  const rows = parseRelayLog([
    line(T0, 'merge-offer', { topic: t, corr: 'c1c1c1c1' }), line(T0 + 15000, 'merge-offer-timeout', { topic: t, corr: 'c1c1c1c1', unanswered: 3, sinceMs: 45000 }),
    line(T0, 'merge-pull-start', { topic: t, corr: 'c2c2c2c2' }), line(T0 + 35000, 'merge-pull-stalled', { topic: t, corr: 'c2c2c2c2', idleMs: 31000, framesIn: 0 }),
    line(T0, 'merge-offer', { topic: t, corr: 'c3c3c3c3' }), line(T0 + 1000, 'merge-bound', { topic: t, corr: 'c3c3c3c3' }), line(T0 + 1000, 'merge-frame', { topic: t, corr: 'c3c3c3c3', more: false, at: T0 + 1100 }), line(T0 + 2000, 'merge-step5', { topic: t, corr: 'c3c3c3c3' }),
    line(T0 + 9000, 'merge-completion-unclosed', { topic: t, corr: 'c3c3c3c3' }),
  ].join('\n'), 'b1-2');
  const ends = Object.fromEntries(scoreRounds(rows).map((r) => [r.corr, r]));
  const sum = summarize(Object.values(ends));
  check('3 the other endings keep their own names: an offer nobody answered (with its count 3 and 45 000 ms), a round ended by the NEW root\'s stall clock (idle 31 000 ms, no frame in), and a round whose old root stepped down but which was never closed. None counts as completed; a one-frame round has no frame-to-frame gap and reports none',
    ends.c1c1c1c1.end === 'offer-unanswered' && ends.c1c1c1c1.unanswered.n === 3 && ends.c1c1c1c1.unanswered.sinceMs === 45000 && ends.c2c2c2c2.end === 'stalled-at-new-root' && ends.c2c2c2c2.stalledIdleMs === 31000 && ends.c3c3c3c3.end === 'stepped-down-unclosed' && ends.c3c3c3c3.completionUnclosed === 1 && ends.c3c3c3c3.maxSendGap === null && sum.completed === 0 && sum.endedByStallClock === 1,
    JSON.stringify(Object.values(ends).map((r) => [r.corr, r.end])));
}
{ // 4 zero-root and two-root intervals
  const t = 'vvvvvvvvvvvv';
  const rows = [
    ...parseRelayLog([line(T0 + 10000, 'root-transition', { topic: t, isRoot: false, why: 'merge-step5' }), line(T0 + 100000, 'root-transition', { topic: t, isRoot: true, why: 'terminal-promote' })].join('\n'), 'b1-1'),
    ...parseRelayLog([line(T0 + 14000, 'root-transition', { topic: t, isRoot: true, why: 'merge-stage-promoted' }), line(T0 + 130000, 'root-transition', { topic: t, isRoot: false, why: 'merge-step5' }), line(T0 + 50000, 'root-transition', { topic: 'other0000000', isRoot: true })].join('\n'), 'b2-1'),
  ];
  const known = rootIntervals(rows, t, { from: T0, to: T0 + 200000, initialRoots: new Set(['b1-1']) });
  const unknown = rootIntervals(rows, t, { from: T0, to: T0 + 200000 });
  check('4 ROOT INTERVALS from the relays\' own rows, to the second: one root, then NONE for 4 000 ms (the old root stepped down before the new one took over), one again, then TWO for 30 000 ms, then one. Another topic\'s row is ignored. Without the census of who was root at the start, nothing is claimed before the first row',
    known.zero.length === 1 && known.zero[0].ms === 4000 && known.several.length === 1 && known.several[0].ms === 30000 && known.several[0].n === 2 && known.maxZeroMs === 4000 && known.rootsAtEnd.join() === 'b1-1' && known.transitions === 4 && known.resMs === 1000
    && unknown.knownFrom === T0 + 10000 && unknown.zero.every((z) => z.from >= T0 + 10000),
    JSON.stringify({ known: { zero: known.zero, several: known.several, end: known.rootsAtEnd }, unknownFrom: unknown.knownFrom - T0, uz: unknown.zero }));
}
{ // 5 delay and erasure apart
  const f = faultSummary([
    { action: 'delay', why: 'delay', type: 'pubsub:replayup', to: 'bbbbbbbbbb', delayMs: 200 }, { action: 'release', why: 'due', type: 'pubsub:replayup', to: 'bbbbbbbbbb', delayMs: 203 },
    { action: 'delay', why: 'delay', type: 'pubsub:replayup', to: 'bbbbbbbbbb', delayMs: 200 }, { action: 'discard', why: 'control-removed', type: 'pubsub:replayup', to: 'bbbbbbbbbb', delayMs: null },
    { action: 'drop', why: 'loss', type: 'pubsub:pullup', to: 'aaaaaaaaaa', delayMs: null }, { action: 'drop', why: 'burst', type: 'pubsub:pullup', to: 'aaaaaaaaaa', delayMs: null }, { action: 'pass', why: 'eligible', type: 'pubsub:pullup', to: 'aaaaaaaaaa', delayMs: 0 },
  ]);
  const toB = f.byDirection.find((b) => b.to === 'bbbbbbbbbb'), toA = f.byDirection.find((b) => b.to === 'aaaaaaaaaa');
  check('5 DELAY AND ERASURE ARE SCORED APART, per direction and frame type: two frames delayed toward B, one released after 203 ms and one discarded; two frames ERASED toward A (one loss, one burst; the unit is a frame) and one passed. Five decisions for five emissions, and every delayed frame is accounted for',
    f.decided === 5 && f.erasure.frames === 2 && f.erasure.unit === 'frame' && f.delay.frames === 2 && f.delay.released === 1 && f.delay.discarded === 1 && f.accounted === true && toB.minWaitMs === 203 && toA.dropWhy.loss === 1 && toA.dropWhy.burst === 1 && toA.passed === 1,
    JSON.stringify(f));
}
{ // 6 REAL rows from the kernel under test
  const { splitScene, idHex } = await import(pathToFileURL(join(K, 'test/lib/mergeFixture.mjs')).href);
  const { AxonaManager } = await import(pathToFileURL(join(K, 'src/pubsub/AxonaManager.js')).href);
  const sw = createFaultSwitch({ controlPath: null });
  const seen = []; const unObs = installObservationLog(AxonaManager, { sink: (row) => seen.push(row) });
  const S = await splitScene('score-real', { wOpts: { cutover: true }, lOpts: { cutover: true } });
  S.wRole.epoch = 5; S.lRole.epoch = 6; S.W.am.saturated = () => false; S.Ln.am.saturated = () => false;
  for (let k = 10; k < 16; k++) await S.stamp(S.W, k, 20_000);
  S.W.am._mergeCandidate(S.Lt.topicId, idHex(S.lId).toLowerCase(), 6, 'beacon'); await S.fab.settle();
  const EVS = ['merge-offer', 'merge-pull-start', 'merge-bound', 'merge-frame', 'merge-frame-applied', 'merge-step5', 'merge-complete', 'merge-closed', 'merge-abort', 'merge-sweep'];
  const asLines = (node, relay) => parseRelayLog(EVS.flatMap((ev) => S.logs(node, ev).map((l) => line(Date.now(), ev, l.ctx))).join('\n'), relay);
  const rounds = scoreRounds([...asLines(S.W, 'old-root'), ...asLines(S.Ln, 'new-root')]);
  const r = rounds[0];
  check('6 REAL ROWS: one hand-over between two managers of the kernel under test, its log rows written as relay lines and read back: ONE round, complete, seen at both relays, the same number of frames sent as applied (three or more), no step missing, the root moved once',
    rounds.length === 1 && r.end === 'complete' && r.relays.length === 2 && r.framesSent >= 3 && r.framesSent === r.framesApplied && r.firstMissing === null && r.movedRoot === true,
    JSON.stringify(rounds.map((x) => ({ end: x.end, sent: x.framesSent, applied: x.framesApplied, missing: x.firstMissing, relays: x.relays }))));
  unObs();
  // the same hand-over read from the OBSERVATION log alone
  const obsRows = parseObsLog(seen.map((r2) => JSON.stringify(r2)).join('\n'), 'both');
  const o = scoreRounds(obsRows)[0];
  // and from both sources at once: one round, not two, and no row counted twice
  const both = scoreRounds([...asLines(S.W, 'both'), ...asLines(S.Ln, 'both'), ...obsRows])[0];
  check('6b THE OBSERVATION LOG: the same hand-over, read from rows stamped in ms when this process saw the kernel log them. The round reads the same (complete, same frames), and the two intervals that the relay log knows only to the second are now known to the millisecond and LABELLED as observation times, never as times the kernel recorded. Read from both sources together it is still ONE round with each frame counted once',
    !!o && o.end === 'complete' && o.framesSent === r.framesSent && o.framesApplied === r.framesApplied && o.boundToFirstFrame.resMs === 1 && o.lastFrameToStep5.resMs === 1 && o.lastFrameToStep5.timeKind === 'observation' && o.maxSendGap.timeKind === 'kernel'
    && both.framesSent === r.framesSent && both.framesApplied === r.framesApplied && seen.every((s2) => /^(merge-|root-transition|root-verify-demote|split-union-pull)/.test(s2.ev)) && seen.some((s2) => s2.ev === 'root-transition'),
    JSON.stringify({ o: o && { end: o.end, sent: o.framesSent, b: o.boundToFirstFrame, l: o.lastFrameToStep5 }, both: both && [both.framesSent, both.framesApplied], seen: seen.length }));
  sw.stop();
}
{ // 7 a threshold inside the resolution is inconclusive
  const v = (ms, resMs) => judge({ ms, resMs }, 15000).verdict;
  check('7 THRESHOLDS: 14 600 ms known to the second against a 15 000 ms threshold is INCONCLUSIVE (the true value may be either side), as is 15 400 ms; 13 900 ms is below and 16 100 ms is above. Known to the millisecond, 14 600 is below and 15 400 is above. An interval that was never measured says so',
    v(14600, 1000) === 'inconclusive' && v(15400, 1000) === 'inconclusive' && v(13900, 1000) === 'below' && v(16100, 1000) === 'above' && v(14600, 1) === 'below' && v(15400, 1) === 'above' && judge(null, 15000).verdict === 'not-measured',
    JSON.stringify([v(14600, 1000), v(15400, 1000), v(13900, 1000), v(16100, 1000)]));
}
console.log(`\ntest-score: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
