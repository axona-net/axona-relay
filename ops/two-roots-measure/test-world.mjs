// two-roots-measure / test-world.mjs
// A fake world for controller.mjs: a clock that moves only when slept, and drivers whose behaviour `o` fixes.
// Anything not fixed is the well-behaved value. No kernel, no network, no process.
export const TOPIC = 'aaaaaaaaaaaa';
export const A_ID = 'a1a1a1a1a1', B_ID = 'b2b2b2b2b2';                 // the root on side A, the root on side B (the expected survivor)
export const RUN = { id: '0', kind: 'check', fault: { dropPct: 0, delayMs: 0 }, setupMs: 5_000, cutMs: 60_000, edgeBudgetMs: 600_000, budgetMs: 120_000, settleMs: 2_000, cleanMs: 5_000, probeMs: 5_000, cleanupMs: 5_000, checkMs: 5000, pollMs: 500 };
export const CLEANUPS = new Set(['clearControl', 'linkRelease']);
export const rng = (seed) => { let s = seed >>> 0 || 1; return () => { s ^= s << 13; s >>>= 0; s ^= s >>> 17; s ^= s << 5; s >>>= 0; return s / 4294967296; }; };

export function world(o = {}) {
  const w = { t: 0, log: [], frameOn: false, linkCut: false, stoppedAt: null, firstSole: false, sawChange: false, releasedAt: null,
    stopAtCall: null, stopIn: null, throwAt: null, breakAt: null, splits: true, sides: ['A', 'B'], ids: [A_ID, B_ID], edgeAfterMs: 4000, healAfterMs: 3000, flapAtMs: null, assisted: false,
    ackRelease: true, releaseThrows: false, clearThrows: false, finalReleaseNack: false, evidenceComplete: true, rows: true, roundsDiffer: false, reconcileOk: true,
    reconcile: null, suspect: { known: true, rebinds: 0, unbound: 0, paths: 0 }, noSuspectDriver: false, expectedRoot: B_ID, soleFlip: false, costMs: {}, ...o };
  let calls = 0, soleReads = 0;
  // every driver call: counted, logged, may cost time (costMs[name]), may throw, may be where a stop first becomes visible (stopIn)
  const call = (name) => { calls++; w.log.push(name); if (w.costMs[name]) w.t += w.costMs[name]; if (w.stopIn === name) w.stopNow = true; if (w.throwAt === name) throw new Error(`${name} failed`); };
  // w.real: the clock is the machine's and sleeps are real (for the hard-deadline cases). Otherwise time moves only when slept or spent.
  const T = () => (w.real ? performance.now() : w.t);
  const now = T; const sleep = w.real ? (ms) => new Promise((r) => setTimeout(r, ms)) : async (ms) => { w.t += ms; };
  const split = () => [{ id: w.ids[0], side: w.sides[0] }, { id: w.ids[1], side: w.sides[1] }];
  const rootsVal = () => {
    if (!(w.linkCutEver && w.wrote && w.splits)) return [{ id: B_ID, side: 'B' }];
    if (w.releasedAt === null) return split();
    const since = T() - w.releasedAt;
    if (since < w.edgeAfterMs + w.healAfterMs) return split();
    if (w.flapAtMs !== null && since >= w.edgeAfterMs + w.healAfterMs + w.flapAtMs) return split();
    // soleFlip: the FIRST single-root sample names A, every later one names B
    if (w.soleFlip) { soleReads++; return [{ id: soleReads === 1 ? A_ID : B_ID, side: soleReads === 1 ? 'A' : 'B' }]; }
    return [{ id: B_ID, side: 'B' }];
  };
  const C = 'c1c1c1c1', C2 = 'c2c2c2c2';
  const d = {
    stopCheck: async () => { calls++; w.log.push('stopCheck'); if (w.stopNow || (w.stopAtCall !== null && calls >= w.stopAtCall)) { if (w.stoppedAt === null) w.stoppedAt = w.log.length; return 'a testnet relay process exited'; } return null; },
    topic: async () => { call('topic'); return { prefix: TOPIC }; },
    setControl: async () => { w.frameOn = true; call('setControl'); },
    clearControl: async () => { w.log.push('clearControl'); if (w.clearThrows) throw new Error('control file not removable'); w.frameOn = false; },
    preload: async () => { call('preload'); return { expectedKeys: ['r:0'] }; },
    linkCut: async () => { w.linkCut = true; w.linkCutEver = true; w.cutAt = T(); w.releasedAt = null; w.wrote = false; call('linkCut'); },
    separated: async () => { call('separated'); return !(w.breakAt !== null && T() - w.cutAt >= w.breakAt); },
    writeEachSide: async () => { call('writeEachSide'); w.wrote = true; return { keys: ['r:A', 'r:B'] }; },
    seatEachSide: async () => { call('seatEachSide'); w.wrote = true; return {}; },
    roots: async () => { call('roots'); const r = rootsVal(); if (w.firstSole && (r.length !== 1 || r[0].id !== w.firstSoleId)) w.sawChange = true; if (r.length === 1 && w.releasedAt !== null && !w.firstSole) { w.firstSole = true; w.firstSoleId = r[0].id; } return r; },
    linkRelease: async (run) => { w.log.push('linkRelease'); if (w.releaseThrows) throw new Error('control file not writable'); if (!w.ackRelease || (run === null && w.finalReleaseNack)) return { acknowledged: false, problem: 'b2-2 did not acknowledge' }; w.linkCut = false; if (w.releasedAt === null) w.releasedAt = T(); return w.assisted === undefined ? { acknowledged: true } : { acknowledged: true, assisted: w.assisted }; },
    edgeRestored: async () => { call('edgeRestored'); return w.releasedAt !== null && T() - w.releasedAt >= w.edgeAfterMs; },
    expectedRoot: async () => { call('expectedRoot'); return w.expectedRoot; },
    evidence: async () => { call('evidence'); if (w.hangAt === 'evidence') return new Promise(() => {}); if (w.lateMs) await new Promise((r) => setTimeout(r, w.lateMs)); return { complete: w.evidenceComplete, problems: w.evidenceComplete ? [] : ['b2-2: observation log not readable'],
      rows: w.rows ? [{ t: 1, ev: 'merge-offer', ctx: { topic: TOPIC, corr: C }, relay: 'b1-1' }, { t: 2, ev: 'merge-step5', ctx: { topic: TOPIC, corr: C }, relay: 'b1-1' }, { t: 3, ev: 'merge-complete', ctx: { topic: TOPIC, corr: C }, relay: 'b2-1' }] : [],
      // one round, a frame each way between the two roots; with roundsDiffer the way back is on ANOTHER round
      faultRows: w.rows ? [{ action: 'pass', type: 'pubsub:replayup', from: A_ID, to: B_ID, corr: C, topic: TOPIC }, { action: 'pass', type: 'pubsub:replayack', from: B_ID, to: A_ID, corr: w.roundsDiffer ? C2 : C, topic: TOPIC }] : [] }; },
    reconcile: async (run, expected) => { call('reconcile'); w.expected = expected; return w.reconcile ?? { exactUnion: w.reconcileOk, unionSource: 'winner', freshReplayFull: w.reconcileOk, readerHeldRoot: false, rootsDuringReplay: 1, rootsAfterReader: 1 }; },
    betweenRuns: async () => { w.log.push('betweenRuns'); return w.betweenProblem ?? null; },
  };
  if (!w.noSuspectDriver) d.suspect = async () => { call('suspect'); return w.suspect; };
  if (w.noEdgeDriver) delete d.edgeRestored;
  if (w.noStopDriver) delete d.stopCheck;
  return { w, d, now, sleep };
}
