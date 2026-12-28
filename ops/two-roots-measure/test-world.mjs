// two-roots-measure / test-world.mjs
// A fake world for controller.mjs: a clock that moves only when slept, and drivers whose behaviour `o` fixes.
// Anything not fixed is the well-behaved value. No kernel, no network, no process.
export const TOPIC = 'aaaaaaaaaaaa';
export const A_ID = 'a1'.repeat(33), B_ID = 'b2'.repeat(33);           // the root on side A, the root on side B (the expected survivor): full 66 hex
// The six relays of a run, three a side. A_ID and B_ID are two of them.
export const ROSTER = [['b1-1', A_ID, 'A'], ['b1-2', 'a3'.repeat(33), 'A'], ['b1-3', 'a5'.repeat(33), 'A'], ['b2-1', B_ID, 'B'], ['b2-2', 'b4'.repeat(33), 'B'], ['b2-3', 'b6'.repeat(33), 'B']].map(([name, id, side]) => ({ name, id, side }));
// What a reconciliation says of the reader when all is as the run states.
// The reader's own full id: every hex digit the complement of the world's topic (prefix and 54 zeros), so it is the farthest of any seven.
export const READER_ID = [...(TOPIC + '0'.repeat(54))].map((c) => (15 - parseInt(c, 16)).toString(16)).join('');
export const GOOD_READER = { readerId: READER_ID, readerRank: 7, readerServes: false, readerSameRegion: true, readerFullMesh: true, replayMs: 1_200, winnerAtJoin: 'b2'.repeat(33), winnerAtExit: 'b2'.repeat(33), winnerSteady: true, fullIds: true, roleEvidence: true };
export const READER = { rank: 7, serves: false, sameRegion: true, fullMesh: true, replayBudgetMs: 30_000 };
// A clean preflight result for the sheet cases.
export const PRE = { ok: true, problems: [], runId: 'r'.repeat(24), build: 'abc', roster: ROSTER };
const s10 = (x) => String(x).slice(0, 10);
export const RUN = { id: '0', kind: 'check', fault: { dropPct: 0, delayMs: 0 }, setupMs: 5_000, cutMs: 60_000, edgeBudgetMs: 600_000, budgetMs: 120_000, settleMs: 2_000, cleanMs: 5_000, probeMs: 5_000, cleanupMs: 5_000, checkMs: 5000, pollMs: 500, expectedMessages: 3, preload: 1, writesPerSide: 1, stopGapMs: 70_000, clockSlackMs: 250, reader: READER };
export const CLEANUPS = new Set(['clearControl', 'linkRelease']);
export const rng = (seed) => { let s = seed >>> 0 || 1; return () => { s ^= s << 13; s >>>= 0; s ^= s >>> 17; s ^= s << 5; s >>>= 0; return s / 4294967296; }; };

export function world(o = {}) {
  const w = { t: 0, log: [], frameOn: false, linkCut: false, stoppedAt: null, firstSole: false, sawChange: false, releasedAt: null,
    stopAtCall: null, stopIn: null, throwAt: null, breakAt: null, splits: true, sides: ['A', 'B'], ids: [A_ID, B_ID], edgeAfterMs: 4000, healAfterMs: 3000, flapAtMs: null, assisted: false,
    ackRelease: true, releaseThrows: false, clearThrows: false, finalReleaseNack: false, evidenceComplete: true, rows: true, roundsDiffer: false, reconcileOk: true,
    reconcile: null, rowsAt: 'window', offerEarly: false, completeEarly: false, shortFrom: false, corrAmbiguous: false, noWrites: false, clearNack: false, cutNack: false, controlLostAt: null, rowRunId: 'r'.repeat(24), noCorrMap: false, suspect: { known: true, rebinds: 0, unbound: 0, paths: 0 }, noSuspectDriver: false, expectedRoot: B_ID, topicPrefix: null, epochs: null, regionRoles: false, noEpoch: false, noFullTopic: false, soleFlip: false, costMs: {}, ...o };
  let calls = 0, soleReads = 0;
  // every driver call: counted, logged, may cost time (costMs[name]), may throw, may be where a stop first becomes visible (stopIn)
  const call = (name) => { calls++; w.log.push(name); if (w.costMs[name]) w.t += w.costMs[name]; if (w.stopIn === name) w.stopNow = true; if (w.throwAt === name) throw new Error(`${name} failed`); };
  // w.real: the clock is the machine's and sleeps are real (for the hard-deadline cases). Otherwise time moves only when slept or spent.
  const T = () => (w.real ? performance.now() : w.t);
  // the run's topic: the fixed one, or another topic WHOLE (its prefix, its rows, its full id) when a case needs a topic nearer B
  const TP = w.topicPrefix ?? TOPIC;
  const now = T; const sleep = w.real ? (ms) => new Promise((r) => setTimeout(r, ms)) : async (ms) => { w.t += ms; };
  const split = () => [{ id: w.ids[0], side: w.sides[0] }, { id: w.ids[1], side: w.sides[1] }];
  // each root's claim epoch. By default B, the expected survivor, holds the higher one; a world told to expect another root gives A the higher
  const epochOf = (id) => (w.epochs ? w.epochs[id] : id === B_ID ? 2 : id === A_ID ? (w.expectedRoot === B_ID ? 1 : 3) : 1);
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
  // round ids as the logs write them (8 hex) and as they are (32 hex): F begins with C, F2 with C2
  const C = 'c1c1c1c1', C2 = 'c2c2c2c2', F = C + 'af'.repeat(12), F2 = C2 + 'af'.repeat(12);
  const d = {
    stopCheck: async () => { calls++; w.log.push('stopCheck'); if (w.stopNow || (w.stopAtCall !== null && calls >= w.stopAtCall)) { if (w.stoppedAt === null) w.stoppedAt = w.log.length; return 'a testnet relay process exited'; } return null; },
    topic: async () => { call('topic'); return w.noFullTopic ? { prefix: TP } : { prefix: TP, full: w.fullTopic ?? TP + '0'.repeat(54) }; },
    regionRoles: async () => { call('regionRoles'); return w.regionRoles; },
    released: async () => false,
    baselineMesh: async () => { call('baselineMesh'); return w.mesh ?? { crossPairs: 9, mutual: 9, missing: [], oneSided: [], complete: true, pairs: ROSTER.filter((a) => a.side === 'A').flatMap((a) => ROSTER.filter((b) => b.side === 'B').map((b) => ({ a: a.name, b: b.name, aListsB: true, bListsA: true }))) }; },
    setControl: async () => { w.frameOn = true; call('setControl'); },
    clearControl: async () => { w.log.push('clearControl'); if (w.clearThrows) throw new Error('control file not removable'); if (w.clearNack) return { acknowledged: false, problem: 'b1-3 still reads the control' }; w.frameOn = false; return { acknowledged: true }; },
    preload: async (run) => { call('preload'); return { expectedKeys: Array.from({ length: Number.isInteger(run?.preload) ? run.preload : Math.max(1, (run?.expectedMessages ?? 3) - 2) }, (_, i) => 'r:' + i) }; },
    linkCut: async () => { w.linkCutEver = true; w.cutAt = T(); w.releasedAt = null; w.wrote = false; call('linkCut'); if (w.cutNack) return { acknowledged: false, problem: 'b2-2 did not apply the cut' }; w.linkCut = true; return { acknowledged: true }; },
    controlCheck: async () => { call('controlCheck'); return w.controlLostAt !== null && T() - w.cutAt >= w.controlLostAt ? { ok: false, problem: 'b1-3 reads its link control as missing' } : { ok: true }; },
    separated: async () => { call('separated'); return !(w.breakAt !== null && T() - w.cutAt >= w.breakAt); },
    writeEachSide: async () => { call('writeEachSide'); w.wrote = true; return w.noWrites ? { keys: [], bySide: { A: [], B: [] } } : { keys: ['r:A', 'r:B'], bySide: { A: ['r:A'], B: ['r:B'] } }; },
    seatEachSide: async () => { call('seatEachSide'); w.wrote = true; return {}; },
    roots: async () => { call('roots'); const r = rootsVal(); if (w.firstSole && (r.length !== 1 || r[0].id !== w.firstSoleId)) w.sawChange = true; if (r.length === 1 && w.releasedAt !== null && !w.firstSole) { w.firstSole = true; w.firstSoleId = r[0].id; } return w.noEpoch ? r : r.map((x) => ({ ...x, epoch: epochOf(x.id) })); },
    linkRelease: async (run) => { w.log.push('linkRelease'); if (w.releaseThrows) throw new Error('control file not writable'); if (!w.ackRelease || (run === null && w.finalReleaseNack)) return { acknowledged: false, problem: 'b2-2 did not acknowledge' }; w.linkCut = false; if (w.releasedAt === null) w.releasedAt = T(); return w.assisted === undefined ? { acknowledged: true } : { acknowledged: true, assisted: w.assisted }; },
    edgeRestored: async () => { call('edgeRestored'); return w.releasedAt !== null && T() - w.releasedAt >= w.edgeAfterMs; },
    expectedRoot: async () => { call('expectedRoot'); return w.expectedRoot; },
    // Rows carry the world's own clock. By default the round sits just after the first edge: inside the run's window.
    // offerEarly puts only the round's OFFER before the release, completeEarly only its COMPLETION. rowsAt 'before-release' puts every row before the release; 'after-removal' puts them at the read, after the control went.
    evidence: async () => { call('evidence'); if (w.hangAt === 'evidence') return new Promise(() => {}); if (w.lateMs) await new Promise((r) => setTimeout(r, w.lateMs));
      const t0 = w.rowsAt === 'before-release' ? (w.cutAt ?? 0) + 10 : w.rowsAt === 'after-removal' ? T() - 400 : (w.releasedAt ?? 0) + w.edgeAfterMs + 100;
      const CA = C + 'aa'.repeat(12), CB = C + 'bb'.repeat(12), obs = (c, dt) => [{ runId: w.rowRunId, t: w.offerEarly ? (w.cutAt ?? 0) + 10 : t0 + dt, ev: 'merge-offer', ctx: { topic: TP, corr: c }, relay: 'b1-1' }, { runId: w.rowRunId, t: t0 + dt + 50, ev: 'merge-step5', ctx: { topic: TP, corr: c }, relay: 'b1-1' }, { runId: w.rowRunId, t: w.completeEarly ? (w.cutAt ?? 0) + 20 : t0 + dt + 200, ev: 'merge-complete', ctx: { topic: TP, corr: c }, relay: 'b2-1' }];
      const from = w.shortFrom ? A_ID.slice(0, 6) : s10(A_ID);
      return { complete: w.evidenceComplete, problems: w.evidenceComplete ? [] : ['b2-2: observation log not readable'],
        // the FULL ids of the run's rounds, captured before they were cut. With corrAmbiguous two full ids share the 8 hex the logs write.
        fullRounds: w.noCorrMap ? undefined : (w.corrAmbiguous ? [CA, CB] : [F, F2]), sources: Object.fromEntries(ROSTER.map((r) => [r.name, 'obs'])),
        rows: !w.rows ? [] : obs(C, 0),
        // one round, a frame each way between the two roots; with roundsDiffer the way back is on ANOTHER round
        // a decision row per frame and, 5 ms later, the route's answer for that emission of that relay
        faultRows: w.rows ? [{ relay: 'b1-1', eid: 1, runId: w.rowRunId, at: t0 + 60, action: 'pass', type: 'pubsub:replayup', from, to: s10(B_ID), corr: C, corrFull: w.corrAmbiguous ? CA : F, topic: TP }, { relay: 'b1-1', eid: 1, runId: w.rowRunId, at: t0 + 65, action: 'outcome', result: 'consumed', type: 'pubsub:replayup', topic: TP },
          { relay: 'b2-1', eid: 7, runId: w.rowRunId, at: t0 + 120, action: 'pass', type: 'pubsub:replayack', from: s10(B_ID), to: from, corr: w.roundsDiffer ? C2 : C, corrFull: w.roundsDiffer ? F2 : (w.corrAmbiguous ? CA : F), topic: TP }, { relay: 'b2-1', eid: 7, runId: w.rowRunId, at: t0 + 125, action: 'outcome', result: 'consumed', type: 'pubsub:replayack', topic: TP }] : [] }; },
    reconcile: async (run, expected) => { call('reconcile'); w.expected = expected; return w.reconcile ?? { exactUnion: w.reconcileOk, unionSource: 'winner', freshReplayFull: w.reconcileOk, readerHeldRoot: false, rootsDuringReplay: 1, rootsAfterReader: 1, ...GOOD_READER }; },
    betweenRuns: async () => { w.log.push('betweenRuns'); return w.betweenProblem ?? null; },
  };
  if (!w.noSuspectDriver) d.suspect = async () => { call('suspect'); return w.suspect; };
  if (w.noEdgeDriver) delete d.edgeRestored;
  if (w.noStopDriver) delete d.stopCheck;
  return { w, d, now, sleep };
}
