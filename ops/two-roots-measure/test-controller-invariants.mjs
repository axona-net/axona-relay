#!/usr/bin/env node
// controller.mjs against its five rules, with drivers that MISBEHAVE AT RANDOM, and then the
// reviewers' named cases as fixed regressions. Fake world, fake clock; no kernel, no network, no process.
//   node ops/two-roots-measure/test-controller-invariants.mjs [seeds=3000]
import { preflight, runOne, runSheet, gateOf, worstCaseMs } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const rng = (seed) => { let s = seed >>> 0 || 1; return () => { s ^= s << 13; s >>>= 0; s ^= s >>> 17; s ^= s << 5; s >>>= 0; return s / 4294967296; }; };
const TOPIC = 'aaaaaaaaaaaa';
const RUN = { id: '0', kind: 'check', fault: { dropPct: 0, delayMs: 0 }, setupMs: 5_000, cutMs: 60_000, edgeBudgetMs: 600_000, budgetMs: 120_000, settleMs: 2_000, cleanMs: 5_000, probeMs: 5_000, cleanupMs: 5_000, checkMs: 5000, pollMs: 500 };
const CLEANUPS = new Set(['clearControl', 'linkRelease']);

// A world. `o` fixes its behaviour; anything not fixed is the well-behaved value.
function world(o = {}) {
  const w = { t: 0, log: [], frameOn: false, linkCut: false, stoppedAt: null, firstSole: false, sawChange: false, releasedAt: null,
    stopAtCall: null, throwAt: null, breakAt: null, splits: true, sides: ['A', 'B'], edgeAfterMs: 4000, healAfterMs: 3000, flapAtMs: null, assisted: false,
    ackRelease: true, releaseThrows: false, clearThrows: false, evidenceComplete: true, rows: true, reconcileOk: true, suspect: { known: true, rebinds: 0, unbound: 0, paths: 0 }, noSuspectDriver: false, expectedRoot: 'x', ...o };
  let calls = 0;
  const call = (name) => { calls++; w.log.push(name); if (w.throwAt === name) throw new Error(`${name} failed`); };
  const now = () => w.t; const sleep = async (ms) => { w.t += ms; };
  const rootsVal = () => {
    if (!(w.linkCutEver && w.wrote && w.splits)) return [{ id: 'x', side: 'B' }];
    if (w.releasedAt === null) return [{ id: 'y', side: w.sides[0] }, { id: 'x', side: w.sides[1] }];
    const since = w.t - w.releasedAt;
    if (since < w.edgeAfterMs + w.healAfterMs) return [{ id: 'y', side: 'A' }, { id: 'x', side: 'B' }];
    if (w.flapAtMs !== null && since >= w.edgeAfterMs + w.healAfterMs + w.flapAtMs) return [{ id: 'y', side: 'A' }, { id: 'x', side: 'B' }];
    return [{ id: 'x', side: 'B' }];
  };
  const d = {
    stopCheck: async () => { calls++; w.log.push('stopCheck'); if (w.stopAtCall !== null && calls >= w.stopAtCall) { if (w.stoppedAt === null) w.stoppedAt = w.log.length; return 'a testnet relay process exited'; } return null; },
    topic: async () => { call('topic'); return { prefix: TOPIC }; },
    setControl: async () => { w.frameOn = true; call('setControl'); },
    clearControl: async () => { w.log.push('clearControl'); if (w.clearThrows) throw new Error('control file not removable'); w.frameOn = false; },
    preload: async () => { call('preload'); return { expectedKeys: ['r:0'] }; },
    linkCut: async () => { w.linkCut = true; w.linkCutEver = true; w.cutAt = w.t; w.releasedAt = null; w.wrote = false; call('linkCut'); },
    separated: async () => { call('separated'); return !(w.breakAt !== null && w.t - w.cutAt >= w.breakAt); },
    writeEachSide: async () => { call('writeEachSide'); w.wrote = true; return { keys: ['r:A', 'r:B'] }; },
    seatEachSide: async () => { call('seatEachSide'); w.wrote = true; return {}; },
    roots: async () => { call('roots'); const r = rootsVal(); if (w.firstSole && (r.length !== 1 || r[0].id !== 'x')) w.sawChange = true; if (r.length === 1 && w.releasedAt !== null) w.firstSole = true; return r; },
    linkRelease: async () => { w.log.push('linkRelease'); if (w.releaseThrows) throw new Error('control file not writable'); if (!w.ackRelease) return { acknowledged: false, problem: 'b2-2 did not acknowledge' }; w.linkCut = false; if (w.releasedAt === null) w.releasedAt = w.t; return { acknowledged: true, assisted: w.assisted }; },
    edgeRestored: async () => { call('edgeRestored'); return w.releasedAt !== null && w.t - w.releasedAt >= w.edgeAfterMs; },
    expectedRoot: async () => { call('expectedRoot'); return w.expectedRoot; },
    evidence: async () => { call('evidence'); return { complete: w.evidenceComplete, problems: w.evidenceComplete ? [] : ['b2-2: observation log not readable'],
      rows: w.rows ? [{ t: 1, ev: 'merge-offer', ctx: { topic: TOPIC, corr: 'c1c1c1c1' }, relay: 'b1-1' }, { t: 2, ev: 'merge-step5', ctx: { topic: TOPIC, corr: 'c1c1c1c1' }, relay: 'b1-1' }, { t: 3, ev: 'merge-complete', ctx: { topic: TOPIC, corr: 'c1c1c1c1' }, relay: 'b2-1' }] : [],
      faultRows: w.rows ? [{ action: 'pass', type: 'pubsub:replayup', to: 'aaaaaaaaaa', corr: 'c1c1c1c1', topic: TOPIC }, { action: 'pass', type: 'pubsub:replayack', to: 'bbbbbbbbbb', corr: 'c1c1c1c1', topic: TOPIC }] : [] }; },
    reconcile: async (run, expected) => { call('reconcile'); w.expected = expected; return { exactUnion: w.reconcileOk, freshReplayFull: w.reconcileOk }; },
    betweenRuns: async () => { w.log.push('betweenRuns'); return w.betweenProblem ?? null; },
  };
  if (!w.noSuspectDriver) d.suspect = async () => { call('suspect'); return w.suspect; };
  if (w.noEdgeDriver) delete d.edgeRestored;
  return { w, d, now, sleep };
}

// ── the five rules, checked on ONE finished run ──
function broken(w, rep) {
  const bad = [];
  if (w.stoppedAt !== null) { const after = w.log.slice(w.stoppedAt).filter((n) => !CLEANUPS.has(n)); if (after.length) bad.push('R1 effect after a stop: ' + after.join(',')); if (rep.outcome !== 'stopped' && rep.outcome !== 'cleanup-failed') bad.push('R1 stop not reported: ' + rep.outcome); }
  if ((w.frameOn || w.linkCut) && rep.outcome !== 'cleanup-failed') bad.push(`R2 a control is still on (frame ${w.frameOn}, link ${w.linkCut}) and the outcome is ${rep.outcome}`);
  if (rep.cleanup?.ok === true && (w.frameOn || w.linkCut)) bad.push('R2 clean-up reported ok with a control on');
  if (rep.gate?.ok === true) { const lies = []; if (w.assisted) lies.push('assisted'); if (!w.evidenceComplete) lies.push('evidence incomplete'); if (!w.rows) lies.push('no rows'); if (!w.reconcileOk) lies.push('reconcile failed'); if (w.noSuspectDriver || w.suspect?.known !== true || w.suspect.rebinds || w.suspect.unbound || w.suspect.paths) lies.push('suspect'); if (w.sawChange) lies.push('root changed'); if (w.expectedRoot !== 'x') lies.push('wrong root'); if (w.noEdgeDriver) lies.push('edge unmeasured'); if (rep.outcome !== 'converged') lies.push('outcome ' + rep.outcome); if (lies.length) bad.push('R3 gate passed with: ' + lies.join(', ')); }
  if ((!w.evidenceComplete || w.noSuspectDriver || w.suspect?.known !== true) && rep.usable === true) bad.push('R4 an unknown was counted as proof');
  if (rep.outcome === 'converged' && w.sawChange) bad.push('R5 converged though the root changed during the watch');
  if (!rep.cleanup || !rep.gate || !rep.outcome) bad.push('report has no cleanup, gate or outcome');
  return bad;
}

console.log('test-controller-invariants: the controller\'s five rules under random driver behaviour, then the reviewers\' named cases');
{ // 1 the random sweep
  const N = Number(process.argv[2] || 3000); const fails = []; const seen = {};
  const NAMES = ['topic', 'setControl', 'preload', 'linkCut', 'separated', 'writeEachSide', 'roots', 'edgeRestored', 'expectedRoot', 'evidence', 'reconcile', 'suspect'];
  for (let seed = 1; seed <= N; seed++) {
    const r = rng(seed * 2654435761), p = (x) => r() < x, pick = (a) => a[Math.floor(r() * a.length)];
    const o = { stopAtCall: p(0.35) ? 1 + Math.floor(r() * 400) : null, throwAt: p(0.25) ? pick(NAMES) : null, breakAt: p(0.1) ? Math.floor(r() * 60_000) : null, splits: !p(0.1), sides: p(0.05) ? ['A', 'A'] : ['A', 'B'],
      edgeAfterMs: p(0.1) ? 1e12 : Math.floor(r() * 20_000), healAfterMs: p(0.15) ? 1e12 : Math.floor(r() * 20_000), flapAtMs: p(0.25) ? Math.floor(r() * 9_000) : null, assisted: p(0.3), ackRelease: !p(0.1), releaseThrows: p(0.05), clearThrows: p(0.05),
      evidenceComplete: !p(0.2), rows: !p(0.15), reconcileOk: !p(0.2), suspect: p(0.15) ? { known: false } : { known: true, rebinds: p(0.1) ? 1 : 0, unbound: p(0.05) ? 1 : 0, paths: p(0.05) ? 1 : 0 }, noSuspectDriver: p(0.05), noEdgeDriver: p(0.05), expectedRoot: p(0.05) ? 'y' : 'x' };
    const { w, d, now, sleep } = world(o); let rep, threw = null;
    try { rep = await runOne({ ...RUN, empty: p(0.1) }, d, { now, sleep }); } catch (e) { threw = String(e?.message || e); }
    const bad = threw ? ['runOne threw: ' + threw] : broken(w, rep);
    if (!threw) seen[rep.outcome + (rep.gate.ok ? '+gate' : '')] = (seen[rep.outcome + (rep.gate.ok ? '+gate' : '')] || 0) + 1;
    if (bad.length && fails.length < 5) fails.push({ seed, o, outcome: rep?.outcome, bad });
  }
  const kinds = Object.keys(seen);
  check(`1 THE FIVE RULES HOLD ON ${N} RANDOM RUNS: drivers that throw at any step, stops at any call, releases that are not acknowledged, clean-ups that fail, roots that flap, logs that are incomplete, suspect checks that cannot answer. On every run: no effect after a stop; both controls gone or the run is cleanup-failed; a gate passes only when the world's own facts support every item; an unknown never counts as proof; converged never when the root changed during the watch; and runOne never throws. The sweep reached every final outcome the controller has, the passing gate included (release-unverified always ends as cleanup-failed, because the clean-up asks again and is refused again)`,
    fails.length === 0 && ['converged+gate', 'converged', 'unstable', 'timeout', 'stopped', 'error', 'no-split', 'separation-broken', 'cleanup-failed'].every((k) => kinds.includes(k)), JSON.stringify({ fails, seen }));
  console.log(`     observed outcomes over ${N} seeds: ${JSON.stringify(seen)}`);
}
const one = async (o, run = RUN) => { const x = world(o); const rep = await runOne(run, x.d, { now: x.now, sleep: x.sleep }); return { ...x, rep }; };
const effects = (w) => w.log.filter((n) => n !== 'stopCheck' && !CLEANUPS.has(n));
{ // 2 Aster 1: stops and release
  const t0 = await one({ stopAtCall: 1 }), cut = await one({ stopAtCall: 12 }), brk = await one({ breakAt: 20_000 }), thr = await one({ throwAt: 'writeEachSide' });
  check('2 STOP BEFORE ANY EFFECT, RELEASE ON EVERY EXIT (Aster 1, Orion 2): a stop at t=0 makes NO call but the stop check: no control, no preload, no cut. A stop during the cut hold, a broken separation and a throw from writeEachSide each end with the frame control removed AND the link cut released and acknowledged',
    t0.rep.outcome === 'stopped' && effects(t0.w).length === 0 && !t0.w.log.includes('clearControl') && !t0.w.log.includes('linkRelease')
    && cut.rep.outcome === 'stopped' && cut.w.log.includes('linkCut') && !cut.w.frameOn && !cut.w.linkCut && cut.rep.cleanup.ok
    && brk.rep.outcome === 'separation-broken' && !brk.w.frameOn && !brk.w.linkCut && !brk.w.log.includes('writeEachSide')
    && thr.rep.outcome === 'error' && !thr.w.frameOn && !thr.w.linkCut && thr.rep.cleanup.ok, JSON.stringify({ t0: [t0.rep.outcome, t0.w.log], cut: [cut.rep.outcome, cut.w.frameOn, cut.w.linkCut], brk: [brk.rep.outcome, brk.w.linkCut], thr: [thr.rep.outcome, thr.w.linkCut] }));
}
{ // 3 Aster 1: a release that is not acknowledged; a clean-up that fails
  const nack = await one({ ackRelease: false }), clr = await one({ clearThrows: true });
  const s = world({ ackRelease: false }); const sheet = await runSheet({ runs: [RUN, { ...RUN, id: '1' }], wallBudgetMs: 1e12 }, s.d, { now: s.now, sleep: s.sleep, pre: { ok: true } });
  check('3 A RELEASE IS DONE ONLY WHEN IT IS ACKNOWLEDGED: a release one relay does not acknowledge ends the run as release-unverified; the clean-up asks again, is refused again, and the run becomes cleanup-failed with the reason named. A frame control that cannot be removed does the same. Either ends the SHEET: run 1 is not started, and the sheet\'s own final clean-up reports not ok',
    nack.rep.outcome === 'cleanup-failed' && nack.rep.priorOutcome === 'release-unverified' && nack.rep.cleanup.problems.some((p) => p.includes('b2-2')) && nack.rep.gate.ok === false
    && clr.rep.outcome === 'cleanup-failed' && clr.w.frameOn === true && sheet.ended === 'cleanup-failed' && sheet.runs.length === 1 && sheet.notRun.join() === '1' && sheet.finalCleanup.ok === false, JSON.stringify({ nack: [nack.rep.outcome, nack.rep.priorOutcome, nack.rep.cleanup], clr: clr.rep.outcome, sheet: [sheet.ended, sheet.notRun, sheet.finalCleanup] }));
}
{ // 4 Aster 2: outcome is not a gate
  const full = await one({});
  const weak = world({ assisted: true, rows: false, reconcileOk: false }); const sheet = await runSheet({ runs: [{ ...RUN, gate: true }, { ...RUN, id: '1' }], wallBudgetMs: 1e12 }, weak.d, { now: weak.now, sleep: weak.sleep, pre: { ok: true } });
  const each = [];
  for (const [o, word] of [[{ assisted: true }, 'unassisted'], [{ noEdgeDriver: true }, 'first restored edge'], [{ rows: false }, 'both directions'], [{ rows: false }, 'round completed'], [{ expectedRoot: 'y' }, 'expected one'], [{ reconcileOk: false }, 'union'], [{ reconcileOk: false }, 'fresh reader'], [{ evidenceComplete: false }, 'read whole'], [{ suspect: { known: true, rebinds: 1 } }, 'whole cut']]) { const x = await one(o); each.push(x.rep.outcome === 'converged' && x.rep.gate.ok === false && x.rep.gate.missing.some((m) => m.includes(word))); }
  check('4 AN OUTCOME IS NOT A PASS (Aster 2): a run with every piece of evidence passes its gate, with release-to-edge 4 000 ms and edge-to-root 3 000 ms as SEPARATE times. An assisted run 0 with no log rows and a failed reconciliation still reads `converged`, FAILS its gate with each missing item named, and run 1 is not started. Taking away any one item (unassisted, the edge time, two-way frames, a completed round, the expected root, the id union, the fresh replay, whole logs, shown separation) fails the gate and names that item',
    full.rep.outcome === 'converged' && full.rep.gate.ok === true && full.rep.releaseToEdgeMs === 4000 && full.rep.edgeToRootMs === 3000 && full.rep.usable === true && full.w.expected.join() === 'r:0,r:A,r:B'
    && sheet.ended === 'gate' && sheet.runs[0].outcome === 'converged' && sheet.runs.length === 1 && sheet.notRun.join() === '1' && sheet.gateMissing.length >= 4 && each.every(Boolean), JSON.stringify({ full: [full.rep.outcome, full.rep.gate, full.rep.releaseToEdgeMs, full.rep.edgeToRootMs], sheet: [sheet.ended, sheet.gateMissing], each }));
}
{ // 5 Aster 2: a transient single root; run 5 empty; readback
  const flap = await one({ flapAtMs: 1000 }), late = await one({ flapAtMs: 4000 }), empty = await one({}, { ...RUN, id: '5', empty: true });
  const rb = world({}); const sheet = await runSheet({ runs: [{ ...RUN, gate: true, readback: true }, { ...RUN, id: '1' }], wallBudgetMs: 1e12 }, rb.d, { now: rb.now, sleep: rb.sleep, pre: { ok: true } });
  check('5 ONE ROOT MUST STAY; RUN 5 IS EMPTY; RUN 0 STANDS ALONE (Aster 2): a second root 1 s after the first single-root sample (inside the settle) or 4 s after (inside the clean interval) makes the run `unstable`, never converged, and its gate fails. The empty run seats a subscriber on each side and NEVER calls the writer; its expected keys are the preload only. A run 0 marked for readback that passes its gate still ends the sheet there: run 1 waits for a new word',
    flap.rep.outcome === 'unstable' && flap.rep.gate.ok === false && late.rep.outcome === 'unstable' && late.rep.stable === false
    && empty.w.log.includes('seatEachSide') && !empty.w.log.includes('writeEachSide') && empty.w.expected.join() === 'r:0'
    && sheet.ended === 'readback' && sheet.runs.length === 1 && sheet.runs[0].gate.ok === true && sheet.notRun.join() === '1' && sheet.finalCleanup.ok === true, JSON.stringify({ flap: flap.rep.outcome, late: [late.rep.outcome, late.rep.stable], empty: empty.w.log.filter((n) => /EachSide/.test(n)), sheet: [sheet.ended, sheet.notRun] }));
}
{ // 6 Aster 4: suspect covers the whole cut; unknown is unproven
  const reb = await one({ suspect: { known: true, rebinds: 1, unbound: 0, paths: 0 } }), unb = await one({ suspect: { known: true, rebinds: 0, unbound: 1, paths: 0 } }), path = await one({ suspect: { known: true, rebinds: 0, unbound: 0, paths: 2 } }), unk = await one({ suspect: { known: false } }), none = await one({ noSuspectDriver: true });
  const order = reb.w.log; const asked = order.lastIndexOf('suspect'), wrote = order.indexOf('writeEachSide'), released = order.indexOf('linkRelease');
  check('6 SUSPECT COVERS THE WHOLE CUT, AND UNKNOWN IS UNPROVEN (Aster 4): the separation check is asked AFTER the writes and after the acknowledged release, for the interval from the cut to that release. A cut made at a bind, an unbound channel to a cut node that never bound, or a path between the groups each make the run suspect: it still reads converged, its figures are not usable and its gate fails. A check that cannot answer, and a controller given no check at all, are suspect too',
    asked > wrote && asked > released && [reb, unb, path, unk, none].every((x) => x.rep.outcome === 'converged' && x.rep.suspect === true && x.rep.usable === false && x.rep.gate.ok === false) && unk.rep.suspectWhy[0].includes('could not answer') && none.rep.suspectWhy[0].includes('unproven'), JSON.stringify({ asked, wrote, released, why: [reb, unb, path, unk, none].map((x) => x.rep.suspectWhy) }));
}
{ // 7 Aster 3, Orion 1: preflight; the gateway check; the budget
  const R = ['b1-1', 'b1-2', 'b1-3', 'b2-1', 'b2-2', 'b2-3']; const record = { runId: 'r'.repeat(24), relays: R.map((n) => ({ name: n })), verify: { urls: ['u'], commands: ['c'] } };
  const base = { relays: R, record, watchdog: { runId: record.runId, pid: 7 }, alive: (p) => p === 7, startOf: (p) => (p >= 100 ? 'S' + p : null), statusOf: (n) => ({ installed: true, observationLog: true, pid: 100 + R.indexOf(n), startedAt: 'S' + (100 + R.indexOf(n)), build: 'abc' }), linkStatusOf: () => ({ installed: true, meshes: 1, controlAck: true }), health: [{ name: 'b1', code: 200 }, { name: 'b2', code: 200 }], requireHealth: ['b1', 'b2'], expectBuild: 'abc' };
  const has = (o, word) => { const p = preflight({ ...base, ...o }); return p.ok === false && p.problems.some((x) => x.includes(word)); };
  const good = preflight(base);
  const same = has({ relays: Array(6).fill('b1-1') }, 'more than once'), other = has({ record: { ...record, relays: ['x1', 'x2', 'x3', 'x4', 'x5', 'x6'].map((n) => ({ name: n })) } }, 'not a slot'), emptyHealth = has({ health: [] }, 'no result'), oneHealth = has({ health: [{ name: 'b1', code: 200 }] }, 'health b2'), noNames = has({ requireHealth: [] }, 'required by name');
  const noLink = has({ linkStatusOf: () => null }, 'no link-cut status'), noMesh = has({ linkStatusOf: () => ({ installed: true, meshes: 0, controlAck: true }) }, 'no mesh'), noAck = has({ linkStatusOf: () => ({ installed: true, meshes: 1, controlAck: false }) }, 'acknowledged'), dead = has({ startOf: () => null }, 'not running'), reused = has({ startOf: () => 'other' }, 'another process'), build = has({ expectBuild: 'zzz' }, 'required');
  const g = world({ betweenProblem: 'this Mac lost 1 of 10 pings to its own gateway' }); const gw = await runSheet({ runs: [RUN], wallBudgetMs: 1e12 }, g.d, { now: g.now, sleep: g.sleep, pre: { ok: true } });
  const n = world({}); delete n.d.betweenRuns; const unwired = await runSheet({ runs: [RUN], wallBudgetMs: 1e12 }, n.d, { now: n.now, sleep: n.sleep, pre: { ok: true } });
  const b = world({}); const budget = await runSheet({ runs: [RUN, { ...RUN, id: '1' }], wallBudgetMs: worstCaseMs(RUN) + 1000 }, b.d, { now: b.now, sleep: b.sleep, pre: { ok: true } });
  check('7 PREFLIGHT, THE GATEWAY CHECK AND THE BUDGET (Aster 3, Orion 1): preflight passes six distinct relays that are the record\'s six slots, each with a live process of the expected build, a fault switch, an observation log and a link cut attached to a mesh that has acknowledged its control, plus BOTH health checks by name. It refuses, naming the cause: one relay six times; relays that are not the record\'s slots; an EMPTY health list; one of two health results; no health named; no link-cut status; a link cut on no mesh; an unacknowledged control; a dead process; a reused pid; the wrong build. A lost gateway ping between runs stops the sheet before the run; a sheet with no such check wired is refused. The worst case of a run now counts setup, cut, the edge budget, the root budget, settle, clean, probes and clean-up (802 s here), and a second run that cannot fit is not started',
    good.ok === true && same && other && emptyHealth && oneHealth && noNames && noLink && noMesh && noAck && dead && reused && build
    && gw.ended === 'stopped' && gw.runs.length === 0 && !g.w.log.includes('setControl') && unwired.ended === 'refused' && worstCaseMs(RUN) === 802_000 && budget.ended === 'budget' && budget.runs.length === 1 && budget.notRun.join() === '1',
    JSON.stringify({ good: good.problems, same, other, emptyHealth, oneHealth, noNames, noLink, noMesh, noAck, dead, reused, build, gw: [gw.ended, gw.stop], unwired: unwired.ended, worst: worstCaseMs(RUN), budget: [budget.ended, budget.notRun] }));
}
console.log(`\ntest-controller-invariants: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
