#!/usr/bin/env node
// Local validation of controller.mjs with FAKE drivers and a fake clock: the
// order of a run and every way it can end. No kernel, no network, no process.
//   node ops/two-roots-measure/test-controller.mjs
import { preflight, runOne, runSheet } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const RELAYS = ['b1-1', 'b1-2', 'b1-3', 'b2-1', 'b2-2', 'b2-3'];
const goodRecord = { runId: 'r'.repeat(24), relays: RELAYS.map((n) => ({ name: n })), verify: { urls: ['u'], commands: ['c'] } };
const goodPre = () => preflight({ relays: RELAYS, statusOf: () => ({ installed: true, observationLog: true }), record: goodRecord, watchdog: { runId: goodRecord.runId, pid: 7 }, alive: (p) => p === 7 });

// a fake world: a clock, a link, and roots that follow simple rules
function world({ healAfterMs = 3000, splits = true, breakAt = null, stopAt = null, assisted = false, rebinds = null } = {}) {
  const w = { t: 0, calls: [], cut: false, releasedAt: null, control: null, wrote: false };
  const now = () => w.t; const sleep = async (ms) => { w.t += ms; };
  const d = {
    topic: async () => ({ prefix: 'aaaaaaaaaaaa' }),
    setControl: async (c) => { w.control = c; w.calls.push('setControl'); },
    clearControl: async () => { w.control = null; w.calls.push('clearControl'); },
    preload: async () => { w.calls.push('preload'); return { expectedKeys: ['r:0', 'r:1'] }; },
    linkCut: async () => { w.cut = true; w.cutAt = w.t; w.releasedAt = null; w.wrote = false; w.calls.push('linkCut'); },
    separated: async () => !(breakAt !== null && w.t - w.cutAt >= breakAt),
    writeEachSide: async () => { w.wrote = true; w.calls.push('writeEachSide'); return { keys: ['r:A', 'r:B'] }; },
    roots: async () => (w.cut && w.wrote && splits && (w.releasedAt === null || w.t - w.releasedAt < healAfterMs) ? ['x', 'y'] : ['x']),
    linkRelease: async () => { w.releasedAt = w.t; w.calls.push('linkRelease'); return { assisted }; },
    rows: async () => [{ t: 1, ev: 'merge-offer', ctx: { topic: 'aaaaaaaaaaaa', corr: 'c1c1c1c1' }, relay: 'b1-1' }, { t: 2, ev: 'merge-step5', ctx: { topic: 'aaaaaaaaaaaa', corr: 'c1c1c1c1' }, relay: 'b1-1' }, { t: 3, ev: 'merge-complete', ctx: { topic: 'aaaaaaaaaaaa', corr: 'c1c1c1c1' }, relay: 'b2-1' }, { t: 3, ev: 'merge-offer', ctx: { topic: 'other0000000', corr: 'zzzzzzzz' }, relay: 'b1-1' }],
    faultRows: async () => [{ action: 'pass', why: 'sync-trace', type: 'pubsub:replicate', to: 'bbbbbbbbbb', topic: 'aaaaaaaaaaaa', sync: true, replicate: true }, { action: 'drop', why: 'loss', type: 'pubsub:replayup', to: 'bbbbbbbbbb', topic: 'aaaaaaaaaaaa' }, { action: 'drop', why: 'loss', type: 'pubsub:replayup', to: 'bbbbbbbbbb', topic: 'other0000000' }],
    reconcile: async (run, expected) => { w.expected = expected; return { clean: true, full: false, storage: 'not-read' }; },
    ...(rebinds === null ? {} : { rebindsInHold: async () => rebinds }),
    stopCheck: async () => (stopAt !== null && w.t >= stopAt ? 'a testnet relay process exited' : null),
  };
  return { w, d, now, sleep };
}
const RUN = { id: '1', kind: 'baseline', fault: { dropPct: 0, delayMs: 0 }, cutMs: 60_000, budgetMs: 120_000, settleMs: 2_000, cleanMs: 5_000, checkMs: 5000, pollMs: 500 };
console.log('test-controller: the order of a run and every way it ends (fake drivers, fake clock)');

{ // 1 preflight
  const none = preflight({}), five = preflight({ relays: RELAYS.slice(0, 5), statusOf: () => ({ installed: true, observationLog: true }), record: goodRecord, watchdog: { runId: goodRecord.runId, pid: 7 }, alive: () => true });
  const notInstalled = preflight({ relays: RELAYS, statusOf: (r) => (r === 'b2-2' ? { installed: false, why: 'no AxonaManager module' } : { installed: true, observationLog: true }), record: goodRecord, watchdog: { runId: goodRecord.runId, pid: 7 }, alive: () => true });
  const wrongDog = preflight({ relays: RELAYS, statusOf: () => ({ installed: true, observationLog: true }), record: goodRecord, watchdog: { runId: 'other', pid: 7 }, alive: () => true });
  const deadDog = preflight({ relays: RELAYS, statusOf: () => ({ installed: true, observationLog: true }), record: goodRecord, watchdog: { runId: goodRecord.runId, pid: 7 }, alive: () => false });
  const refused = await runSheet({ runs: [RUN], wallBudgetMs: 1e9 }, world().d, { pre: notInstalled });
  check('1 PREFLIGHT: six relays, each with the fault switch AND the observation log installed, a rollback record with a service check, and a running watchdog of THIS run. Anything less is named and the sheet is REFUSED before any driver is called: nothing given; five relays; one relay whose switch did not install (with its reason); a watchdog of another run; a watchdog that is not running',
    goodPre().ok === true && none.ok === false && five.ok === false && notInstalled.problems.some((p) => p.includes('b2-2') && p.includes('no AxonaManager module')) && wrongDog.problems.some((p) => p.includes('another run')) && deadDog.problems.some((p) => p.includes('not running')) && refused.ended === 'refused' && refused.runs.length === 0,
    JSON.stringify({ none: none.problems.length, five: five.problems, notInstalled: notInstalled.problems, wrongDog: wrongDog.problems, deadDog: deadDog.problems, refused: refused.ended }));
}
{ // 2 the ordinary run
  const { w, d, now, sleep } = world({ healAfterMs: 3000 });
  const r = await runOne(RUN, d, { now, sleep });
  check('2 A RUN IN ORDER: control written (this topic only, sync trace on), preload, LINK cut held its full 60 s with separation checked, a write on each side, TWO roots read, release, one root, 2 s SETTLED UNDER THE FAULT, control removed, a clean interval, then scoring. The expected keys given to the reconciliation are the preloaded ones plus the two writes. The time to one root is 3 000 ms. Only this topic\'s rounds and frames are counted: one completed round, one erased frame, one replica frame',
    r.outcome === 'converged' && w.calls.join(' ') === 'setControl preload linkCut writeEachSide linkRelease clearControl' && r.rootsUnderCut === 2 && r.toOneRootMs === 3000 && r.timedOut === false && r.assisted === false
    && w.expected.join() === 'r:0,r:1,r:A,r:B' && r.rounds.length === 1 && r.summary.completed === 1 && r.fault.erasure.frames === 1 && r.replicaFrames === 1 && r.steps.find((s) => s.name === 'cut held').ms === 60000 && r.steps.some((s) => s.name === 'clean interval' && s.ms === 5000) && r.steps.findIndex((s) => s.name === 'settled under the fault') === r.steps.findIndex((s) => s.name === 'control removed') - 1 && r.steps.find((s) => s.name === 'settled under the fault').ms === 2000,
    JSON.stringify({ outcome: r.outcome, calls: w.calls, ms: r.toOneRootMs, rounds: r.rounds.length, fault: r.fault?.erasure, replica: r.replicaFrames, steps: r.steps.map((s) => s.name) }));
}
{ // 3 a timeout is a result
  const { w, d, now, sleep } = world({ healAfterMs: 1e12 });
  const r = await runOne(RUN, d, { now, sleep });
  check('3 A TIMEOUT IS A RESULT: the two roots never become one inside the 120 s budget. The run ends as timeout with no time to one root, it is still scored and reconciled, and the control is removed',
    r.outcome === 'timeout' && r.timedOut === true && r.toOneRootMs === null && !!r.reconcile && w.control === null && r.steps.some((s) => s.name.startsWith('TIMEOUT')), JSON.stringify({ outcome: r.outcome, steps: r.steps.map((s) => s.name) }));
}
{ // 4 no split, and a broken separation
  const a = world({ splits: false }); const ra = await runOne(RUN, a.d, { now: a.now, sleep: a.sleep });
  const b = world({ breakAt: 20_000 }); const rb = await runOne(RUN, b.d, { now: b.now, sleep: b.sleep });
  check('4 NOT A MEASUREMENT: if two roots are NOT read under the cut the run is no-split, the link is released and nothing is scored. If the two sides meet while the cut is meant to hold (here at 20 s of 60) the run is separation-broken at once: no writes are made and nothing is scored. In both the control is removed',
    ra.outcome === 'no-split' && ra.rootsUnderCut === 1 && !ra.rounds && a.w.calls.includes('linkRelease') && a.w.control === null
    && rb.outcome === 'separation-broken' && rb.afterMs === 20000 && !b.w.calls.includes('writeEachSide') && b.w.control === null, JSON.stringify({ a: ra.outcome, b: [rb.outcome, rb.afterMs], bCalls: b.w.calls }));
}
{ // 5 an assisted return is recorded as assisted
  const { d, now, sleep } = world({ assisted: true });
  const r = await runOne(RUN, d, { now, sleep });
  check('5 AN ASSISTED RETURN IS LABELLED: when the driver says it helped the link back, the run carries assisted true beside its time to one root, so the figure cannot be read as the fleet\'s own', r.outcome === 'converged' && r.assisted === true && r.steps.find((s) => s.name === 'released').assisted === true, JSON.stringify({ assisted: r.assisted }));
}
{ // 6 a stop condition ends the sheet
  const { w, d, now, sleep } = world({ stopAt: 30_000 });
  const out = await runSheet({ runs: [RUN, { ...RUN, id: '2' }, { ...RUN, id: '3' }], wallBudgetMs: 1e9 }, d, { now, sleep, pre: goodPre() });
  check('6 A STOP CONDITION ENDS THE SHEET: a relay process exits 30 s into the first run\'s cut. That run ends as stopped with the reason, the control is removed, and runs 2 and 3 are NOT started and are listed as not run',
    out.ended === 'stopped' && out.stop === 'a testnet relay process exited' && out.runs.length === 1 && out.runs[0].outcome === 'stopped' && out.notRun.join() === '2,3' && w.control === null && !w.calls.includes('writeEachSide'), JSON.stringify({ ended: out.ended, stop: out.stop, notRun: out.notRun, calls: w.calls }));
}
{ // 7 the gate run and the wall budget
  const g = world({ splits: false });
  const gate = await runSheet({ runs: [{ ...RUN, id: '0', gate: true }, { ...RUN, id: '1' }], wallBudgetMs: 1e9 }, g.d, { now: g.now, sleep: g.sleep, pre: goodPre() });
  const b = world({});
  const budget = await runSheet({ runs: [RUN, { ...RUN, id: '2' }, { ...RUN, id: '3' }], wallBudgetMs: 300_000 }, b.d, { now: b.now, sleep: b.sleep, pre: goodPre() });
  check('7 RUN 0 IS A GATE, AND THE BUDGET IS KEPT: when the check run does not converge (here no split formed) nothing after it runs. And a run is not started when its worst case (cut + budget + settle + clean interval, 187 s) would pass the wall budget: each run here takes 70 s, so with 300 s the third would start at 140 s and could end at 327 s: two runs are made and the third is listed as not run',
    gate.ended === 'gate' && gate.runs.length === 1 && gate.notRun.join() === '1' && budget.ended === 'budget' && budget.runs.length === 2 && budget.notRun.join() === '3' && budget.runs.every((r) => r.outcome === 'converged'),
    JSON.stringify({ gate: [gate.ended, gate.notRun], budget: [budget.ended, budget.runs.length, budget.notRun] }));
}
{ // 8 a re-bind inside the hold
  const a = world({ rebinds: 1 }); const ra = await runOne(RUN, a.d, { now: a.now, sleep: a.sleep });
  const b = world({ rebinds: 0 }); const rb = await runOne(RUN, b.d, { now: b.now, sleep: b.sleep });
  const c = world({ rebinds: 2 }); const sheet = await runSheet({ runs: [RUN, { ...RUN, id: '2' }], wallBudgetMs: 1e9 }, c.d, { now: c.now, sleep: c.sleep, pre: goodPre() });
  check('8 A RE-BIND INSIDE THE HOLD MAKES THE RUN SUSPECT: when a cut node came back under a new handle during the hold (one via-bind row), the run ends as separation-suspect after the full hold: the link is released, NO write is made, nothing is scored, the control is removed. With zero such rows the run goes on to converge. A suspect run does not end the sheet: the next run is still made',
    ra.outcome === 'separation-suspect' && ra.rebinds === 1 && !a.w.calls.includes('writeEachSide') && a.w.calls.includes('linkRelease') && !ra.rounds && a.w.control === null && ra.steps.some((s) => s.name === 'cut held') && rb.outcome === 'converged' && sheet.runs.length === 2 && sheet.runs.every((r) => r.outcome === 'separation-suspect') && sheet.ended === 'complete',
    JSON.stringify({ a: [ra.outcome, ra.rebinds, a.w.calls], b: rb.outcome, sheet: [sheet.ended, sheet.runs.map((r) => r.outcome)] }));
}
console.log(`\ntest-controller: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
