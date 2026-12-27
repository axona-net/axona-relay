// two-roots-measure / test-controller-r8.mjs
// Aster's return on revision 7 with the evidence reader and the write drivers (2cb5cf19). Every check was RED against
// bfd869f before the controller changed.
import { world, PRE, ROSTER } from './test-world.mjs';
import { runSheet, runOne, RUN0, SHEET0, baselineDigest } from './controller.mjs';
import { makeWriters } from './write-drivers.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const mid = (s, i) => (s === 'A' ? 'a' : 'b') + String(i).padStart(3, '0') + 'e'.repeat(60);
// the fake world with the REAL write drivers in it: each side's publish records its body and answers a confirmed full id
const integrated = async ({ mut = null, sheet = null, mode = 'real' } = {}) => {
  const x = world({}), bodies = [];
  const side = (s) => ({ publish: async (b) => { bodies.push(b); return { msgId: mid(s, bodies.length), confirmed: true }; }, seat: async () => true });
  const writers = makeWriters({ sides: { A: side('A'), B: side('B') } });
  const fake = x.d.writeEachSide; x.d.writeEachSide = async (run, tok) => { await fake(run, tok); return writers.writeEachSide(run, tok); };
  if (mut) mut(x);
  const out = await runSheet(sheet ?? { runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE, mode });
  return { out, r: out.runs[0], bodies, x };
};
console.log('test-controller-r8: the cases returned on revision 7 with its drivers');
{ // A: the counts of run 0, and the run id at the write drivers (finding 1)
  const ok = await integrated();
  check('A1 [A] RUN 0 UNDER THE REAL WRITE DRIVERS CLEARS: the frozen run says 28 preloaded and 1 write on each side, 28 + 2 x 1 = 30. The driver is handed the run id of the frozen preflight, writes once on each side with that id in the body, and the run clears with 30 expected',
    RUN0.preload === 28 && RUN0.writesPerSide === 1 && RUN0.preload + 2 * RUN0.writesPerSide === RUN0.expectedMessages && ok.out.clearance?.ok === true && ok.r.outcome === 'converged' && ok.r.expectedCount === 30 && ok.bodies.length === 2 && ok.bodies.every((b) => b.runId === PRE.runId) && J(ok.bodies.map((b) => b.side)) === J(['A', 'B']) && Object.isFrozen(RUN0) && !('runId' in RUN0),
    J({ preload: RUN0.preload, w: RUN0.writesPerSide, outcome: ok.r?.outcome, error: ok.r?.error ?? ok.r?.problem ?? null, clearance: ok.out.clearance, expected: ok.r?.expectedCount, bodies: ok.bodies.length }));
  const shortPre = await integrated({ mut: (x) => { x.d.preload = async () => ({ expectedKeys: Array.from({ length: 27 }, (_, i) => 'r:' + i) }); } });
  const longPre = await integrated({ mut: (x) => { x.d.preload = async () => ({ expectedKeys: Array.from({ length: 29 }, (_, i) => 'r:' + i) }); } });
  const twoOnA = await integrated({ mut: (x) => { x.d.preload = async () => ({ expectedKeys: Array.from({ length: 27 }, (_, i) => 'r:' + i) }); const f2 = x.d.writeEachSide; x.d.writeEachSide = async (run, tok) => { await f2(run, tok); return { keys: [mid('A', 1), mid('A', 2), mid('B', 1)], bySide: { A: [mid('A', 1), mid('A', 2)], B: [mid('B', 1)] } }; }; } });
  const shutW = (y) => y.out.clearance?.ok === false && y.r.writeRosterOk === false;
  check('A2 [A] THE ACTUAL COUNTS, SIDE BY SIDE: 27 preloaded, 29 preloaded, and 27 preloaded with two writes on A and one on B (which still adds up to 30) each shut the run, and the report names the count that is wrong',
    shutW(shortPre) && shutW(longPre) && shutW(twoOnA) && shortPre.r.countProblems.some((p) => p.includes('preload')) && twoOnA.r.countProblems.some((p) => p.includes('side A')), J([shortPre, longPre, twoOnA].map((y) => [y.r.outcome, y.r.writeRosterOk, y.r.countProblems ?? null, y.out.clearance?.ok])));
  // a run whose own numbers do not add up is not started (outside real mode: real mode runs RUN0 and nothing else)
  const bad = async (o) => { const x = world({}); const r = await runOne({ ...RUN0, ...o }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, roster: ROSTER, runId: PRE.runId }); return { r, calls: x.w.log.filter((c) => !['stopCheck', 'clearControl', 'linkRelease', 'controlCheck'].includes(c)) }; };
  const b1 = await bad({ writesPerSide: 2 }), b2 = await bad({ preload: undefined }), b3 = await bad({ writesPerSide: 0, preload: 30 });
  check('A3 [A] A RUN WHOSE COUNTS DO NOT ADD UP IS NOT STARTED: 28 + 2 x 2 against 30, a run that states no preload, and a run of no writes each end as an error naming the counts, with no control written, nothing preloaded and nothing cut',
    [b1, b2, b3].every((y) => y.r.outcome === 'error' && /count|preload|writes/.test(String(y.r.error ?? '')) && !y.calls.some((c) => ['setControl', 'preload', 'linkCut', 'writeEachSide'].includes(c))), J([b1, b2, b3].map((y) => [y.r.outcome, y.r.error ?? null, y.calls])));
}
console.log(`\ntest-controller-r8: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
