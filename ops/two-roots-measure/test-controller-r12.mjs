// two-roots-measure / test-controller-r12.mjs
// R29: the six relays are meshed BEFORE the cut, or nothing is written (run sheet v0.12, precondition 10). RED against 282fb96.
import { world, PRE } from './test-world.mjs';
import { runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const FULL = { crossPairs: 9, mutual: 9, missing: [], oneSided: [], complete: true };
// `mesh` is what the baseline driver answers: an object, a function that throws, or undefined for NO driver at all
const real = async (mesh) => { const x = world({});
  if (mesh === undefined) delete x.d.baselineMesh; else x.d.baselineMesh = async () => { x.w.log.push('baselineMesh'); if (typeof mesh === 'function') return mesh(); return mesh; };
  const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs?.[0], x }; };
const wrote = (x) => ['setControl', 'preload', 'linkCut', 'writeEachSide'].filter((c) => x.w.log.includes(c));
console.log('test-controller-r12: the mesh before the cut');

{
  const good = await real(FULL);
  const holed = await real({ crossPairs: 9, mutual: 7, missing: [['b1-2', 'b2-3']], oneSided: [{ pair: ['b1-1', 'b2-1'], notListedBy: 'b2-1' }], complete: false });
  const i = good.x.w.log.indexOf('baselineMesh'), j = good.x.w.log.indexOf('setControl');
  check('A [A] A HOLE IN THE MESH REFUSES THE RUN BEFORE ANYTHING IS WRITTEN: with nine cross-group pairs of nine listed from both ends the run clears, and the mesh was asked before the first control was written. With one pair listed by neither end and one by one end only, the run ends as no-mesh, names both pairs by slot and the end that does not list, clears nothing, and NO control was written, nothing preloaded and no link cut',
    good.out.clearance.ok === true && i >= 0 && j > i && holed.r.outcome === 'no-mesh' && /b1-2/.test(holed.r.meshProblem) && /b2-3/.test(holed.r.meshProblem) && /b2-1 does not list/.test(holed.r.meshProblem) && /7 of 9/.test(holed.r.meshProblem) && holed.out.clearance.ok === false && holed.r.gate.ok === false && wrote(holed.x).length === 0,
    J([good.out.clearance.ok, i, j, holed.r?.outcome, holed.r?.meshProblem ?? null, wrote(holed.x)]));
}
{
  const lying = await real({ ...FULL, mutual: 8 }), four = await real({ crossPairs: 4, mutual: 4, missing: [], oneSided: [], complete: true }), nothing = await real(null);
  const threw = await real(() => { throw new Error('census unknown: b2-2 could not be read (ECONNREFUSED)'); }), noFlag = await real({ crossPairs: 9, mutual: 9, missing: [], oneSided: [] });
  const all = [lying, four, nothing, threw, noFlag];
  check('B [A] THE CONTROLLER COUNTS FOR ITSELF, AND UNKNOWN IS NOT MESHED: an answer that says complete with 8 mutual pairs of 9, one that counts 4 pairs for a roster of three and three, one with no "complete", no answer at all, and a census that throws as unknown: each ends as no-mesh with nothing written. The unknown one keeps the census\'s own words',
    all.every((t) => t.r.outcome === 'no-mesh' && wrote(t.x).length === 0 && t.out.clearance.ok === false) && /census unknown: b2-2/.test(threw.r.meshProblem) && /8 of 9/.test(lying.r.meshProblem) && /4 pairs/.test(four.r.meshProblem),
    J(all.map((t) => [t.r?.outcome, t.r?.meshProblem ?? null, wrote(t.x)])));
}
{
  const none = await real(undefined);
  check('C [A] NO MESH DRIVER, NO REAL RUN: a sheet in real mode with no baseline driver wired is refused, saying so, before any driver is called',
    none.out.ended === 'refused' && none.out.problems.some((p) => /mesh before the cut/.test(p)) && none.x.w.log.length === 0, J([none.out.ended, none.out.problems ?? null, none.x.w.log.length]));
}
console.log(`\ntest-controller-r12: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
