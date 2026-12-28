// two-roots-measure / test-controller-r12.mjs
// R29: the six relays are meshed BEFORE the cut, or nothing is written (run sheet v0.12, precondition 10). RED against 282fb96.
import { world, PRE } from './test-world.mjs';
import { runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const FULL = { crossPairs: 9, mutual: 9, missing: [], oneSided: [], complete: true, pairs: ['b1-1', 'b1-2', 'b1-3'].flatMap((a) => ['b2-1', 'b2-2', 'b2-3'].map((b) => ({ a, b, aListsB: true, bListsA: true }))) };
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
{
  // R29 hardened (revision 22; Aster 4fbab659): an answer that contradicts itself is not a mesh
  const A3 = ['b1-1', 'b1-2', 'b1-3'], B3 = ['b2-1', 'b2-2', 'b2-3'], PAIRS = A3.flatMap((a) => B3.map((b) => ({ a, b, aListsB: true, bListsA: true })));
  const withMissing = await real({ ...FULL, missing: [['b1-2', 'b2-3']] }), withOneSided = await real({ ...FULL, oneSided: [{ pair: ['b1-1', 'b2-1'], notListedBy: 'b2-1' }] });
  const noLists = await real({ crossPairs: 9, mutual: 9, complete: true }), badList = await real({ ...FULL, missing: 'none' });
  const holePair = await real({ ...FULL, pairs: PAIRS.map((p, i) => (i === 4 ? { ...p, bListsA: false } : p)) }), shortPairs = await real({ ...FULL, pairs: PAIRS.slice(0, 8) }), dupPairs = await real({ ...FULL, pairs: [...PAIRS.slice(0, 8), PAIRS[0]] }), vague = await real({ ...FULL, pairs: PAIRS.map((p, i) => (i === 2 ? { a: p.a, b: p.b } : p)) });
  const kept = await real({ ...FULL, pairs: PAIRS }), bare = await real(FULL);
  const refused = (x, re) => x.r.outcome === 'no-mesh' && re.test(String(x.r.meshProblem)) && wrote(x.x).length === 0 && x.out.clearance.ok === false;
  check('D [A] A MESH ANSWER THAT CONTRADICTS ITSELF IS REFUSED, AND THE PAIR OBSERVATIONS ARE KEPT: nine of nine and "complete" beside a pair listed by neither end, or beside a one-sided pair, is refused as contradicting itself with nothing written. So is an answer without its two lists, or with a list that is not a list. When the answer carries the pair observations, they must be nine distinct pairs each listed from both ends: one pair not listed by one end, eight pairs, a repeated pair, and a pair that does not say are each refused. A consistent answer clears, and its nine observations are kept in the report (an answer WITHOUT observations is case E)',
    refused(withMissing, /contradicts itself/) && refused(withOneSided, /contradicts itself/) && refused(noLists, /contradicts itself|gave no list/) && refused(badList, /contradicts itself|gave no list/)
      && refused(holePair, /b1-2 and b2-2/) && refused(shortPairs, /8 pair observations/) && refused(dupPairs, /distinct/) && refused(vague, /does not say/)
      && kept.out.clearance.ok === true && Array.isArray(kept.r.meshBefore?.pairs) && kept.r.meshBefore.pairs.length === 9 && kept.r.meshBefore.pairs.every((p) => p.aListsB === true && p.bListsA === true) && bare.out.clearance.ok === true && bare.r.meshBefore?.pairs?.length === 9,
    J([withMissing, withOneSided, noLists, badList, holePair, shortPairs, dupPairs, vague].map((x) => [x.r.outcome, x.r.meshProblem ?? null, wrote(x.x).length]).concat([[kept.out.clearance.ok, kept.r.meshBefore?.pairs?.length ?? null, bare.out.clearance.ok, bare.r.meshBefore?.pairs ?? 'absent']])));
}
{
  // revision 23: on a GATED run the nine observations are required, not optional
  const A3 = ['b1-1', 'b1-2', 'b1-3'], B3 = ['b2-1', 'b2-2', 'b2-3'], PAIRS = A3.flatMap((a) => B3.map((b) => ({ a, b, aListsB: true, bListsA: true })));
  const SUMMARY = { crossPairs: 9, mutual: 9, missing: [], oneSided: [], complete: true };
  const none = await real(SUMMARY), nul = await real({ ...SUMMARY, pairs: null }), withPairs = await real({ ...SUMMARY, pairs: PAIRS });
  check('E [A] A GATED RUN NEEDS THE NINE OBSERVATIONS THEMSELVES: run 0 is gated. A mesh answer that gives the count, the two empty lists and "complete", and no pair observations (or null in their place), ends as no-mesh, says it gave no pair observations, and nothing is written. The same answer with its nine observations clears and they are in the report',
    [none, nul].every((x) => x.r.outcome === 'no-mesh' && /no pair observations/.test(String(x.r.meshProblem)) && wrote(x.x).length === 0 && x.out.clearance.ok === false) && withPairs.out.clearance.ok === true && withPairs.r.meshBefore?.pairs?.length === 9,
    J([[none.r.outcome, none.r.meshProblem ?? null, wrote(none.x).length], [nul.r.outcome, nul.r.meshProblem ?? null], [withPairs.out.clearance.ok, withPairs.r.meshBefore?.pairs?.length ?? null]]));
}
{
  // revision 24 (Aster 830bcfcd): the nine observations are OF THE ROSTER's nine pairs, not nine distinct strings
  const swap = (i, ch) => ({ ...FULL, pairs: FULL.pairs.map((p, j) => (j === i ? { ...p, ...ch } : p)) });
  const off = await real(swap(0, { a: 'off-roster' })), sameSide = await real(swap(0, { a: 'b2-2' })), reversed = await real(swap(0, { a: 'b2-1', b: 'b1-1' })), bOff = await real(swap(4, { b: 'b3-9' })), bSame = await real(swap(4, { b: 'b1-3' }));
  const shuffled = await real({ ...FULL, pairs: [...FULL.pairs].reverse() });
  const refused = (x, re) => x.r.outcome === 'no-mesh' && re.test(String(x.r.meshProblem)) && wrote(x.x).length === 0 && x.out.clearance.ok === false;
  check('F [A] THE OBSERVATIONS ARE BOUND TO THE ROSTER: nine distinct pairs in which one end is a name the roster does not have, or a relay of the SAME side, or the pair is given the other way round, are each refused before anything is written, naming the pair. The order of the nine rows does not matter: the same nine reversed clears',
    refused(off, /off-roster/) && refused(sameSide, /b2-2 and b2-1/) && refused(reversed, /b2-1 and b1-1/) && refused(bOff, /b3-9/) && refused(bSame, /b1-3/) && shuffled.out.clearance.ok === true && shuffled.r.meshBefore?.pairs?.length === 9,
    J([off, sameSide, reversed, bOff, bSame].map((x) => [x.r.outcome, x.r.meshProblem ?? null, wrote(x.x).length]).concat([[shuffled.out.clearance.ok]])));
}
console.log(`\ntest-controller-r12: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
