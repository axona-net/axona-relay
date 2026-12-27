// two-roots-measure / test-controller-r15.mjs
// R32 (revision 21; Aster 05380195). The release latch is asked BEFORE the first effect and before every later write, a
// latch that cannot be read closes the measurement wherever it is asked, and neither the latch nor the read of the mesh
// before the cut is a bare await. RED against b00e4162.
import { world, PRE, RUN, ROSTER } from './test-world.mjs';
import { runSheet, runOne, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
// `when(x, n)` answers the n-th time the latch is asked: false, true, { why }, 'throw' (unreadable) or 'hang' (never answers)
const latchOf = (x, when) => { const s = { asked: 0 }; x.d.released = async () => { s.asked++; x.w.log.push('released?'); const r = when(x, s.asked); if (r === 'throw') throw new Error('EIO: i/o error, read'); if (r === 'hang') return new Promise(() => {}); return r; }; return s; };
const real = async (when, o = {}) => { const x = world(o), s = latchOf(x, when); const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs[0], x, asked: s.asked, log: x.w.log }; };
const MEASURE = ['topic', 'setControl', 'preload', 'linkCut', 'writeEachSide', 'reconcile'];          // every call of a run that writes or joins
const did = (log) => MEASURE.filter((c) => log.includes(c));
const afterFirst = (log, name, what) => { const i = log.indexOf(name); return i >= 0 && log.slice(i + 1).includes(what); };
console.log('test-controller-r15: the latch is asked before the first effect and before every write');

{
  const from0 = await real(() => true), eio0 = await real(() => 'throw');
  check('A [A] RELEASED BEFORE THE RUN BEGAN, NOTHING IS WRITTEN: a latch that reads released from the first time it is asked ends the run as watchdog-released with no topic made, no frame control written, no preload and no cut. The same when the latch cannot be READ from the start (an i/o error): unknown is not "not released", and the reason says it could not be read',
    from0.r.outcome === 'watchdog-released' && did(from0.log).length === 0 && from0.out.clearance.ok === false && eio0.r.outcome === 'watchdog-released' && /could not be read/.test(String(eio0.r.watchdog)) && did(eio0.log).length === 0,
    J([[from0.r.outcome, did(from0.log)], [eio0.r.outcome, eio0.r.watchdog ?? null, did(eio0.log)]]));
}
{
  const afterControl = await real((x) => x.w.log.includes('setControl')), afterPreload = await real((x) => x.w.log.includes('preload'));
  const cleaned = (r) => r.log.includes('clearControl') && afterFirst(r.log, 'released?', 'clearControl');
  check('B [A] A RELEASE BETWEEN TWO WRITES STOPS THE NEXT ONE, AND THE CLEAN-UP STILL WRITES ITS DISABLE: released once the frame control is written, no preload follows; released once the preload is done, no cut follows. In both the frame control is removed afterwards, and the outcome is watchdog-released',
    afterControl.r.outcome === 'watchdog-released' && !afterControl.log.includes('preload') && !afterControl.log.includes('linkCut') && cleaned(afterControl) && afterPreload.r.outcome === 'watchdog-released' && afterPreload.log.includes('preload') && !afterPreload.log.includes('linkCut') && cleaned(afterPreload),
    J([[afterControl.r.outcome, did(afterControl.log), cleaned(afterControl)], [afterPreload.r.outcome, did(afterPreload.log), cleaned(afterPreload)]]));
}
{
  // unreadable ONCE, at the first ask after the cut is in place: the marker was there and could not be parsed, then it reads as absent again
  let hit = false; const once = await real((x) => { if (!hit && x.w.linkCut) { hit = true; return 'throw'; } return false; });
  const beforeReader = await real((x) => x.w.log.includes('evidence'));
  check('C [A] UNREADABLE ONCE IS ENOUGH, AND NO READER JOINS A CLOSED RUN: a latch that fails to read a single time while the cut is held ends the run as watchdog-released ("could not be read"), nothing is written on either side after it, and the cut and the frame control are both released by the clean-up. A release that arrives after the evidence was read and before the reconciliation means the reader node never joins',
    once.r.outcome === 'watchdog-released' && /could not be read/.test(String(once.r.watchdog)) && !once.log.includes('writeEachSide') && once.log.includes('linkRelease') && once.log.includes('clearControl') && once.out.clearance.ok === false
      && beforeReader.r.outcome === 'watchdog-released' && beforeReader.log.includes('evidence') && !beforeReader.log.includes('reconcile'),
    J([[once.r.outcome, once.r.watchdog ?? null, did(once.log)], [beforeReader.r.outcome, did(beforeReader.log)]]));
}
{
  // a latch, and a mesh read, that never answer. Real time is bounded here: each case must return well inside 5 s.
  const SMALL = { ...RUN, setupMs: 200, cutMs: 40, checkMs: 10, edgeBudgetMs: 200, budgetMs: 200, settleMs: 20, cleanMs: 20, probeMs: 100, cleanupMs: 200, pollMs: 5, callMs: 60 };
  const timed = async (prep) => { const x = world({}); prep(x); const t0 = performance.now(); const rep = await Promise.race([runOne(SMALL, x.d, { now: x.now, mono: x.now, sleep: x.sleep, hard: true, roster: ROSTER, runId: PRE.runId }), new Promise((r) => setTimeout(() => r(null), 5_000))]); return { rep, x, log: x.w.log, tookMs: Math.round(performance.now() - t0) }; };
  const hangLatch = await timed((x) => { latchOf(x, () => 'hang'); });
  const hangMesh = await timed((x) => { x.d.baselineMesh = () => { x.w.log.push('baselineMesh'); return new Promise(() => {}); }; });
  const hangEnd = await timed((x) => { latchOf(x, (y) => (y.w.log.includes('reconcile') && y.w.log.includes('clearControl') ? 'hang' : false)); });
  check('D [A] NEITHER THE LATCH NOR THE MESH READ CAN HOLD THE RUN OPEN: a latch that never answers ends the run as watchdog-released ("could not be read") with nothing written; a read of the mesh before the cut that never answers ends it as no-mesh with nothing written; a latch that stops answering only at the last look, after the clean-up, still closes the run as watchdog-released. Each returned inside 5 s of real time',
    hangLatch.rep?.outcome === 'watchdog-released' && /could not be read/.test(String(hangLatch.rep?.watchdog)) && did(hangLatch.log).length === 0
      && hangMesh.rep?.outcome === 'no-mesh' && !hangMesh.log.includes('setControl') && !hangMesh.log.includes('linkCut')
      && hangEnd.rep?.outcome === 'watchdog-released' && /could not be read/.test(String(hangEnd.rep?.watchdog)) && hangEnd.rep?.gate?.ok === false,
    J([[hangLatch.rep?.outcome ?? 'HUNG', hangLatch.rep?.watchdog ?? null, did(hangLatch.log), hangLatch.tookMs], [hangMesh.rep?.outcome ?? 'HUNG', hangMesh.rep?.meshProblem ?? null, hangMesh.tookMs], [hangEnd.rep?.outcome ?? 'HUNG', hangEnd.rep?.watchdog ?? null, hangEnd.tookMs]]));
}
{
  const never = await real(() => false); const i = never.log.indexOf('released?');
  check('E [A] THE ORDER, ON A RUN THAT IS NEVER RELEASED: the run still converges and clears, and the first question to the latch comes before the topic is made, which is before any control is written',
    never.r.outcome === 'converged' && never.out.clearance.ok === true && i >= 0 && i < never.log.indexOf('topic') && never.log.indexOf('topic') < never.log.indexOf('setControl'),
    J([never.r.outcome, never.out.clearance.ok, i, never.log.indexOf('topic'), never.log.indexOf('setControl')]));
}
console.log(`\ntest-controller-r15: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
