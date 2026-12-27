// two-roots-measure / test-controller-r11.mjs
// The controller reads the release latch: a watchdog's release closes the measurement (Aster ea170ced). RED against 22e342a.
import { world, PRE } from './test-world.mjs';
import { runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
// `when(x, n)` says whether the latch reads released at the n-th time it is asked
const real = async (when) => { const x = world({}); let asked = 0; if (when === null) delete x.d.released; if (when) x.d.released = async () => { asked++; x.w.log.push('released?'); const r = when(x, asked); if (r === 'throw') throw new Error('latch unreadable'); return r; };
  const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs[0], x, asked }; };
const after = (x, name) => x.w.log.slice(x.w.log.lastIndexOf('released?') + 1).includes(name);
console.log('test-controller-r11: a watchdog\'s release closes the measurement');

{
  const never = await real(() => false), none = await real(null);
  const inHold = await real((x) => (x.w.linkCut && !x.w.wrote ? { why: 'the controller\'s heartbeat has not changed for 90000 ms' } : false));   // released while the cut is held, before anything is written
  const wroteAfter = inHold.x.w.log.includes('writeEachSide');
  check('A [A] A RELEASE DURING THE CUT ENDS THE RUN AS watchdog-released: with a latch that never reads released the run clears, and the latch was asked many times; with no latch driver the sheet is refused (R31). A latch that reads released while the cut is held ends the run as watchdog-released with the watchdog\'s reason, its gate shut, and NOTHING is written on either side after it',
    never.out.clearance.ok === true && never.asked >= 10 && none.out.ended === 'refused' && inHold.r.outcome === 'watchdog-released' && /heartbeat/.test(String(inHold.r.watchdog)) && inHold.out.clearance.ok === false && inHold.r.gate.ok === false && wroteAfter === false,
    J([never.out.clearance.ok, never.asked, none.out.ended, inHold.r.outcome, inHold.r.watchdog ?? null, wroteAfter]));
}
{
  // released only at the very end: every earlier look says no. The run had converged and every item was open.
  let last = null; const atEnd = await real((x, n) => { last = n; return x.w.log.includes('reconcile') && x.w.log.filter((c) => c === 'clearControl').length >= 1 ? true : false; });
  const unreadable = await real((x) => (x.w.log.includes('reconcile') && x.w.log.includes('clearControl') ? 'throw' : false));
  check('B [A] A RELEASE FOUND AT THE END STILL CLOSES IT: the run converged with every item open, and the latch reads released only when it is asked after the clean-up. The outcome is watchdog-released, the earlier outcome is kept beside it, and nothing is cleared. A latch that cannot be READ at the end closes the measurement too: unknown is not "not released"',
    atEnd.r.outcome === 'watchdog-released' && atEnd.r.priorOutcome === 'converged' && atEnd.out.clearance.ok === false && atEnd.r.gate.ok === false && unreadable.r.outcome === 'watchdog-released' && /could not be read/.test(String(unreadable.r.watchdog)) && unreadable.out.clearance.ok === false,
    J([[atEnd.r.outcome, atEnd.r.priorOutcome ?? null, atEnd.out.clearance.ok], [unreadable.r.outcome, unreadable.r.watchdog ?? null]]));
}
{
  // released after the link was released and before one root stands: the run must stop THERE, not carry on to the end
  const mid = await real((x) => x.w.releasedAt !== null);
  check('C [A] A RELEASE IS ACTED ON WHEN IT IS SEEN, NOT ONLY AT THE END: a latch that reads released once the link has been released ends the run as watchdog-released then and there. No reconciliation is called after it: no reader joins a mesh the watchdog has closed',
    mid.r.outcome === 'watchdog-released' && !mid.x.w.log.includes('reconcile') && !mid.x.w.log.includes('evidence') && mid.out.clearance.ok === false, J([mid.r.outcome, mid.x.w.log.includes('reconcile'), mid.x.w.log.includes('evidence')]));
}
console.log(`\ntest-controller-r11: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
