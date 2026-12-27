// two-roots-measure / test-controller-r14.mjs
// R31: a real run needs something that can read the watchdog's latch. RED against aa0b002.
import { world, PRE } from './test-world.mjs';
import { runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const real = async (latch) => { const x = world({}); if (latch === undefined) delete x.d.released; else x.d.released = latch;
  const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, x }; };
console.log('test-controller-r14: no latch driver, no real run');

{
  const none = await real(undefined), notFn = await real(true), wired = await real(async () => false);
  check('A [A] A REAL RUN THAT CANNOT SEE THE WATCHDOG\'S RELEASE IS NOT STARTED: a sheet in real mode with no latch driver, or with something there that is not a function, is refused, saying so, before any driver is called. With a latch that reads not released the run clears',
    none.out.ended === 'refused' && none.out.problems.some((p) => /release latch/.test(p)) && none.x.w.log.length === 0 && notFn.out.ended === 'refused' && notFn.x.w.log.length === 0 && wired.out.clearance.ok === true,
    J([none.out.ended, none.out.problems ?? null, none.x.w.log.length, notFn.out.ended, wired.out.clearance?.ok]));
}
console.log(`\ntest-controller-r14: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
