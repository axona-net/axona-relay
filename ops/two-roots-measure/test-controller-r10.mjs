// two-roots-measure / test-controller-r10.mjs
// The controller's side of Aster's return on the reader driver (f2f17427). Every check was RED against 5d02bec before it changed.
import { world, PRE, B_ID, GOOD_READER } from './test-world.mjs';
import { runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const real = async (wrap = null) => { const x = world({}); if (wrap) wrap(x); const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs[0], x }; };
const good = { exactUnion: true, unionSource: 'winner', freshReplayFull: true, readerHeldRoot: false, rootsDuringReplay: 1, rootsAfterReader: 1, ...GOOD_READER, joined: true, left: true };
console.log('test-controller-r10: the controller and the reader\'s reconciliation');

{ // A: the survivor is handed to the reconciliation, and a winner that was not steady opens nothing
  let seenArg = 'not called';
  const steady = await real((x) => { x.d.reconcile = async (run, expected, tok, known) => { seenArg = known; return { ...good, winnerSteady: true }; }; });
  const moved = await real((x) => { x.d.reconcile = async () => ({ ...good, winnerSteady: false }); });
  const unknown = await real((x) => { x.d.reconcile = async () => ({ ...good, winnerSteady: null }); }), unsaid = await real((x) => { x.d.reconcile = async () => { const { winnerSteady, ...rest } = good; return rest; }; });
  const shut = (y) => y.out.clearance.ok === false && y.r.winnerHeld === false && y.r.gate.missing.some((m) => m.includes('the winner was one node'));
  check('A [A] THE RECONCILIATION IS TOLD WHICH ROOT MUST STAND, AND A WINNER THAT DID NOT STAND THE WHOLE TIME OPENS NOTHING: the controller hands the reconciliation the full id of the survivor it predicted and read. A reconciliation that reports the winner steady clears. One that reports it NOT steady is shut though the winner at the join and at the exit are both the survivor; so is one that reports steady as unknown, and one that does not report it',
    steady.out.clearance.ok === true && seenArg?.survivor === B_ID && shut(moved) && shut(unknown) && shut(unsaid), J([steady.out.clearance.ok, seenArg, [moved, unknown, unsaid].map((y) => [y.out.clearance.ok, y.r.winnerHeld])]));
}
{ // B: the reader's departure is part of the clean-up
  const thrown = (left) => (x) => { x.d.reconcile = async () => { const e = new Error('reconcile: subscribe refused' + (left ? '' : '; AND the reader did not leave')); if (left !== undefined) e.readerLeft = left; throw e; }; };
  const stayed = await real(thrown(false)), leftOk = await real(thrown(true)), unsaid = await real(thrown(undefined));
  const returnedStuck = await real((x) => { x.d.reconcile = async () => ({ ...good, winnerSteady: true, left: false }); });
  const bad = (y) => y.r.cleanup.ok === false && y.r.outcome === 'cleanup-failed' && y.r.cleanup.problems.some((p) => p.includes('reader')) && y.out.clearance.ok === false;
  check('B [A] A READER THAT DID NOT LEAVE FAILS THE CLEAN-UP: a reconciliation that throws and says the reader did NOT leave ends the run as cleanup-failed, naming the reader. So does one that throws without saying, and one that returns a result with the reader still joined. One that throws and says the reader left is an error of the run, and its clean-up is ok',
    bad(stayed) && bad(unsaid) && bad(returnedStuck) && leftOk.r.cleanup.ok === true && leftOk.r.outcome === 'error' && leftOk.out.clearance.ok === false, J([stayed, unsaid, returnedStuck, leftOk].map((y) => [y.r.outcome, y.r.cleanup.ok, y.r.cleanup.problems])));
}
console.log(`\ntest-controller-r10: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
