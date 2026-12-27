// two-roots-measure / test-controller-r7.mjs
// Aster's return of revision 6 (9baa716f and what follows). Every check was RED against ea22272 before the controller changed.
import { world, PRE, ROSTER } from './test-world.mjs';
import { runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const real = async (mut = null) => { const x = world({}); if (mut) { const ev = x.d.evidence; x.d.evidence = async (r) => { const e = await ev(r); mut(e, x.w); return e; }; } const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs[0] }; };
const shut = (x) => x.out.clearance.ok === false && x.r.gate.missing.some((m) => m.includes('both directions'));
console.log('test-controller-r7: the cases returned on revision 6');
{ // A: the SOURCE of every row, on both streams
  const slotOf = (short) => ROSTER.find((r) => r.id.startsWith(short)).name;
  const ok = await real((e) => { for (const r of e.faultRows) if (r.from) r.relay = slotOf(r.from); });
  const noObsRelay = await real((e) => { for (const o of e.rows) delete o.relay; }), noFaultRelay = await real((e) => { for (const r of e.faultRows) delete r.relay; });
  const unknown = await real((e) => { for (const r of e.faultRows) r.relay = 'unknown'; }), wrongMember = await real((e) => { for (const r of e.faultRows) r.relay = 'b1-3'; });
  check('A [A] EVERY ROW NAMES THE RELAY WHOSE FILE IT CAME FROM, AND A SENT FRAME CAME FROM ITS SENDER\'S FILE: with each frame row carrying the slot of the relay that sent it (b1-1 for the A root, b2-1 for the B root) the run clears. Shut, each alone: observation rows with no relay; frame rows with no relay; frame rows from a relay named "unknown"; frame rows both from b1-3, a true member that is not the sender of either',
    ok.out.clearance.ok === true && ok.r.twoWayFrames === true && [noObsRelay, noFaultRelay, unknown, wrongMember].every(shut) && noObsRelay.r.completedUnderFault === 0 && wrongMember.r.twoWayWindow.wrongSource === 2, J([ok.out.clearance, [noObsRelay, noFaultRelay, unknown, wrongMember].map((x) => [x.r.twoWayFrames, x.out.clearance.ok, x.r.twoWayWindow])]));
}
{ // B: a decision is not a send (Aster f05419f2)
  const ok = await real();
  const out = (e, f) => { for (const r of e.faultRows) if (r.action === 'outcome') f(r); };
  const failed = await real((e) => out(e, (r) => { r.result = 'transport-error'; })), notTaken = await real((e) => out(e, (r) => { r.result = 'not-consumed'; })), noVerdict = await real((e) => out(e, (r) => { r.result = 'no-verdict'; }));
  const noOutcome = await real((e) => { e.faultRows = e.faultRows.filter((r) => r.action !== 'outcome'); }), otherEid = await real((e) => out(e, (r) => { r.eid += 100; })), otherRelay = await real((e) => out(e, (r) => { r.relay = r.relay === 'b1-1' ? 'b2-1' : 'b1-1'; }));
  check('B1 [A] A FRAME COUNTS WHEN ITS ROUTE REPORTED IT TAKEN, NOT WHEN THE SWITCH DECIDED TO PASS IT: each decision row has an outcome row of the same relay and emission saying consumed, and the run clears. Shut: outcomes that say transport error, not consumed, or no verdict; no outcome rows at all; outcomes of another emission; outcomes from the other relay\'s file',
    ok.out.clearance.ok === true && ok.r.twoWayWindow.taken === 2 && [failed, notTaken, noVerdict, noOutcome, otherEid, otherRelay].every(shut) && noOutcome.r.twoWayWindow.taken === 0, J([ok.r.twoWayWindow, [failed, notTaken, noVerdict, noOutcome, otherEid, otherRelay].map((x) => [x.r.twoWayFrames, x.r.twoWayWindow.taken])]));
  const otherType = await real((e) => { for (const r of e.faultRows) r.type = 'other'; });
  check('B2 [A] ONLY HAND-OVER FRAMES COUNT: the same rows with their type changed to one that is not a hand-over type do not open the item', shut(otherType), J(otherType.r.twoWayWindow));
  const base = (e) => e.faultRows.find((r) => r.action === 'pass');
  const hanging = await real((e) => { const b = base(e); e.faultRows.push({ ...b, eid: 900, action: 'delay', at: b.at + 1 }); });
  const orphan = await real((e) => { const b = base(e); e.faultRows.push({ ...b, eid: 901, action: 'release', at: b.at + 1 }); });
  const twice = await real((e) => { const b = base(e); e.faultRows.push({ ...b, eid: 902, action: 'delay', at: b.at + 1 }, { ...b, eid: 902, action: 'release', at: b.at + 2 }, { ...b, eid: 902, action: 'discard', at: b.at + 3 }); });
  const paired = await real((e) => { const b = base(e); e.faultRows.push({ ...b, eid: 903, action: 'delay', at: b.at + 1 }, { ...b, eid: 903, action: 'release', at: b.at + 2 }, { relay: b.relay, runId: b.runId, topic: b.topic, type: b.type, eid: 903, action: 'outcome', result: 'consumed', at: b.at + 3 }); });
  check('B3 [A] EVERY DELAYED FRAME HAS ONE END, BY EMISSION, NOT BY COUNT: a delay with no release or discard shuts the item. So does a release with no delay before it, and a delay that was both released and discarded. One delay with its one release keeps it open',
    shut(hanging) && hanging.r.twoWayWindow.queueProblems >= 1 && shut(orphan) && shut(twice) && paired.out.clearance.ok === true && paired.r.twoWayWindow.queueProblems === 0, J([hanging, orphan, twice, paired].map((x) => [x.r.twoWayFrames, x.r.twoWayWindow.queueProblems])));
  const dirty = await real((e) => { e.fullRounds = [...e.fullRounds, e.fullRounds[0].slice(0, 31)]; }), notString = await real((e) => { e.fullRounds = [...e.fullRounds, 7]; });
  check('B4 [A] THE LIST OF FULL ROUND IDS MUST BE CLEAN TO BE USED: one malformed entry beside the valid ones, a 31-hex id sharing the valid prefix or a value that is not a string, is not filtered away quietly. The list is not used and the item is unproven',
    shut(dirty) && dirty.r.twoWayWindow.fullRoundsClean === false && shut(notString) && ok.r.twoWayWindow.fullRoundsClean === true, J([dirty.r.twoWayWindow, notString.r.twoWayWindow]));
}
console.log(`\ntest-controller-r7: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
