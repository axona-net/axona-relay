// two-roots-measure / test-controller-r6.mjs
// Aster's return of revision 5 (792e74b8, f3766708), one check per case. Every check here was RED against the controller
// at af24406 before it was changed (ops/STATE.md, 12-26 20:4xZ). Real mode, RUN0 and SHEET0, the fake world, fake time.
import { world, PRE, ROSTER, RUN, B_ID } from './test-world.mjs';
import { runOne, runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const real = async (tweak = null, o = {}) => { const x = world(o); if (tweak) tweak(x); const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { ...x, out, r: out.runs[0] }; };
const rows = (mut, o = {}) => real((x) => { const ev = x.d.evidence; x.d.evidence = async (r) => { const e = await ev(r); mut(e, x.w); return e; }; }, o);
const shut = (x, word) => x.out.clearance.ok === false && x.r.gate.ok === false && x.r.gate.missing.some((m) => m.includes(word));
console.log('test-controller-r6: the cases returned on revision 5');

{ // A: both streams are bound to this run before anything is scored
  const ok = await real();
  const early = (e, w) => { for (const r of e.faultRows) r.at = w.releasedAt + 1; };
  const oldOffer = await rows((e, w) => { early(e, w); const o = e.rows.find((r) => r.ev === 'merge-offer'); e.rows.unshift({ ...o, runId: 'old', t: w.releasedAt - 2000 }); });
  const oldDone = await rows((e) => { const c = e.rows.find((r) => r.ev === 'merge-complete'); e.rows.push({ ...c, runId: 'old', t: c.t + 2500 }); for (const r of e.faultRows) r.at = c.t + 1500; });
  const wrongRun = await rows((e) => { for (const o of e.rows) o.runId = 'wrong-run'; }), noRun = await rows((e) => { for (const o of e.rows) delete o.runId; });
  const unknown = await rows((e) => { for (const o of e.rows) o.relay = 'unknown'; });
  check('A1 [A] AN OBSERVATION ROW IS OF THIS RUN AND OF ONE OF THE SIX, OR IT IS NOT READ: a clean real run clears. A copy of the offer marked another run and stamped 2 s before the release does not stretch the round to reach frames at release + 1 ms. A copy of the completion marked another run does not stretch it the other way. With every observation marked another run, marked no run, or from a relay that is not one of the six, no round is found at all: the item is shut and so is "a round completed"',
    ok.out.clearance.ok === true && ok.r.twoWayFrames === true && shut(oldOffer, 'both directions') && shut(oldDone, 'both directions') && [wrongRun, noRun, unknown].every((x) => shut(x, 'both directions') && x.r.completedUnderFault === 0),
    J([ok.out.clearance, [oldOffer, oldDone, wrongRun, noRun, unknown].map((x) => [x.r.twoWayFrames, x.out.clearance.ok, x.r.completedUnderFault])]));
  // the same stale rows, now marked with THIS run's id: two candidates for one round's offer, or for its completion
  const twoOffers = await rows((e, w) => { early(e, w); const o = e.rows.find((r) => r.ev === 'merge-offer'); e.rows.unshift({ ...o, t: w.releasedAt + 0.5 }); });
  const twoDone = await rows((e) => { const c = e.rows.find((r) => r.ev === 'merge-complete'); e.rows.push({ ...c, t: c.t + 2500 }); for (const r of e.faultRows) r.at = c.t + 1500; });
  const offerOutside = await rows((e, w) => { const o = e.rows.find((r) => r.ev === 'merge-offer'); o.t = w.releasedAt - 5; });
  check('A2 [A] ONE OFFER AND ONE COMPLETION MAKE A SPAN; TWO OF EITHER MAKE NONE: a round with two offer rows of this run, or two completion rows, has no span that can be named, and the item is unproven. An offer outside the window gives no span either',
    shut(twoOffers, 'both directions') && twoOffers.r.twoWayWindow.ambiguousRounds >= 1 && shut(twoDone, 'both directions') && shut(offerOutside, 'both directions'), J([twoOffers, twoDone, offerOutside].map((x) => [x.r.twoWayFrames, x.r.twoWayWindow])));
  const coarse = await rows((e) => { e.sources = { ...e.sources, 'b2-2': 'relay-log' }; }), unsaidSrc = await rows((e) => { delete e.sources; });
  check('A3 [A, O] A WHOLE-SECOND LOG CANNOT OPEN A 250 ms ITEM: when one relay\'s rows came from its relay log (whole seconds) and not its observation log, the item is shut and says why. So is evidence that does not say where each relay\'s rows came from',
    shut(coarse, 'both directions') && coarse.r.twoWayWindow.msSources === false && shut(unsaidSrc, 'both directions') && ok.r.twoWayWindow.msSources === true, J([coarse.r.twoWayWindow, unsaidSrc.r.twoWayWindow]));
}
{ // B: the gap between stop checks is measured from dispatch to dispatch
  let n = 0; const slow = await real((x) => { const sc = x.d.stopCheck; x.d.stopCheck = async () => { if (++n === 3) x.w.t += 40_000; return sc(); }; const pl = x.d.preload; x.d.preload = async (r) => { x.w.t += 40_000; return pl(r); }; });
  let m = 0; const under = await real((x) => { const sc = x.d.stopCheck; x.d.stopCheck = async () => { if (++m === 3) x.w.t += 30_000; return sc(); }; const pl = x.d.preload; x.d.preload = async (r) => { x.w.t += 39_000; return pl(r); }; });
  let k = 0; const checkItself = await real((x) => { const sc = x.d.stopCheck; x.d.stopCheck = async () => { if (++k === 5) x.w.t += 71_000; return sc(); }; }, {}, );
  check('B [A] THE GAP IS FROM ONE STOP REQUEST TO THE NEXT, THE CHECK ITSELF INCLUDED: a stop check that takes 40 s followed by a preload that takes 40 s is 80 s between two requests. Revision 5 reported 40 and cleared. Now 80,000 ms is reported and the gate is shut. 30 s and 39 s (69 s) clears. A single stop check that takes 71 s shuts it by itself',
    slow.r.maxStopGapMs >= 80_000 && shut(slow, 'a stop was asked') && under.out.clearance.ok === true && under.r.maxStopGapMs >= 69_000 && under.r.maxStopGapMs <= 70_000 && shut(checkItself, 'a stop was asked'), J([slow.r.maxStopGapMs, slow.out.clearance.ok, under.r.maxStopGapMs, under.out.clearance, checkItself.r.maxStopGapMs]));
}
{ // C: a root with no side
  let seen = 0; const sideless = await real((x) => { const roots = x.d.roots; x.d.roots = async () => { const r = await roots(); if (x.w.releasedAt !== null && r.length === 2) { seen++; return [...r, { id: 'e'.repeat(66) }]; } return r; }; });
  const memberNoSide = await real((x) => { const roots = x.d.roots; x.d.roots = async () => { const r = await roots(); return r.length === 1 ? [{ id: r[0].id }] : r; }; });
  check('C [A] A ROOT WITH NO SIDE IS NOT A ROOT OF THE SIX: a third root from outside the roster that states no side, seen while waiting for one root, ends the run as foreign-root at the first such snapshot. So does the true winner reported without its side',
    sideless.r.outcome === 'foreign-root' && seen === 1 && sideless.out.clearance.ok === false && memberNoSide.r.outcome === 'foreign-root' && memberNoSide.out.clearance.ok === false, J([sideless.r.outcome, seen, memberNoSide.r.outcome]));
}
{ // D: the controls are checked past the hold
  const order = (await real()).w.log; const idx = (n) => order.indexOf(n), last = (n) => order.lastIndexOf(n);
  const afterWrite = order.slice(idx('writeEachSide'), order.indexOf('linkRelease')).filter((n) => n === 'controlCheck').length, afterRelease = order.slice(order.indexOf('linkRelease'), order.indexOf('clearControl')).filter((n) => n === 'controlCheck').length;
  const lostLate = await real(null, { controlLostAt: 62_000, costMs: { writeEachSide: 5_000 } }), lostAfterRelease = await real((x) => { const cc = x.d.controlCheck; x.d.controlCheck = async () => (x.w.releasedAt !== null && x.now() - x.w.releasedAt >= 2_000 ? { ok: false, problem: 'the frame control was changed by something else' } : cc()); });
  check('D [A] THE CONTROLS ARE CHECKED UNTIL THE FRAME CONTROL IS REMOVED, NOT ONLY IN THE HOLD: a check is asked after the writes and before the release, and at every poll from the release to the removal. A control lost 2 s after the hold ended, while the two sides were being written, is caught by the check before the release and ends the run as control-lost with no release asked as a measurement. One lost 2 s after the release ends it at that poll, before the edge at 4 s is ever reported',
    afterWrite >= 1 && afterRelease >= 3 && lostLate.r.outcome === 'control-lost' && lostLate.r.releasedAt === undefined && lostLate.r.cleanup.ok === true && lostAfterRelease.r.outcome === 'control-lost' && lostAfterRelease.out.clearance.ok === false && !lostAfterRelease.r.steps.some((x) => x.name === 'first edge restored'), J([afterWrite, afterRelease, lostLate.r.outcome, lostLate.r.releasedAt ?? null, lostAfterRelease.r.outcome]));
}
{ // E: round identity (Aster f14ff35a)
  const C = 'c1c1c1c1', F = C + 'af'.repeat(12);
  const ok = await real();                                             // the logs write 8 hex on both streams; the run holds the one full id
  const twin = await real(null, { corrAmbiguous: true }), none = await real(null, { noCorrMap: true });
  const shortOnly = await rows((e) => { e.fullRounds = [C]; }), hex31 = await rows((e) => { e.fullRounds = [F.slice(0, 31)]; });
  const otherShort = await rows((e) => { for (const r of e.faultRows) r.corr = 'ffffffff'; });
  const nonhex = await rows((e) => { e.fullRounds = ['nonhex!!' + 'af'.repeat(12)]; for (const r of e.faultRows) r.corr = 'nonhex!!'; for (const o of e.rows) o.ctx.corr = 'nonhex!!'; });
  const fullOnBoth = await rows((e) => { for (const r of e.faultRows) r.corr = F; for (const o of e.rows) o.ctx.corr = F; });
  const dated = await rows((e) => { e.fullRounds = [F + '-lx2k9a0', e.fullRounds[1]]; for (const r of e.faultRows) if (r.corrFull === F) r.corrFull = F + '-lx2k9a0'; });
  check('E [A] A ROUND IS NAMED BY ITS FULL ID, AND THE SHORT FORM IS DERIVED, NOT TAKEN ON TRUST: with 8-hex ids on both logs and the run holding the one 32-hex id that begins with them, the item opens and the round is reported by its full id. It opens the same when both logs carry the full id, and when the full id is a dated one. Shut: a second full id sharing the 8 hex, no full ids, a "full" id of 8 hex or of 31, frame rows whose 8 hex begin no full id of the run, and an id that is not hex on both streams with a matching "full" id',
    ok.out.clearance.ok === true && ok.r.twoWayRound === F && fullOnBoth.out.clearance.ok === true && dated.out.clearance.ok === true && dated.r.twoWayRound === F + '-lx2k9a0'
    && [twin, none, shortOnly, hex31, otherShort, nonhex].every((x) => shut(x, 'both directions')), J([ok.r.twoWayRound, fullOnBoth.out.clearance.ok, dated.r.twoWayRound, [twin, none, shortOnly, hex31, otherShort, nonhex].map((x) => [x.r.twoWayFrames, x.r.twoWayWindow.fullRounds, x.r.twoWayWindow.spans])]));
}
console.log(`\ntest-controller-r6: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
