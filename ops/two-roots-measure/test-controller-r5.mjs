// two-roots-measure / test-controller-r5.mjs
// Aster's return of revision 4 (cb76b734, 52d427f6), one check per case. Each was first reproduced against the controller
// at 59e9506 (ops/STATE.md, 12-26 20:0xZ). No kernel, no network, no process.
import { world, RUN, A_ID, B_ID, ROSTER, PRE } from './test-world.mjs';
import { runOne, runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, wait = (ms) => new Promise((r) => setTimeout(r, ms)), names = (g) => g.missing.join(' | ');
const one = async (o, run = RUN, opts = {}, tweak = null) => { const x = world(o); if (tweak) tweak(x); const rep = await runOne(run, x.d, { now: x.now, mono: x.now, sleep: x.sleep, roster: ROSTER, runId: PRE.runId, ...opts }); return { ...x, rep }; };
const APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
console.log('test-controller-r5: the cases returned on revision 4');

// ── 1: a writer that overtakes the release ──
{
  const FAST = { ...RUN, setupMs: 50, cutMs: 20, checkMs: 10, edgeBudgetMs: 50, budgetMs: 50, settleMs: 10, cleanMs: 10, probeMs: 10, cleanupMs: 100, pollMs: 5, callMs: 25 };
  // Aster's recipe: linkCut asks live(), then starts a write whose completion is held. It lands when the release has disabled the cut and before the release answers.
  const race = (releases) => { const x = world({ real: true }); let land = null;
    x.d.linkCut = async (run, tok) => { x.w.log.push('linkCut'); if (!tok.live()) return { acknowledged: false }; await new Promise((r) => { land = () => { x.w.linkCut = true; x.w.linkCutEver = true; r(); }; }); return { acknowledged: true }; };
    x.d.linkRelease = async () => { x.w.log.push('linkRelease'); releases.n++; if (releases.nackSecond && releases.n >= 2) return { acknowledged: false, problem: 'b2-2 did not acknowledge' }; x.w.linkCut = false; if (land) { const l = land; land = null; l(); } await wait(2); return { acknowledged: true, assisted: false }; };
    return x; };
  const r1 = { n: 0 }, a = race(r1); const ra = await runOne(FAST, a.d, { now: a.now, mono: a.now, sleep: a.sleep, hard: true, roster: ROSTER }); await wait(30);
  const r2 = { n: 0, nackSecond: true }, b = race(r2); const rb = await runOne(FAST, b.d, { now: b.now, mono: b.now, sleep: b.sleep, hard: true, roster: ROSTER }); await wait(30);
  check('1 [A] A WRITER THAT OVERTAKES THE RELEASE IS RELEASED AGAIN (real clock, hard): a link cut that asked its token, then landed after the release had disabled the cut and before the release answered, is latched. Once it settles the release is asked a SECOND time and acknowledged: the link is NOT cut afterwards, the report names the call and says the disables were redone. If that second release is not acknowledged the run is cleanup-failed and the link is still cut',
    ra.outcome === 'deadline' && ra.cleanup.ok === true && ra.cleanup.redone === true && ra.cleanup.abandoned.includes('link cut') && r1.n === 2 && a.w.linkCut === false
    && rb.outcome === 'cleanup-failed' && rb.cleanup.ok === false && b.w.linkCut === true && rb.cleanup.problems.some((p) => p.includes('after a late writer')), J([ra.outcome, ra.cleanup, r1.n, a.w.linkCut, rb.outcome, rb.cleanup.problems, b.w.linkCut]));
  // the sheet's own last clean-up must not stand in for the run's: the run's releases are refused, the sheet's last one is acknowledged
  const c = world({}); const rel = c.d.linkRelease; c.d.linkRelease = async (run) => (run !== null ? { acknowledged: false, problem: 'b2-2 did not acknowledge' } : rel(run));
  const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, c.d, { now: c.now, mono: c.now, sleep: c.sleep, pre: PRE });
  check('1′ [A] THE SHEET\'S LAST CLEAN-UP IS RECOVERY, NOT EVIDENCE: a run whose own releases were never acknowledged is cleanup-failed. The sheet then releases once more and IS acknowledged, the link is free, and the sheet still clears nothing and says why: the last clean-up does not stand in for the run\'s',
    out.runs[0]?.outcome === 'cleanup-failed' && out.finalCleanup.ok === true && c.w.linkCut === false && out.clearance.ok === false && out.clearance.why.some((w) => w.includes('recovery')), J([out.ended, out.finalCleanup, out.clearance]));
}

// ── 2: what real mode executes ──
{
  const x = world({}); const run = structuredClone(RUN0), sheet = { runs: [run], ...SHEET0, approval: APPROVAL }, pre = { ...PRE, roster: PRE.roster.map((r) => ({ ...r })) };
  let written = null; const sc = x.d.setControl; x.d.setControl = async (c, t) => { written = c.dropPct; return sc(c, t); };
  // during the check between runs, AFTER the comparison: the sheet's run, the sheet's limits and the preflight's roster are all changed
  x.d.betweenRuns = async () => { run.cutMs = 1; run.fault.dropPct = 15; run.expectedMessages = 3; sheet.wallBudgetMs = 1e12; pre.roster[0].side = 'B'; pre.roster.push({ name: 'x', id: 'f9'.repeat(33), side: 'A' }); return null; };
  const out = await runSheet(sheet, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre }); const r = out.runs[0];
  check('2 [A] REAL MODE EXECUTES ITS OWN CONSTANTS: a sheet whose run is changed to a 1 ms cut, a 15% drop and 3 messages during the check between runs, after the comparison, still runs RUN0: no drop is written, the cut is held 60 s, 30 ids are expected. A roster changed at the same moment is not the roster the run uses',
    out.ended === 'readback' && out.clearance.ok === true && written === 0 && r.steps.find((s) => s.name === 'cut held')?.ms >= 60_000 && r.expectedCount === 30 && r.rosterOk === true && r.boundMs === 1_170_000, J([out.ended, out.clearance, written, r?.steps.find((s) => s.name === 'cut held'), r?.expectedCount, r?.outcome]));
}

// ── 3: the hold, and how often a stop is asked ──
{
  const lost = await one({ controlLostAt: 20_000 }), okRun = await one({}), noDrv = await one({}, RUN, {}, (x) => { delete x.d.controlCheck; });
  const y = world({}); delete y.d.controlCheck; const refused = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, y.d, { now: y.now, mono: y.now, sleep: y.sleep, pre: PRE });
  check('3 [A] THE HOLD ENDS WHEN A CONTROL CAN NO LONGER BE READ AS WRITTEN: a link control that reads missing 20 s into the cut ends the run as control-lost at that poll, before anything is written on either side, with both controls removed. A real sheet with no such check wired is refused before any effect',
    lost.rep.outcome === 'control-lost' && lost.rep.afterMs >= 20_000 && lost.rep.afterMs < 30_000 && !lost.w.log.includes('writeEachSide') && lost.rep.cleanup.ok === true && lost.w.linkCut === false && okRun.rep.controlWatched === true && noDrv.rep.controlWatched === false
    && refused.ended === 'refused' && refused.problems.some((p) => p.includes('no check of the controls')) && y.w.log.length === 0, J([lost.rep.outcome, lost.rep.afterMs, lost.rep.controlProblem, refused.ended, refused.problems]));
  const slow = await one({ costMs: { evidence: 80_000 } }, { ...RUN, callMs: 100_000 }), tight = await one({ costMs: { evidence: 50_000 } }, { ...RUN, callMs: 100_000 }), unsaid = await one({}, { ...RUN, stopGapMs: undefined });
  check('3′ [A] THE GAP BETWEEN STOP CHECKS IS MEASURED: a driver call of 80 s leaves 80 s in which no stop was asked. The run states 70 s, so the gate is shut and names it. A call of 50 s keeps the gate open. A run that states no limit cannot open its gate',
    slow.rep.outcome === 'converged' && slow.rep.maxStopGapMs >= 80_000 && slow.rep.gate.ok === false && names(slow.rep.gate).includes('a stop was asked') && tight.rep.gate.ok === true && tight.rep.maxStopGapMs >= 50_000 && unsaid.rep.gate.ok === false && names(unsaid.rep.gate).includes('a stop was asked'), J([slow.rep.maxStopGapMs, slow.rep.gate.missing, tight.rep.maxStopGapMs, tight.rep.gate.missing]));
}

// ── 4: a frame row is evidence of this run's round, or nothing ──
{
  const rows = (mut, o = {}) => one(o, RUN, {}, (x) => { const ev = x.d.evidence; x.d.evidence = async (r) => { const e = await ev(r); mut(e, x.w); return e; }; });
  const miss = (x) => x.rep.twoWayFrames === false && x.rep.gate.ok === false && names(x.rep.gate).includes('both directions');
  const ok = await one({});
  const beforeEdge = await rows((e, w) => { for (const r of e.faultRows) r.at = w.releasedAt + 1; });
  const beforeOffer = await rows((e) => { const t = e.rows.find((r) => r.ev === 'merge-offer').t; for (const r of e.faultRows) r.at = t - 251; });
  const afterDone = await rows((e) => { const t = e.rows.find((r) => r.ev === 'merge-complete').t; for (const r of e.faultRows) r.at = t + 251; });
  const inSlack = await rows((e) => { const t = e.rows.find((r) => r.ev === 'merge-offer').t; e.faultRows[0].at = t - 200; });
  const otherRun = await one({ rowRunId: 'another-run' }), noRunId = await rows((e) => { for (const r of e.faultRows) delete r.runId; });
  const corr1 = await rows((e) => { for (const r of e.faultRows) if (r.corr) r.corr = r.corr.slice(0, 1); }), corr7 = await rows((e) => { for (const r of e.faultRows) if (r.corr) r.corr = r.corr.slice(0, 7); });
  const noMap = await one({ noCorrMap: true }), twoFull = await one({ corrAmbiguous: true });
  // one full id that a one-character id is the start of, on both streams: still refused, because one character cannot name a round
  const mapped1 = await rows((e) => { e.fullRounds = ['c'.repeat(32)]; for (const r of e.faultRows) r.corr = 'c'; for (const o of e.rows) o.ctx.corr = 'c'; });
  check('4 [A] A FRAME ROW COUNTS ONLY FOR ITS OWN ROUND OF ITS OWN RUN: rows of this run, with an 8-hex round id the run\'s map resolves to one round, stamped inside that round\'s offer-to-completion span, open the item; so does a row 200 ms before the offer, inside the 250 ms slack. Shut: both stamps 1 ms after the release (four seconds before the round), 251 ms before the offer, 251 ms after the completion, rows marked another run, rows marked no run, a round id of one character, of seven, of one character even when the map names it, no map from short ids to full, and a short id that two full ids share',
    ok.rep.twoWayFrames === true && ok.rep.gate.ok === true && ok.rep.twoWayWindow.fullRounds === 2 && ok.rep.twoWayWindow.runBound === true && inSlack.rep.twoWayFrames === true
    && [beforeEdge, beforeOffer, afterDone, otherRun, noRunId, corr1, corr7, noMap, twoFull, mapped1].every(miss), J({ ok: [ok.rep.twoWayFrames, ok.rep.gate.missing], shut: [beforeEdge, beforeOffer, afterDone, otherRun, noRunId, corr1, corr7, noMap, twoFull].map((x) => x.rep.twoWayFrames), slack: inSlack.rep.twoWayFrames }));
}

// ── 5: every root snapshot, and a cut that is applied ──
{
  const wrongSide = await one({}, RUN, {}, (x) => { const roots = x.d.roots; x.d.roots = async () => { const r = await roots(); return r.length === 1 ? [{ id: r[0].id, side: 'A' }] : r; }; });
  const third = await one({}, RUN, {}, (x) => { const roots = x.d.roots; let n = 0; x.d.roots = async () => { const r = await roots(); if (x.w.releasedAt !== null && r.length === 2 && n++ < 2) return [...r, { id: 'f9'.repeat(33), side: 'A' }]; return r; }; });
  const lateStranger = await one({}, RUN, {}, (x) => { const roots = x.d.roots; let seenSole = 0; x.d.roots = async () => { const r = await roots(); if (r.length === 1 && x.w.releasedAt !== null && ++seenSole === 3) return [{ id: 'f9'.repeat(33), side: 'B' }]; return r; }; });
  check('5 [A] EVERY ROOT SNAPSHOT IS CHECKED AGAINST THE SIX: a sole winner reported on the side its relay is not on ends the run as foreign-root. So does a third root from outside the six seen between the release and one root, and a stranger that appears as the sole root during the settle. Each run ends with both controls removed and its gate shut',
    [wrongSide, third, lateStranger].every((x) => x.rep.outcome === 'foreign-root' && x.rep.gate.ok === false && x.rep.cleanup.ok === true && x.rep.rosterOk === false && x.w.linkCut === false && x.w.frameOn === false), J([wrongSide, third, lateStranger].map((x) => [x.rep.outcome, x.rep.rosterProblem, x.rep.cleanup.ok])));
  const nack = await one({ cutNack: true }), silent = await one({}, RUN, {}, (x) => { x.d.linkCut = async () => { x.w.log.push('linkCut'); x.w.linkCutEver = true; x.w.cutAt = x.now(); x.w.wrote = false; x.w.linkCut = true; }; });
  check('5′ [A] A CUT IS HELD ONLY WHEN IT WAS APPLIED: a linkCut that answers not acknowledged ends the run as cut-unverified before the hold: no separation is asked, nothing is written, and the release is still asked and acknowledged. A linkCut that answers nothing at all is treated the same, though it did cut',
    nack.rep.outcome === 'cut-unverified' && !nack.w.log.includes('separated') && !nack.w.log.includes('writeEachSide') && nack.w.log.includes('linkRelease') && nack.rep.cleanup.ok === true && nack.rep.gate.ok === false
    && silent.rep.outcome === 'cut-unverified' && silent.w.linkCut === false && silent.rep.cleanup.ok === true, J([nack.rep.outcome, nack.rep.cutProblem, nack.w.log.slice(-4), silent.rep.outcome, silent.w.linkCut]));
}

console.log(`\ntest-controller-r5: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
