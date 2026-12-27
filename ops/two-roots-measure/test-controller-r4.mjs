// two-roots-measure / test-controller-r4.mjs
// Aster's return of revision 3 (5018f8ce R1 to R3, 2c0a75c2 R4 to R6, 3ae86bc7 the roster), one check per case.
// Each case was first reproduced against the controller at 53d6948 (ops/STATE.md, 12-26). No kernel, no network, no process.
import { mock } from 'node:test';
import { world, RUN, A_ID, B_ID, ROSTER, PRE, GOOD_READER, READER } from './test-world.mjs';
import { preflight, runOne, runSheet, worstCaseMs, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, wait = (ms) => new Promise((r) => setTimeout(r, ms));
const names = (g) => g.missing.join(' | ');
const one = async (o, run = RUN, opts = {}) => { const x = world(o); const rep = await runOne(run, x.d, { now: x.now, mono: x.now, sleep: x.sleep, roster: ROSTER, ...opts }); return { ...x, rep }; };
const R0 = { ...RUN0 }, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) }, SHEET = { runs: [R0], ...SHEET0, approval: APPROVAL };
const sheetOf = async (o, sheet = SHEET, opts = {}, tweak = null) => { const x = world(o); if (tweak) tweak(x); let out = null, threw = null; try { out = await runSheet(sheet, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE, ...opts }); } catch (e) { threw = String(e?.message || e); } return { ...x, out: out ?? { ended: 'THREW ' + threw, runs: [], clearance: { ok: null } } }; };
const effects = (w) => w.log.filter((n) => !['stopCheck', 'betweenRuns', 'clearControl', 'linkRelease'].includes(n));
console.log('test-controller-r4: the cases returned on revision 3');

// ── R1: an abandoned call, and a removal nobody acknowledged ──
{
  const FAST = { ...RUN, setupMs: 6, cutMs: 20, checkMs: 10, edgeBudgetMs: 10, budgetMs: 10, settleMs: 10, cleanMs: 10, probeMs: 10, cleanupMs: 40, pollMs: 5 };
  // Aster's recipe: real clock, hard, a linkCut that sleeps 180 ms and THEN cuts. 66 ms of measurement, 40 ms of reserve.
  const deaf = world({ real: true }); deaf.d.linkCut = async () => { deaf.w.log.push('linkCut'); await wait(180); deaf.w.linkCut = true; deaf.w.linkCutEver = true; };
  const a = await runOne(FAST, deaf.d, { now: deaf.now, mono: deaf.now, sleep: deaf.sleep, hard: true, roster: ROSTER }); const aAt = { outcome: a.outcome, prior: a.priorOutcome, ok: a.cleanup.ok, cut: deaf.w.linkCut };
  // The same driver, asking its token immediately before the write.
  const heed = world({ real: true }); heed.d.linkCut = async (run, tok) => { heed.w.log.push('linkCut'); await wait(180); if (!tok.live()) return; heed.w.linkCut = true; heed.w.linkCutEver = true; };
  const b = await runOne(FAST, heed.d, { now: heed.now, mono: heed.now, sleep: heed.sleep, hard: true, roster: ROSTER });
  await wait(260);
  check(`R1a [A] AN ABANDONED WRITE IS NOT A CLEAN RETURN (real clock, hard, bound ${worstCaseMs(FAST)} ms): a linkCut that cuts 180 ms after it was called is abandoned at the deadline. The run is cleanup-failed, names the linkCut still running, and does NOT report its clean-up as done, though at that moment the link read as released. 260 ms later the link IS cut again: the report was right not to vouch for it`,
    aAt.outcome === 'cleanup-failed' && aAt.prior === 'deadline' && aAt.ok === false && aAt.cut === false && a.cleanup.problems.some((p) => p.includes('link cut') && p.includes('still running')) && a.gate.ok === false && deaf.w.linkCut === true, J({ aAt, later: deaf.w.linkCut, problems: a.cleanup.problems }));
  check('R1a′ [A] THE TOKEN: the same slow linkCut, asking live() before it writes, cuts nothing after the clean-up began. The run is still cleanup-failed: at the hand-back the call had not returned, and the controller cannot know which kind of driver it holds',
    b.outcome === 'cleanup-failed' && heed.w.linkCut === false && b.cleanup.abandoned.includes('link cut'), J({ outcome: b.outcome, later: heed.w.linkCut, abandoned: b.cleanup.abandoned }));
  const slowRead = world({ real: true, hangAt: 'evidence', edgeAfterMs: 20, healAfterMs: 20 });
  const c = await runOne({ ...RUN, setupMs: 50, cutMs: 20, checkMs: 10, edgeBudgetMs: 100, budgetMs: 100, settleMs: 20, cleanMs: 20, probeMs: 100, cleanupMs: 100, pollMs: 5 }, slowRead.d, { now: slowRead.now, mono: slowRead.now, sleep: slowRead.sleep, hard: true, roster: ROSTER });
  check('R1a″ A READ THAT HANGS IS NAMED BUT IS NOT A WRITER: an evidence read that never returns is abandoned at the deadline and listed, and the run is a deadline with its clean-up acknowledged, not cleanup-failed',
    c.outcome === 'deadline' && c.cleanup.ok === true && c.cleanup.abandoned.includes('the evidence'), J([c.outcome, c.cleanup]));
  const nackRun = await one({ clearNack: true });
  const nackSheet = await sheetOf({}, SHEET, {}, (x) => { const orig = x.d.clearControl; let n = 0; x.d.clearControl = async () => { const r = await orig(); n++; return n >= 2 ? (x.w.frameOn = true, { acknowledged: false }) : r; }; });
  check('R1b [A] A CONTROL REMOVAL THAT IS NOT ACKNOWLEDGED IS NOT A REMOVAL: clearControl answering {acknowledged:false} without throwing ends the run cleanup-failed with its gate shut. When only the sheet\'s LAST removal is unacknowledged, the sheet is cleanup-failed and clears nothing',
    nackRun.rep.outcome === 'cleanup-failed' && nackRun.rep.gate.ok === false && nackRun.w.frameOn === true && nackSheet.out.ended === 'cleanup-failed' && nackSheet.out.clearance.ok === false, J([nackRun.rep.outcome, nackRun.rep.cleanup, nackSheet.out.ended, nackSheet.out.clearance]));
}

// ── R2 and the roster: what preflight reads ──
const R = ROSTER.map((r) => r.name), RID = PRE.runId, NOW = 1_000_000, pid = (n) => 100 + R.indexOf(n);
const LC = { path: '/run/link-control.json', digest: 'd'.repeat(64), challenge: 'ch-7' };
const ctl = (extra = {}) => ({ read: 'valid', enabled: false, cutNodes: 0, mtime: NOW - 4_000, runId: RID, ...LC, ...extra });
const pf = ({ control = {}, link = {}, ...o } = {}) => preflight({ relays: R, record: { runId: RID, relays: R.map((n) => ({ name: n })), verify: { urls: ['u'], commands: ['c'] } },
  manifest: { runId: RID, slots: Object.fromEntries(ROSTER.map((r) => [r.name, { pid: pid(r.name), start: 'S' + pid(r.name), side: r.side }])) }, nodeIdOf: (n) => ROSTER.find((r) => r.name === n).id, linkControl: LC,
  watchdog: { runId: RID, pid: 7 }, alive: (p) => p === 7, startOf: (p) => (p >= 100 ? 'S' + p : null), statusOf: (n) => ({ installed: true, observationLog: true, pid: pid(n), startedAt: 'S' + pid(n), build: 'abc', slot: n, runId: RID }),
  linkStatusOf: (n) => ({ installed: true, meshes: 1, controlAck: true, pid: pid(n), startedAt: 'S' + pid(n), build: 'abc', slot: n, runId: RID, ackAt: NOW - 1000, cutNodes: 0, control: n === 'b2-2' ? (control === null ? undefined : ctl(control)) : ctl(), ...(n === 'b2-2' ? link : {}) }),
  health: [{ name: 'b1', code: 200 }], requireHealth: ['b1'], expectBuild: 'abc', now: () => NOW, ...o });
const says = (p, word) => p.ok === false && p.problems.some((x) => x.includes(word));
{
  const good = pf();
  check('R2 [A] A DISABLED LINK CONTROL IS READ, NOT ASSUMED: preflight passes when all six report a parsed control that is disabled, cuts nothing, is of this run, at the named path and digest, with this preflight\'s challenge. It refuses a relay whose control is missing (mtime -1), unparseable, enabled, cutting 3 nodes, of another run, at another path, of another digest, answering an older challenge, or reporting no control at all; and a preflight that names no control',
    good.ok === true && says(pf({ control: { read: 'missing', mtime: -1 } }), 'b2-2: link cut has not read a valid control file (missing)') && says(pf({ control: { read: 'invalid' } }), 'has not read a valid control file (invalid)')
    && says(pf({ control: { enabled: true } }), 'is not disabled') && says(pf({ control: { cutNodes: 3 } }), 'cuts 3 node(s)') && says(pf({ link: { cutNodes: 3 } }), 'reports 3 node(s) cut') && says(pf({ control: { mtime: -1 } }), 'carries no file time')
    && says(pf({ control: { runId: 'q'.repeat(24) } }), 'of another run') && says(pf({ control: { path: '/elsewhere' } }), 'another path') && says(pf({ control: { digest: 'e'.repeat(64) } }), 'digest differs')
    && says(pf({ control: { challenge: 'ch-6' } }), "has not answered this preflight's challenge") && says(pf({ control: null }), 'nothing reported') && says(pf({ linkControl: null }), 'no disabled link control is named'), J(good.problems));
  const short = pf({ nodeIdOf: (n) => ROSTER.find((r) => r.name === n).id.slice(0, 12) }), noSide = pf({ manifest: { runId: RID, slots: Object.fromEntries(ROSTER.map((r) => [r.name, { pid: pid(r.name), start: 'S' + pid(r.name) }])) } });
  const lop = pf({ manifest: { runId: RID, slots: Object.fromEntries(ROSTER.map((r) => [r.name, { pid: pid(r.name), start: 'S' + pid(r.name), side: r.name === 'b2-3' ? 'A' : r.side }])) } });
  check('ROSTER [A 3ae86bc7] PREFLIGHT RETURNS SIX FULL IDS WITH THEIR SIDES: a clean preflight hands back the six 66-hex node ids, three on each side, and its build. Ids of 12 hex are refused, a manifest that states no side is refused, four relays on one side are refused, and a refused preflight returns no roster',
    good.roster?.length === 6 && good.roster.every((r) => /^[0-9a-f]{66}$/.test(r.id)) && good.roster.filter((r) => r.side === 'A').length === 3 && good.build === 'abc'
    && says(short, 'is not the full 66 hex') && short.roster === null && says(noSide, 'states no side') && says(lop, 'side A holds 4 relays'), J([good.roster?.length, short.problems.slice(0, 2), lop.problems]));
  const stranger = await one({ ids: ['f9'.repeat(33), B_ID] }), wrongSide = await one({ sides: ['B', 'A'] }), noRoster = await one({}, RUN, { roster: null }), okRun = await one({});
  check('ROSTER′ [A] BOTH ROOTS ARE MATCHED AGAINST THE SIX: a root under the cut whose full id is not in the roster ends the run as foreign-root before the release is asked. So does a roster member claimed on the other side. A run handed no roster cannot open its gate. A run whose roots and winner are members can',
    stranger.rep.outcome === 'foreign-root' && !stranger.w.log.slice(0, stranger.w.log.lastIndexOf('roots')).includes('linkRelease') && stranger.rep.cleanup.ok === true && wrongSide.rep.outcome === 'foreign-root'
    && noRoster.rep.gate.ok === false && names(noRoster.rep.gate).includes('relays of the roster') && okRun.rep.gate.ok === true && okRun.rep.rosterOk === true, J([stranger.rep.outcome, wrongSide.rep.outcome, noRoster.rep.gate.missing, okRun.rep.gate.missing]));
}

// ── R3: bounds that are enforced ──
{
  const thrown = await sheetOf({}, SHEET, {}, (x) => { x.d.betweenRuns = async () => { throw new Error('ping tool missing'); }; });
  const slowBetween = await sheetOf({}, SHEET, {}, (x) => { x.d.betweenRuns = async () => { x.w.t += 45_000; return null; }; });
  check('R3a [A] THE CHECK BETWEEN RUNS IS BOUNDED AND ITS THROW IS AN ANSWER: a betweenRuns that throws ends the sheet as stopped with a report, no run started, both controls asked off, nothing cleared. One that answers after its 30 s does the same',
    thrown.out.ended === 'stopped' && String(thrown.out.stop).includes('ping tool missing') && effects(thrown.w).length === 0 && thrown.out.finalCleanup?.ok === true && thrown.out.clearance.ok === false
    && slowBetween.out.ended === 'stopped' && String(slowBetween.out.stop).includes('after its 30000 ms') && effects(slowBetween.w).length === 0, J([thrown.out.ended, thrown.out.stop, slowBetween.out.ended, slowBetween.out.stop]));
  const slowRel = await sheetOf({}, SHEET, {}, (x) => { const rel = x.d.linkRelease; x.d.linkRelease = async (run) => { if (run === null) x.w.t += 1_200_000; return rel(run); }; });
  const slowClr = await sheetOf({}, SHEET, {}, (x) => { const clr = x.d.clearControl; let n = 0; x.d.clearControl = async () => { if (++n === 2) x.w.t += 29_000; return clr(); }; const rel = x.d.linkRelease; x.d.linkRelease = async (run) => { if (run === null) x.w.t += 2_000; return rel(run); }; });
  check('R3b [A] ONE CLEAN-UP DEADLINE, AND A SHEET BOUND: a final release that takes 1,200 s is not a release inside the reserve; the sheet is cleanup-failed and clears nothing. Two clean-up calls of 29 s and 2 s, each inside 30 s on its own, together miss the ONE 30 s deadline',
    slowRel.out.ended === 'cleanup-failed' && slowRel.out.clearance.ok === false && slowRel.out.finalCleanup.problems.some((p) => p.includes('after the clean-up deadline')) && slowClr.out.ended === 'cleanup-failed' && slowClr.out.clearance.ok === false, J([slowRel.out.ended, slowRel.out.finalCleanup, slowClr.out.ended, slowClr.out.finalCleanup]));
  const hang = world({ real: true, hangAt: 'evidence' }); const QUICK = { ...RUN, setupMs: 50, cutMs: 30, checkMs: 10, edgeBudgetMs: 200, budgetMs: 200, settleMs: 20, cleanMs: 20, probeMs: 100, cleanupMs: 100, pollMs: 5 }; hang.w.edgeAfterMs = 20; hang.w.healAfterMs = 20;
  const t0 = performance.now(); const hs = await runSheet({ runs: [QUICK], wallBudgetMs: 60_000 }, hang.d, { now: hang.now, mono: hang.now, sleep: hang.sleep, pre: PRE, mode: 'sim', hard: true }); const tookSim = performance.now() - t0;
  const capRun = await one({ costMs: { evidence: 70_000 } }, { ...RUN, callMs: 60_000 });
  check(`R3c [A] A BLOCKED CALL HAS ITS OWN LIMIT: with hard mode an evidence read that never returns ends its run as deadline (the sheet came back in ${Math.round(tookSim)} ms). A single call that takes 70 s against a 60 s limit per call is a deadline though the run's bound had 13 minutes left. Real mode sets hard itself`,
    hs.runs[0]?.outcome === 'deadline' && tookSim < 2_000 && capRun.rep.outcome === 'deadline' && capRun.rep.deadline.includes('60000 ms a single call has') && capRun.rep.gate.ok === false, J([hs.ended, hs.runs[0]?.outcome, Math.round(tookSim), capRun.rep.outcome, capRun.rep.deadline]));
  // Real mode, hard:false asked, a preload that never returns. The timers are the test's, so 60 s of a call's limit pass at once.
  mock.timers.enable({ apis: ['setTimeout'] });
  const stuck = world({}); stuck.d.preload = () => { stuck.w.log.push('preload'); return new Promise(() => {}); };
  let forced = null; const going = runSheet(SHEET, stuck.d, { now: stuck.now, mono: stuck.now, sleep: stuck.sleep, pre: PRE, hard: false }).then((o) => { forced = o; });
  for (let i = 0; i < 12 && forced === null; i++) { await new Promise((r) => setImmediate(r)); mock.timers.tick(30_000); }
  await new Promise((r) => setImmediate(r)); mock.timers.reset(); if (forced !== null) await going;
  check('R3d [A] REAL MODE ABANDONS, WHATEVER THE CALLER SAID: a real sheet started with hard:false and a preload that never returns still comes back. The run is cleanup-failed after a deadline, it names the preload as a writer still running, and nothing is cleared',
    forced !== null && forced.runs[0]?.outcome === 'cleanup-failed' && forced.runs[0].priorOutcome === 'deadline' && forced.runs[0].cleanup.abandoned.includes('preloaded') && forced.clearance.ok === false && stuck.w.frameOn === false, J(forced && [forced.ended, forced.runs[0]?.outcome, forced.runs[0]?.priorOutcome, forced.runs[0]?.cleanup]));
}

// ── R4: the two-way test is bound to this run's window ──
{
  const ok = await one({}), before = await one({ rowsAt: 'before-release' }), after = await one({ rowsAt: 'after-removal' }), shortId = await one({ shortFrom: true }), twoRounds = await one({ corrAmbiguous: true }), other = await one({ roundsDiffer: true }), early = await one({ offerEarly: true }), doneEarly = await one({ completeEarly: true });
  // a roster in which a second relay shares the first 10 hex of the A root: preflight refuses such a roster, and the run does not trust that it did
  const twins = await one({}, RUN, { roster: ROSTER.map((r) => (r.name === 'b1-2' ? { ...r, id: A_ID.slice(0, 10) + 'c'.repeat(56) } : r)) });
  const miss = (x) => x.rep.gate.ok === false && names(x.rep.gate).includes('both directions');
  check('R4 [A] FRAMES COUNT ONLY INSIDE THIS RUN\'S WINDOW AND ONLY WHEN THEY NAME ONE NODE AND ONE ROUND: a frame each way on one round offered and completed between the release and the control removal opens the item. The same rows stamped before the release do not, nor stamped after the removal, nor with a 6-hex sender, nor with a round id that is the prefix of two rounds, nor split across two rounds, nor on a round whose offer was made before the release, nor one whose completion is stamped before it, nor when the 10 hex of a sender fit two relays of the roster',
    miss(early) && early.rep.completedUnderFault === 1 && miss(doneEarly) && miss(twins) && twins.rep.twoWayWindow.unresolved + twins.rep.twoWayWindow.wrongSource === 2 && ok.rep.twoWayFrames === true && ok.rep.gate.ok === true && miss(before) && before.rep.twoWayWindow.outside === 2 && miss(after) && miss(shortId) && shortId.rep.twoWayWindow.unresolved + shortId.rep.twoWayWindow.wrongSource >= 1 && miss(twoRounds) && twoRounds.rep.twoWayWindow.unresolved === 2 && miss(other),
    J({ ok: [ok.rep.twoWayFrames, ok.rep.gate.missing, ok.rep.twoWayWindow], before: before.rep.twoWayWindow, after: [after.rep.twoWayFrames, after.rep.twoWayWindow], shortId: shortId.rep.twoWayWindow, twoRounds: twoRounds.rep.twoWayWindow, other: other.rep.twoWayFrames }));
}

// ── R5: the reader the run states ──
{
  const base = { exactUnion: true, unionSource: 'winner', freshReplayFull: true, readerHeldRoot: false, rootsDuringReplay: 1, rootsAfterReader: 1 };
  const g = async (extra, run = RUN) => (await one({ reconcile: { ...base, ...GOOD_READER, ...extra } }, run)).rep.gate;
  const shut = async (extra, word, run = RUN) => { const x = await g(extra, run); return x.ok === false && names(x).includes(word); };
  const bare = (await one({ reconcile: base })).rep.gate;
  check('R5 [A] THE GATE NEEDS THE READER THE RUN STATES: with rank 7, not serving, same region, full mesh, a replay of 1.2 s against 30 s, one winner throughout, full ids and role evidence, the gate opens. It is shut by rank 2, a serving reader, another region, a partial mesh, 30,001 ms, no replay time, a winner that changed while the reader was on, short ids, no role evidence, a reconciliation that says none of it, and a run that states no reader',
    (await g({})).ok === true && await shut({ readerRank: 2 }, 'the one the run states') && await shut({ readerServes: true }, 'the one the run states') && await shut({ readerSameRegion: false }, 'the one the run states') && await shut({ readerFullMesh: false }, 'the one the run states')
    && await shut({ replayMs: 30_001 }, 'inside the limit') && await shut({ replayMs: undefined }, 'inside the limit') && await shut({ winnerAtExit: A_ID }, 'one node from the reader joining') && await shut({ winnerAtJoin: undefined }, 'one node from the reader joining')
    && await shut({ fullIds: false }, 'full message ids') && await shut({ roleEvidence: undefined }, 'full message ids') && bare.ok === false && bare.missing.length === 4 && await shut({}, 'the one the run states', { ...RUN, reader: undefined }), J([(await g({})).missing, bare.missing]));
}

// ── R6: real mode is the approved baseline ──
{
  const ok = await sheetOf({});
  const refused = async (sheet, word, pre = PRE) => { const x = world({}); const out = await runSheet(sheet, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre }); return out.ended === 'refused' && out.problems.some((p) => p.includes(word)) && x.w.log.length === 0; };
  check('R6 [A] THE APPROVAL IS OF ONE BASELINE: run 0 as the sheet states it (30 messages, a 60 s cut, no frame fault, the v0.6 limits, a rank-7 reader) under a 30-minute wall passes and clears. Refused before any driver is called: an empty run 0, a 1 ms cut, a 15% drop, 29 messages, a rank-2 reader, a longer edge limit, an extra field, a 40-minute wall, an approval whose digest is of another build, a preflight with five relays, and an approval with no digest',
    ok.out.ended === 'readback' && ok.out.clearance.ok === true && ok.out.runs[0].expectedCount === 30
    && await refused({ ...SHEET, runs: [{ ...R0, empty: true }] }, 'empty differs') && await refused({ ...SHEET, runs: [{ ...R0, cutMs: 1 }] }, 'cutMs differs') && await refused({ ...SHEET, runs: [{ ...R0, fault: { dropPct: 15, delayMs: 0 } }] }, 'fault differs')
    && await refused({ ...SHEET, runs: [{ ...R0, expectedMessages: 29 }] }, 'expectedMessages differs') && await refused({ ...SHEET, runs: [{ ...R0, reader: { ...READER, rank: 2 } }] }, 'reader differs') && await refused({ ...SHEET, runs: [{ ...R0, edgeBudgetMs: 900_000 }] }, 'edgeBudgetMs differs')
    && await refused({ ...SHEET, runs: [{ ...R0, note: 'x' }] }, 'note differs') && await refused({ ...SHEET, wallBudgetMs: 2_400_000 }, "the sheet's wallBudgetMs is 2400000") && await refused(SHEET, 'not of this baseline', { ...PRE, build: 'other' })
    && await refused(SHEET, 'no roster of six', { ...PRE, roster: ROSTER.slice(0, 5) }) && await refused({ ...SHEET, approval: { run: '0', runId: PRE.runId, by: 'David' } }, 'not of this baseline'), J([ok.out.ended, ok.out.clearance, ok.out.runs[0]?.gate, ok.out.problems]));
  const none = await sheetOf({ noWrites: true }), dup = await sheetOf({}, SHEET, {}, (x) => { x.d.writeEachSide = async () => { x.w.log.push('writeEachSide'); x.w.wrote = true; return { keys: ['r:0', 'r:B'], bySide: { A: ['r:0'], B: ['r:B'] } }; }; });
  const oneSide = await sheetOf({}, SHEET, {}, (x) => { x.d.writeEachSide = async () => { x.w.log.push('writeEachSide'); x.w.wrote = true; return { keys: ['r:A', 'r:B'], bySide: { A: ['r:A', 'r:B'], B: [] } }; }; });
  const g = (x) => x.out.ended === 'gate' && x.out.clearance.ok === false && x.out.gateMissing.some((m) => m.includes('roster actually written'));
  const fw = world({}); fw.d.preload = async () => { fw.w.log.push('preload'); return { expectedKeys: ['r:0'] }; };
  const fewer = { rep: await runOne({ ...RUN, expectedMessages: 5, preload: 3 }, fw.d, { now: fw.now, mono: fw.now, sleep: fw.sleep, roster: ROSTER }) }, unsaid = await one({}, { ...RUN, expectedMessages: undefined });
  check('R6′ [A] WHAT WAS WRITTEN IS A ROSTER THE DRIVER HANDS BACK: a run 0 whose writes returned no keys ends at its gate and clears nothing. So does one whose written key repeats a preloaded one (29 distinct of 30), and one whose keys all came from one side. Three distinct ids written where the run states five shuts the gate, and so does a run that states no number',
    fewer.rep.gate.ok === false && fewer.rep.expectedCount === 3 && names(fewer.rep.gate).includes('roster actually written') && unsaid.rep.gate.ok === false && names(unsaid.rep.gate).includes('roster actually written') && g(none) && none.out.runs[0].expectedCount === 28 && g(dup) && dup.out.runs[0].expectedCount === 29 && g(oneSide), J([none.out.ended, none.out.gateMissing, dup.out.runs[0]?.expectedCount, oneSide.out.ended]));
}

console.log(`\ntest-controller-r4: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
