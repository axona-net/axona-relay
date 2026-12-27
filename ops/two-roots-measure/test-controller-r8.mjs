// two-roots-measure / test-controller-r8.mjs
// Aster's return on revision 7 with the evidence reader and the write drivers (2cb5cf19). Every check was RED against
// bfd869f before the controller changed.
import { world, PRE, ROSTER, A_ID, B_ID } from './test-world.mjs';
import { runSheet, runOne, RUN0, SHEET0, baselineDigest } from './controller.mjs';
import { makeWriters } from './write-drivers.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const mid = (s, i) => (s === 'A' ? 'a' : 'b') + String(i).padStart(3, '0') + 'e'.repeat(60);
// the fake world with the REAL write drivers in it: each side's publish records its body and answers a confirmed full id
const integrated = async ({ mut = null, sheet = null, mode = 'real' } = {}) => {
  const x = world({}), bodies = [];
  const side = (s) => ({ publish: async (b) => { bodies.push(b); return { msgId: mid(s, bodies.length), confirmed: true }; }, seat: async () => true });
  const writers = makeWriters({ sides: { A: side('A'), B: side('B') } });
  const fake = x.d.writeEachSide; x.d.writeEachSide = async (run, tok) => { await fake(run, tok); return writers.writeEachSide(run, tok); };
  if (mut) mut(x);
  const out = await runSheet(sheet ?? { runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE, mode });
  return { out, r: out.runs[0], bodies, x };
};
console.log('test-controller-r8: the cases returned on revision 7 with its drivers');
{ // A: the counts of run 0, and the run id at the write drivers (finding 1)
  const ok = await integrated();
  check('A1 [A] RUN 0 UNDER THE REAL WRITE DRIVERS CLEARS: the frozen run says 28 preloaded and 1 write on each side, 28 + 2 x 1 = 30. The driver is handed the run id of the frozen preflight, writes once on each side with that id in the body, and the run clears with 30 expected',
    RUN0.preload === 28 && RUN0.writesPerSide === 1 && RUN0.preload + 2 * RUN0.writesPerSide === RUN0.expectedMessages && ok.out.clearance?.ok === true && ok.r.outcome === 'converged' && ok.r.expectedCount === 30 && ok.bodies.length === 2 && ok.bodies.every((b) => b.runId === PRE.runId) && J(ok.bodies.map((b) => b.side)) === J(['A', 'B']) && Object.isFrozen(RUN0) && !('runId' in RUN0),
    J({ preload: RUN0.preload, w: RUN0.writesPerSide, outcome: ok.r?.outcome, error: ok.r?.error ?? ok.r?.problem ?? null, clearance: ok.out.clearance, expected: ok.r?.expectedCount, bodies: ok.bodies.length }));
  const shortPre = await integrated({ mut: (x) => { x.d.preload = async () => ({ expectedKeys: Array.from({ length: 27 }, (_, i) => 'r:' + i) }); } });
  const longPre = await integrated({ mut: (x) => { x.d.preload = async () => ({ expectedKeys: Array.from({ length: 29 }, (_, i) => 'r:' + i) }); } });
  const twoOnA = await integrated({ mut: (x) => { x.d.preload = async () => ({ expectedKeys: Array.from({ length: 27 }, (_, i) => 'r:' + i) }); const f2 = x.d.writeEachSide; x.d.writeEachSide = async (run, tok) => { await f2(run, tok); return { keys: [mid('A', 1), mid('A', 2), mid('B', 1)], bySide: { A: [mid('A', 1), mid('A', 2)], B: [mid('B', 1)] } }; }; } });
  const shutW = (y) => y.out.clearance?.ok === false && y.r.writeRosterOk === false;
  check('A2 [A] THE ACTUAL COUNTS, SIDE BY SIDE: 27 preloaded, 29 preloaded, and 27 preloaded with two writes on A and one on B (which still adds up to 30) each shut the run, and the report names the count that is wrong',
    shutW(shortPre) && shutW(longPre) && shutW(twoOnA) && shortPre.r.countProblems.some((p) => p.includes('preload')) && twoOnA.r.countProblems.some((p) => p.includes('side A')), J([shortPre, longPre, twoOnA].map((y) => [y.r.outcome, y.r.writeRosterOk, y.r.countProblems ?? null, y.out.clearance?.ok])));
  // a run whose own numbers do not add up is not started (outside real mode: real mode runs RUN0 and nothing else)
  const bad = async (o) => { const x = world({}); const r = await runOne({ ...RUN0, ...o }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, roster: ROSTER, runId: PRE.runId }); return { r, calls: x.w.log.filter((c) => !['stopCheck', 'clearControl', 'linkRelease', 'controlCheck'].includes(c)) }; };
  const b1 = await bad({ writesPerSide: 2 }), b2 = await bad({ preload: undefined }), b3 = await bad({ writesPerSide: 0, preload: 30 });
  check('A3 [A] A RUN WHOSE COUNTS DO NOT ADD UP IS NOT STARTED: 28 + 2 x 2 against 30, a run that states no preload, and a run of no writes each end as an error naming the counts, with no control written, nothing preloaded and nothing cut',
    [b1, b2, b3].every((y) => y.r.outcome === 'error' && /count|preload|writes/.test(String(y.r.error ?? '')) && !y.calls.some((c) => ['setControl', 'preload', 'linkCut', 'writeEachSide'].includes(c))), J([b1, b2, b3].map((y) => [y.r.outcome, y.r.error ?? null, y.calls])));
}
{ // B: evidence that contradicts itself does not clear (finding 2)
  const real = async (mut = null) => { const x = world({}); if (mut) { const ev = x.d.evidence; x.d.evidence = async (r) => { const e = await ev(r); mut(e, x.w); return e; }; } const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs[0] }; };
  const shut = (y) => y.out.clearance.ok === false && y.r.gate.missing.some((m) => m.includes('both directions')) && y.r.twoWayWindow.lifecycleProblems >= 1;
  const pass = (e, relay) => e.faultRows.find((r) => r.action === 'pass' && r.relay === relay), outc = (e, relay) => e.faultRows.find((r) => r.action === 'outcome' && r.relay === relay);
  const ok = await real();
  const OTHER = 'd4d4d4d4' + '7e'.repeat(12);
  // Aster's four
  const swapped = await real((e) => { pass(e, 'b1-1').corrFull = OTHER; e.fullRounds = [...e.fullRounds, OTHER]; });
  const twoOutcomes = await real((e) => { const o = outc(e, 'b1-1'); e.faultRows.push({ ...o, at: o.at + 1, result: 'transport-error' }); });
  const typeChanged = await real((e) => { outc(e, 'b2-1').type = 'pubsub:replayup'; });
  const releaseFirst = await real((e) => { const p = pass(e, 'b1-1'); e.faultRows.push({ ...p, eid: 900, action: 'release', at: p.at + 1, delayMs: 5 }, { ...p, eid: 900, action: 'delay', at: p.at + 2 }); });
  check('B1 [A] FOUR CONTRADICTIONS, EACH SHUT: the clean pair clears with no lifecycle problem. Shut, each alone: a pass whose full round id is another well-formed id than its short one begins; a transport-error outcome beside the consumed one for the same relay and emission; an outcome whose frame type is not its decision\'s; a release written before its delay',
    ok.out.clearance.ok === true && ok.r.twoWayWindow.lifecycleProblems === 0 && [swapped, twoOutcomes, typeChanged, releaseFirst].every(shut), J([ok.out.clearance.ok, ok.r.twoWayWindow.lifecycleProblems, [swapped, twoOutcomes, typeChanged, releaseFirst].map((y) => [y.out.clearance.ok, y.r.twoWayFrames, y.r.twoWayWindow.lifecycleProblems ?? 'unsaid'])]));
  // the rest of the rule
  const noFull = await real((e) => { delete pass(e, 'b2-1').corrFull; });
  const badFull = await real((e) => { pass(e, 'b2-1').corrFull = pass(e, 'b2-1').corrFull.slice(0, 31); });
  const twoDecisions = await real((e) => { const p = pass(e, 'b1-1'); e.faultRows.push({ ...p, action: 'drop', at: p.at + 1 }); });
  const outcomeFirst = await real((e) => { const p = pass(e, 'b1-1'), o = outc(e, 'b1-1'); o.at = p.at - 5; e.faultRows.sort((a, b) => a.at - b.at); });
  const endpointsDiffer = await real((e) => { const p = pass(e, 'b1-1'); e.faultRows.push({ ...p, action: 'delay', at: p.at - 2, to: p.from }, { ...p, action: 'release', at: p.at - 1 }); e.faultRows = e.faultRows.filter((r) => r !== p); e.faultRows.sort((a, b) => a.at - b.at); });
  const typesDiffer = await real((e) => { const p = pass(e, 'b1-1'); e.faultRows.push({ ...p, action: 'delay', at: p.at - 2, type: 'pubsub:replayack' }); p.action = 'release'; e.faultRows.sort((a, b) => a.at - b.at); });
  const outcomeOfDiscard = await real((e) => { const p = pass(e, 'b1-1'); e.faultRows.push({ ...p, eid: 901, action: 'delay', at: p.at + 1 }, { ...p, eid: 901, action: 'discard', at: p.at + 2 }, { relay: 'b1-1', eid: 901, runId: p.runId, at: p.at + 3, action: 'outcome', result: 'consumed', type: p.type, topic: p.topic }); });
  check('B2 [A] ONE LIFECYCLE PER EMISSION, IN ITS FILE\'S ORDER: shut, each alone: a hand-over pass with no full round id; one whose full id is 31 hex; a pass AND a drop for one emission; an outcome written before its pass; a delay and a release of one emission that name different endpoints, or different frame types; an outcome for an emission that was discarded',
    [noFull, badFull, twoDecisions, outcomeFirst, endpointsDiffer, typesDiffer, outcomeOfDiscard].every(shut), J([noFull, badFull, twoDecisions, outcomeFirst, endpointsDiffer, outcomeOfDiscard].map((y) => [y.out.clearance.ok, y.r.twoWayFrames, y.r.twoWayWindow.lifecycleProblems ?? 'unsaid'])));
  // what must still clear: a delayed frame released and taken, and a clean discard beside the pair
  const delayed = await real((e) => { const p = pass(e, 'b1-1'), o = outc(e, 'b1-1'); e.faultRows.push({ ...p, action: 'delay', at: p.at - 3 }); p.action = 'release'; p.delayMs = 3; e.faultRows.sort((a, b) => a.at - b.at); });
  check('B3 [A] A TRUE LIFECYCLE STILL CLEARS: a frame delayed, released and reported taken counts as the frame of its direction', delayed.out.clearance.ok === true && delayed.r.twoWayWindow.lifecycleProblems === 0 && delayed.r.twoWayWindow.queueProblems === 0, J([delayed.out.clearance, delayed.r.twoWayWindow]));
}
{ // C: the expected root is computed here, before the release, by the kernel's order (Aster 1f121db7)
  const run = async (o = {}, mut = null) => { const x = world(o); if (mut) mut(x); const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs[0], x }; };
  const shut = (y) => y.out.clearance.ok === false && y.r.expectedRootOk === false && y.r.gate.missing.some((m) => m.includes('expected one'));
  const ok = await run();
  check('C1 [A] THE SURVIVOR IS THE ONE THE KERNEL\'S ORDER NAMES: under the cut A holds epoch 1 and B epoch 2. Before the release the controller predicts B, by epoch, from versioned claims; B remains; the run clears. The region-roles setting was asked once, and the expected-root driver of earlier revisions is not asked at all',
    ok.out.clearance.ok === true && ok.r.expectedRootOk === true && ok.r.prediction.proven === true && ok.r.prediction.rule === 'epoch' && ok.r.prediction.versioned === true && ok.r.prediction.winner === B_ID.slice(0, 10) && ok.r.claimChanged === false && ok.x.w.log.filter((c) => c === 'regionRoles').length === 1 && !ok.x.w.log.includes('expectedRoot'), J([ok.out.clearance, ok.r.prediction, ok.r.claimChanged]));
  const E = (a, b) => ({ [A_ID]: a, [B_ID]: b });
  const aHigher = await run({ epochs: E(3, 2) });                         // the kernel's order names A, B remains: the driver of old would have said B
  const noEpoch = await run({ noEpoch: true }), oneMissing = await run({ epochs: E(undefined, 2) }), unversioned = await run({ epochs: E(0, 0) }), oneZero = await run({ epochs: E(0, 2) });
  // a topic nearer B: with both claims at epoch 0 the distance fallback names B, the root that remains. Still not the versioned merge.
  const unversionedRight = await run({ epochs: E(0, 0), topicPrefix: 'b2b2b2b2b2b2' });   // the WHOLE topic is another one, nearer B: prefix, rows and full id
  const noTopic = await run({ noFullTopic: true }), noSetting = await run({ regionRoles: undefined }), noDriver = await run({}, (x) => { delete x.d.regionRoles; });
  check('C2 [A] SHUT, EACH ALONE: A holds the higher epoch and B remains (the old driver\'s own word, B, is not asked); no epoch on either claim; no epoch on one; both claims at epoch 0 and one at epoch 0 (the distance fallback names a root, and it is not the versioned merge this trial is of); no region-roles setting; no driver for it. Each report says why. A run whose topic driver gives no full topic id is refused as an error when the topic is read (revision 9)',
    [aHigher, noEpoch, oneMissing, unversioned, oneZero, noSetting, noDriver, unversionedRight].every(shut) && noTopic.out.clearance.ok === false && noTopic.r.outcome === 'error' && /full 66-hex topic id/.test(String(noTopic.r.error)) && unversionedRight.r.prediction.winner === B_ID.slice(0, 10) && unversionedRight.r.prediction.rule === 'distance' && aHigher.r.prediction.winner === A_ID.slice(0, 10) && noEpoch.r.prediction.why.includes('epoch') && oneMissing.r.prediction.why.includes('epoch') && unversioned.r.prediction.proven === true && unversioned.r.prediction.versioned === false && oneZero.r.prediction.versioned === false && noSetting.r.prediction.why.includes('region-roles') && noDriver.r.prediction.why.includes('region-roles'),
    J([aHigher, noEpoch, oneMissing, unversioned, oneZero, noSetting, noDriver, unversionedRight].map((y) => [y.out.clearance.ok, y.r.expectedRootOk, y.r.prediction.proven, y.r.prediction.versioned, y.r.prediction.why])));
  // frozen before the release: what the relays say afterwards does not move the prediction, and a moved claim is flagged apart
  const moved = await run({}, (x) => { const rel = x.d.linkRelease; x.d.linkRelease = async (...a) => { const r = await rel(...a); x.w.epochs = E(9, 5); x.w.regionRoles = true; return r; }; });
  check('C3 [A] THE PREDICTION IS MADE ONCE, BEFORE THE RELEASE: after the release A reads epoch 9 and B epoch 5, and the region-roles setting reads on. The prediction is still B by epoch from (1, 2), the setting was asked once, B remains and the item holds; the report flags, apart, that the survivor\'s claim is not the one that was frozen',
    moved.r.expectedRootOk === true && moved.r.prediction.winner === B_ID.slice(0, 10) && J(moved.r.prediction.epochs.map((c) => c.epoch)) === J([1, 2]) && moved.r.claimChanged === true && moved.x.w.log.filter((c) => c === 'regionRoles').length === 1, J([moved.r.expectedRootOk, moved.r.prediction, moved.r.claimChanged]));
}
console.log(`\ntest-controller-r8: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
