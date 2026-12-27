// two-roots-measure / test-controller-r9.mjs
// Aster's return on revision 8 (05f4bcea). Every check was RED against d0c89ba before anything changed.
import { mkdtempSync, rmSync, writeFileSync, readFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { world, PRE, ROSTER, A_ID, B_ID, TOPIC } from './test-world.mjs';
import { runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';
import { createFaultSwitch } from './fault-switch.mjs';
import { layout, readEvidence } from './run-files.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const FULL_TOPIC = TOPIC + '0'.repeat(54), big = (h) => BigInt('0x' + h);
const real = async (o = {}, mut = null, wrap = null) => { const x = world(o); if (wrap) wrap(x); if (mut) { const ev = x.d.evidence; x.d.evidence = async (r) => { const e = await ev(r); await mut(e, x.w); return e; }; } const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs[0], x }; };
console.log('test-controller-r9: the cases returned on revision 8');

{ // A: the REAL frame switch -> six files -> readEvidence -> run 0 (finding 1)
  // `traces` are ordinary frames with no round id, sent by the A root beside the round's two hand-over frames
  const through = async (traces) => real({}, async (e) => {
    const dir = mkdtempSync(join(tmpdir(), 'r9-')), L = layout(dir, ROSTER.map((r) => r.name)), fullRound = e.fullRounds[0], t0 = e.faultRows[0].at; let clock = t0;
    writeFileSync(L.faultControl, J({ enabled: true, runId: PRE.runId, peers: ROSTER.map((r) => r.id), topics: [TOPIC], syncTrace: true, dropPct: 0, delayMs: 0 }));
    const nodes = {}, switches = [];
    for (const m of ROSTER) { class M { constructor() { this.nodeId = big(m.id); } async _route() { return { consumed: true }; } } const sw = createFaultSwitch({ controlPath: L.faultControl, logPath: L.faultLog(m.name), now: () => clock, runId: PRE.runId, slot: m.name }); sw.install(M); sw.refresh(); nodes[m.id] = new M(); switches.push(sw); }
    const send = async (from, to, type, payload, dt) => { clock = t0 + dt; await nodes[from]._route(big(to), type, { topicId: FULL_TOPIC, ...payload }); };
    await send(A_ID, B_ID, 'pubsub:replayup', { corr: fullRound, msgs: [] }, 0);
    for (const [i, tr] of traces.entries()) await send(A_ID, B_ID, tr === 'replicate' ? 'pubsub:replicate' : `pubsub:${tr}`, tr === 'pullup' ? { sinceHw: 0 } : { msgs: [] }, 10 + i);
    await send(B_ID, A_ID, 'pubsub:replayack', { corr: fullRound }, 60);
    for (const sw of switches) sw.stop();
    for (const m of ROSTER) if (!existsSync(L.faultLog(m.name))) writeFileSync(L.faultLog(m.name), '');
    const got = readEvidence(L, { read: (p) => readFileSync(p, 'utf8') }, { runId: PRE.runId, topicPrefix: TOPIC });
    rmSync(dir, { recursive: true, force: true });
    const frame = got.problems.filter((p) => p.includes('frame log'));          // this test writes only the six frame logs
    e.faultRows = got.faultRows; e.fullRounds = got.fullRounds; e.complete = frame.length === 0; e.problems = frame; e.traceRead = got.faultRows.filter((r) => r.why === 'sync-trace').length;
  });
  const none = await through([]), pull = await through(['pullup']), replay = await through(['replayup']), repl = await through(['replicate']), all = await through(['pullup', 'replayup', 'replicate']);
  const clear = (y) => y.out.clearance.ok === true && y.r.evidenceComplete === true && y.r.twoWayFrames === true && y.r.twoWayWindow.taken === 2 && y.r.twoWayWindow.lifecycleProblems === 0;
  check('A1 [A] ORDINARY TRAFFIC BESIDE THE ROUND DOES NOT SPOIL THE EVIDENCE: frames sent through the REAL frame switch into six log files and read back by readEvidence. The round\'s two hand-over frames alone clear. So does the same run with one ordinary pull beside them, one ordinary answer, one replication, and all three: every trace row names its run and its relay, the logs read complete, and the two hand-over frames are still the only two counted',
    [none, pull, replay, repl, all].every(clear) && all.r.traceFrames === 3 && none.r.traceFrames === 0 && pull.r.traceFrames === 1, J([none, pull, replay, repl, all].map((y) => [y.out.clearance.ok, y.r.evidenceComplete, y.r.evidenceProblems, y.r.twoWayFrames, y.r.twoWayWindow.taken, y.r.traceFrames ?? 'unsaid'])));
}
{ // B: one topic id, checked once and frozen (finding 2)
  const E = (a, b) => ({ [A_ID]: a, [B_ID]: b }), OTHER = 'b2'.repeat(6) + '0'.repeat(54);
  const honest = await real({ epochs: E(1, 1) });                                    // equal epochs: distance decides, and A is nearer the real topic
  const forged = await real({ epochs: E(1, 1), fullTopic: OTHER });                  // a full id of ANOTHER topic, nearer B, with the real prefix kept
  const swapped = await real({ epochs: E(1, 1) }, null, (x) => { const t = x.d.topic; let obj = null; x.d.topic = async (...a) => { obj = await t(...a); return obj; }; const cut = x.d.linkCut; x.d.linkCut = async (...a) => { if (obj) obj.full = OTHER; return cut(...a); }; });
  const short = await real({ fullTopic: FULL_TOPIC.slice(0, 40) }), none = await real({ noFullTopic: true });
  const refused = (y) => y.out.clearance.ok === false && y.r.outcome === 'error' && /topic/.test(String(y.r.error)) && !y.x.w.log.some((c) => ['setControl', 'preload', 'linkCut'].includes(c));
  check('B1 [A] THE PREDICTION IS FOR THIS TOPIC: with equal epochs the nearer root must win, and A is nearer the run\'s topic while B remains: shut. A full topic id that does not begin with the run\'s own 12-hex prefix (another topic, nearer B) is REFUSED when the topic is read, before any control is written; so is a full id of 40 hex. A full id changed in place after it was read changes nothing: the run still predicts A and stays shut. A run with no full id at all is refused',
    honest.out.clearance.ok === false && honest.r.expectedRootOk === false && honest.r.prediction.rule === 'distance' && honest.r.prediction.winner === A_ID.slice(0, 10) && refused(forged) && refused(short) && refused(none) && swapped.out.clearance.ok === false && swapped.r.prediction.winner === A_ID.slice(0, 10) && swapped.r.expectedRootOk === false,
    J([[honest.out.clearance.ok, honest.r.prediction?.winner], [forged.out.clearance.ok, forged.r.outcome, forged.r.error ?? null, forged.r.prediction?.winner ?? null], [short.r.outcome, short.r.error ?? null], [none.r.outcome, none.r.error ?? null], [swapped.out.clearance.ok, swapped.r.prediction?.winner]]));
}
{ // C: a claim that moves is seen whenever it moves (finding 3)
  const E = (a, b) => ({ [A_ID]: a, [B_ID]: b });
  // after the n-th single-root reading, B's epoch reads `to`
  const moving = (n, to) => (x) => { const roots = x.d.roots; let singles = 0; x.d.roots = async (...a) => { const r = await roots(...a); if (r.length === 1) { singles++; if (singles > n) return r.map((y) => ({ ...y, epoch: to })); } return r; }; };
  const still = await real(), afterFirst = await real({}, null, moving(1, 5)), late = await real({}, null, moving(8, 5)), unknown = await real({}, null, moving(1, undefined));
  check('C1 [A] A CLAIM THAT MOVES IS FLAGGED WHENEVER IT MOVES: with nothing moving the flag is false. The survivor reads epoch 2 at its first single-root reading and 5 on every later one: flagged. The same with the change arriving only eight readings later, inside the watch: flagged. A survivor whose later readings carry NO epoch is reported as unknown, apart, and is not called changed. The prediction made before the release is untouched in all of them',
    still.r.claimChanged === false && still.r.claimUnknown === false && afterFirst.r.claimChanged === true && late.r.claimChanged === true && unknown.r.claimUnknown === true && unknown.r.claimChanged === false && [afterFirst, late, unknown].every((y) => y.r.prediction.winner === B_ID.slice(0, 10) && J(y.r.prediction.epochs.map((c) => c.epoch)) === J([1, 2])),
    J([still, afterFirst, late, unknown].map((y) => [y.r.claimChanged, y.r.claimUnknown ?? 'unsaid', y.r.prediction?.winner])));
}
console.log(`\ntest-controller-r9: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
