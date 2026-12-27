#!/usr/bin/env node
// The run controller driving REAL kernel peers: six AxonaPeers on the IN-MEMORY
// transport, one process, no socket, no bridge, no relay. The drivers here are
// the sim's; on testnet they would be the relays'. What this shows is that the
// controller's order produces a measurement end to end. Its times are an
// in-process sim's and say nothing about a fleet.
//   node ops/two-roots-measure/test-controller-sim.mjs <kernel worktree>
import { mkdtempSync, writeFileSync, rmSync, existsSync, utimesSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createFaultSwitch } from './fault-switch.mjs';
import { runSheet } from './controller.mjs';

const K = process.argv[2];
if (!K) { console.error('usage: test-controller-sim.mjs <kernel worktree>'); process.exit(2); }
process.env.CUTOVER = '1';
const imp = (p) => import(pathToFileURL(join(K, p)).href);
const { AxonaPeer } = await imp('src/dht/AxonaPeer.js');
const { AxonaDomain } = await imp('src/dht/AxonaDomain.js');
const { NeuronNode } = await imp('src/dht/NeuronNode.js');
const { Synapse } = await imp('src/dht/Synapse.js');
const { SimNetwork, simTransport } = await imp('src/transport/sim/index.js');
const { createNodeIdentity, createAuthorIdentity } = await imp('src/identity/index.js');
const { fromHex, clz264 } = await imp('src/utils/hexid.js');
const { deriveTopicIdBig } = await imp('src/pubsub/post.js');
const { AxonaManager } = await imp('src/pubsub/AxonaManager.js');

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const dir = mkdtempSync(join(tmpdir(), 'two-roots-ctl-'));
const control = join(dir, 'control.json');
const sw = createFaultSwitch({ controlPath: control, logPath: null });
sw.install(AxonaManager);
let mt = Date.now() / 1000;

const net = new SimNetwork(); const domain = new AxonaDomain(); const author = await createAuthorIdentity();
async function makePeer(i, given = null, { neverRoot = false } = {}) {
  const lat = 40 + i * 0.01, lng = -70 + i * 0.01;
  const id = given ?? await createNodeIdentity({ lat, lng });
  const transport = simTransport({ network: net, identity: id, heartbeatMs: 0 });
  await transport.start(id.id);
  const node = new NeuronNode({ id: fromHex(id.id), lat, lng }); node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport, mergeCapable: true });
  await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }
  const am = peer._requireAxonaManager('sim');
  if (neverRoot) am._neverRoot = true;                                // the kernel's own hard refusal of a root (what a bridge runs with)
  const logs = []; const orig = am._log.bind(am);
  am._log = (lvl, ev, ctx) => { logs.push({ ev: String(ev).replace(/^pubsub:/, ''), ctx, at: Date.now() }); return orig(lvl, ev, ctx); };
  return { hex: id.id, big: fromHex(id.id), node, peer, transport, am, logs, name: `sim-${i}` };
}
const link = async (a, b) => {
  a.node.synaptome.set(b.big, new Synapse({ peerId: b.big, latencyMs: 5, stratum: clz264(a.big ^ b.big) }));
  b.node.synaptome.set(a.big, new Synapse({ peerId: a.big, latencyMs: 5, stratum: clz264(b.big ^ a.big) }));
  await a.transport.openConnection(b.hex); await wait(10);
};
const unlink = async (a, b) => {
  a.node.synaptome.delete(b.big); b.node.synaptome.delete(a.big);
  try { await a.transport.closeConnection(b.hex); } catch { /* */ }
  try { await b.transport.closeConnection(a.hex); } catch { /* */ }
  await wait(10);
};
const raw = []; for (let i = 0; i < 6; i++) raw.push(await makePeer(i));
let S = null, n0 = 0, extra = [];
// The roster the controller matches roots against: six full ids. The SIDES are drawn per topic, so topic() writes them here.
const roster = raw.map((p) => ({ name: p.name, id: p.hex, side: null }));
const PRE = { ok: true, problems: [], runId: 'sim', build: 'sim', roster };

// THE SIM'S DRIVERS. Each is the smallest thing that does the named act on in-process peers.
const d = {
  topic: async (run) => {
    const desc = { region: 'useast', owner: null, name: `two-roots-probe/ctl-${run.id}-${Date.now().toString(36)}`, write: 'open' };
    const T = await deriveTopicIdBig(desc);
    const sorted = [...raw].sort((p, q) => ((p.big ^ T) < (q.big ^ T) ? -1 : 1));
    const B = sorted.slice(0, 3), A = sorted.slice(3);
    for (const p of raw) for (const q of raw) if (p !== q) { p.node.synaptome.delete(q.big); try { await p.transport.closeConnection(q.hex); } catch { /* */ } }
    for (const c of [A, B]) { await link(c[0], c[1]); await link(c[1], c[2]); await link(c[0], c[2]); }
    await link(A[0], B[0]);
    for (const p of raw) p.logs.length = 0;
    for (const r of roster) r.side = A.some((p) => p.hex === r.id) ? 'A' : 'B';
    const tHex = T.toString(16).padStart(66, '0');
    S = { desc, T, A, B, prefix: tHex.slice(0, 12), role: (p) => p.am.axonRoles.get(T) }; n0 = sw.rows().length;
    return { prefix: S.prefix, full: tHex };
  },
  setControl: async (c) => { writeFileSync(control, JSON.stringify({ seed: 1, peers: raw.map((p) => p.hex), types: null, dropPct: 0, delayMs: 0, ...c })); mt += 2; utimesSync(control, mt, mt); sw.refresh(); },
  // acknowledged because this process removed the file and made the switch read that it is gone
  clearControl: async () => { if (existsSync(control)) rmSync(control); sw.refresh(); return { acknowledged: !existsSync(control) }; },
  preload: async () => ({ expectedKeys: [] }),                       // nothing before the cut: both roots are born under it
  linkCut: async () => { await unlink(S.A[0], S.B[0]); return { acknowledged: !S.A[0].node.synaptome.has(S.B[0].big) }; },   // applied: this process cut it and reads it cut
  separated: async () => !S.A[0].node.synaptome.has(S.B[0].big) && !S.B[0].node.synaptome.has(S.A[0].big),
  writeEachSide: async (run) => {
    for (let k = 1; k <= 3; k++) { await S.A[2].peer.pub(S.desc, { key: `${run.id}:A${k}`, pad: 'x'.repeat(16000) }, { signWith: author }); await wait(150); }
    await wait(200); await S.B[2].peer.pub(S.desc, { key: `${run.id}:B1` }, { signWith: author }); await wait(300);
    return { keys: [`${run.id}:A1`, `${run.id}:A2`, `${run.id}:A3`, `${run.id}:B1`], bySide: { A: [`${run.id}:A1`, `${run.id}:A2`, `${run.id}:A3`], B: [`${run.id}:B1`] } };
  },
  roots: async () => raw.filter((p) => S.role(p)?.isRoot).map((p) => ({ id: p.hex, side: S.A.includes(p) ? 'A' : 'B', epoch: S.role(p).epoch })),
  regionRoles: async () => !!raw[0].am._regionRoles,                // the kernel's own setting, read from a peer of the sim
  // the sim restores the one link itself: ASSISTED. The release is acknowledged because this process made it.
  linkRelease: async () => { if (S && !S.A[0].node.synaptome.has(S.B[0].big)) await link(S.A[0], S.B[0]); return { acknowledged: true, assisted: true }; },
  edgeRestored: async () => S.A[0].node.synaptome.has(S.B[0].big) && S.B[0].node.synaptome.has(S.A[0].big),
  expectedRoot: async () => S.B[0].hex,                 // the closest of the six to the topic
  seatEachSide: async () => { await S.A[2].peer.sub(S.desc, () => {}, {}); await S.B[2].peer.sub(S.desc, () => {}, {}); await wait(300); return {}; },
  suspect: async () => ({ known: true, rebinds: 0, unbound: 0, paths: 0 }),   // in-memory transport: there is no handle to re-bind and the links are the ones this file made
  betweenRuns: async () => null,
  // This sim's kernel logs write 8 hex of a round id and nothing here captures the full id, so `fullRounds` is NOT given:
  // the sim cannot attribute a frame to a round by its full id, and says so by leaving that item unproven (Aster f14ff35a).
  evidence: async () => ({ complete: true, problems: [], sources: Object.fromEntries(raw.map((p) => [p.name, 'obs'])), rows: raw.flatMap((p) => p.logs.map((l) => ({ t: l.at, ev: l.ev, ctx: l.ctx, relay: p.name }))).sort((a, b) => a.t - b.t), faultRows: sw.rows().slice(n0).map((r) => ({ ...r, relay: raw.find((p) => r.from && p.hex.startsWith(r.from))?.name })) }),   // ONE switch serves all six peers here: a row is attributed to the peer that sent it
  // THE READER IS A PARTICIPANT (Aster 709b3341). Its id is drawn for a stated RANK among the six by distance to the topic
  // (1 closest, 7 farther than all six). The default reader is rank 7 and refuses a root outright. Every participant, the
  // reader included, is counted for a root from the reader's first link until after it has gone. The id union is read from
  // the winner's own cache, apart from what the reader was sent.
  reconcile: async (run, expected, tok, known = {}) => {
    const wants = [].concat(run.readerRank ?? 7), serves = run.readerServes === true; let want = null;   // a rank, or a list of acceptable ranks
    const rankOf = (big) => 1 + raw.filter((p) => (p.big ^ S.T) < (big ^ S.T)).length;
    let ident = null;
    for (let tries = 0; tries < 400 && !ident; tries++) { const i = 100 + extra.length + tries; const c = await createNodeIdentity({ lat: 40 + i * 0.01, lng: -70 + i * 0.01 }); if (wants.includes(rankOf(fromHex(c.id)))) { ident = c; want = rankOf(fromHex(c.id)); } }
    if (!ident) throw new Error(`no reader id of rank ${wants.join(' or ')} in 400 draws`);
    const fresh = await makePeer(100 + extra.length, ident, { neverRoot: !serves }); extra.push(fresh);
    const isRoot = (p) => S.role(p)?.isRoot === true;
    let min = Infinity, max = 0, readerHeld = false, other = false;
    // every sample is compared with the survivor the controller handed in (revision 10): one root, and that one
    const sample = () => { const rs = [...raw, fresh].filter(isRoot), n = rs.length; min = Math.min(min, n); max = Math.max(max, n); if (isRoot(fresh)) readerHeld = true; if (n !== 1 || (known.survivor && rs[0].hex !== known.survivor)) other = true; };
    await link(fresh, S.A[1]); await link(fresh, S.A[2]); sample();
    const winnerNow = () => { const w = raw.filter(isRoot); return w.length === 1 ? w[0].hex : null; }, winnerAtJoin = winnerNow();
    // The replay is TIMED against a budget (30 s unless the run says), not looked at once: a first replay has been seen 15 s after
    // the subscribe. The roots are counted for the whole wait, and for 2.5 s at least.
    const tSub = Date.now(), budget = run.replayBudgetMs ?? 30_000; let replayMs = null;
    const got = new Map(); await fresh.peer.sub(S.desc, (env) => { const k = env?.message?.key; got.set(k, (got.get(k) || 0) + 1); }, { since: 'all' });
    for (;;) { const el = Date.now() - tSub; sample(); if (replayMs === null && expected.every((k) => got.has(k))) replayMs = el; if ((replayMs !== null && el >= 2500) || el >= budget) break; await wait(50); }
    const winners = raw.filter(isRoot), winnerAtExit = winnerNow();
    const keyOf = (e) => { try { return JSON.parse(e.json)?.message?.key; } catch { return undefined; } };
    const held = winners.length === 1 ? (S.role(winners[0]).cache || []).map(keyOf) : null;
    for (const q of [S.A[1], S.A[2]]) await unlink(fresh, q);        // the reader must not stay as a path between the groups of the next run
    try { await fresh.peer.stop(); } catch { /* */ }
    await wait(500); const after = raw.filter(isRoot).length;
    const missing = expected.filter((k) => !got.has(k)), dup = [...got].filter(([, c]) => c > 1).map(([k]) => k), unexpected = [...got.keys()].filter((k) => !expected.includes(k));
    const clean = missing.length === 0 && dup.length === 0 && unexpected.length === 0;
    const union = held !== null && held.length === expected.length && expected.every((k) => held.includes(k));
    return { expected: expected.length, received: got.size, missing, duplicated: dup, unexpected, clean, freshReplayFull: clean, replayMs,
      exactUnion: union, unionSource: 'winner', winnerHolds: held ? held.length : null,
      // What this sim's reader IS, said as it is: two links of six, its region not established, ids compared by message key.
      readerSameRegion: null, readerFullMesh: false, fullIds: false, roleEvidence: true, winnerAtJoin, winnerAtExit, winnerSteady: known.survivor ? !other : null,
      readerRank: want, readerServes: serves, readerHeldRoot: readerHeld, rootsDuringReplay: min === 1 && max === 1 ? 1 : (min === 0 ? 0 : max), rootsAfterReader: after };
  },
  stopCheck: async () => null,
};

console.log('test-controller-sim: the run controller over six real kernel peers (in-memory transport; no socket, no bridge, no relay)');
const STATED = { rank: 7, serves: false, sameRegion: true, fullMesh: true, replayBudgetMs: 30_000 };   // what run 0 of the sheet states; the sim's reader is NOT all of it
const sheet = { wallBudgetMs: 400_000, runs: [
  { id: '0', kind: 'check', fault: { dropPct: 0, delayMs: 0 }, cutMs: 1500, checkMs: 500, budgetMs: 60_000, settleMs: 2000, cleanMs: 1000, probeMs: 35_000, expectedMessages: 4, preload: 0, writesPerSide: { A: 3, B: 1 }, stopGapMs: 70_000, clockSlackMs: 250, reader: STATED },
  { id: '1', kind: 'delay-200', fault: { dropPct: 0, delayMs: 200 }, cutMs: 1500, checkMs: 500, budgetMs: 60_000, settleMs: 2000, cleanMs: 1000, probeMs: 35_000, expectedMessages: 4, preload: 0, writesPerSide: { A: 3, B: 1 }, stopGapMs: 70_000, clockSlackMs: 250, reader: STATED },
  { id: '2', kind: 'erase-all', fault: { dropPct: 100, delayMs: 0 }, cutMs: 1500, checkMs: 500, budgetMs: 15_000, settleMs: 2000, cleanMs: 1000, probeMs: 35_000, expectedMessages: 4, preload: 0, writesPerSide: { A: 3, B: 1 }, stopGapMs: 70_000, clockSlackMs: 250, reader: STATED },
] };
const out = await runSheet(sheet, d, { pre: PRE, mode: 'sim' });   // preflight is the relays'; the sim has no relay to ask (test-controller.mjs covers it)
const [r0, r1, r2] = out.runs;
const brief = (r) => r && ({ outcome: r.outcome, roots: r.rootsUnderCut, ms: r.edgeToRootMs, assisted: r.assisted, rounds: r.summary && { n: r.rounds.length, completed: r.summary.completed, underFault: r.completedUnderFault, afterFault: r.completedAfterFault }, discarded: r.discardedAtRemoval, fault: r.fault && { delay: r.fault.delay?.frames, erasure: r.fault.erasure?.frames }, replica: r.replicaFrames, sync: r.syncFrames, rec: r.reconcile });
check('1 THE SHEET RUNS TO ITS END: three runs, each on its own topic, each starting with a LINK cut that held, each reading TWO roots under the cut before the link is restored. The link restoration is the sim\'s own act and every run is marked ASSISTED',
  out.ended === 'complete' && out.runs.length === 3 && out.runs.every((r) => r.rootsUnderCut === 2 && r.assisted === true && r.steps.some((s) => s.name === 'cut held')) && new Set(out.runs.map((r) => r.topic)).size === 3, JSON.stringify({ ended: out.ended, runs: out.runs.map(brief) }));
check('2 RUN 0, NO FAULT: one root inside the budget with the kernel\'s own root check on its own clock; the scorer finds this topic\'s round complete; nothing delayed, nothing erased; a peer that did not exist until then reads all four expected keys, each once, and nothing else. The single root is the expected one and STAYS through the settle and the clean interval. Its GATE is shut on exactly four items, each a thing this sim is not or has not: the return was assisted (the sim restores the link itself), the reader has two links of six and no stated region, ids are compared by message key, and no full round id is captured, so frames cannot be attributed to a round. Every other item is met, the roster, the written roster of four, the replay time and the one winner included. A sim run can never open the way to a testnet run',
  r0?.outcome === 'converged' && r0.edgeToRootMs > 0 && r0.stable === true && r0.expectedRootOk === true && r0.usable === true && r0.gate.ok === false && r0.gate.missing.length === 4 && ['unassisted', 'the one the run states', 'full message ids', 'both directions'].every((w) => r0.gate.missing.some((m) => m.includes(w))) && r0.rosterOk === true && r0.writeRosterOk === true && r0.replayInLimit === true && r0.winnerHeld === true && r0.summary.completed >= 1 && (r0.fault.delay?.frames || 0) === 0 && (r0.fault.erasure?.frames || 0) === 0 && r0.reconcile.clean === true && r0.reconcile.received === 4 && r0.reconcile.exactUnion === true && r0.reconcile.winnerHolds === 4 && r0.reconcile.readerRank === 7 && r0.reconcile.readerHeldRoot === false && r0.reconcile.rootsDuringReplay === 1 && r0.reconcile.rootsAfterReader === 1 && r0.twoWayFrames === false && r0.twoWayWindow.fullRounds === 0 && out.clearance.ok === false, JSON.stringify([r0?.gate, r0?.twoWayWindow, brief(r0)]));
check('3 RUN 1, 200 ms ON EVERY HAND-OVER FRAME: still one root, and the round COMPLETES UNDER THE FAULT: the control stays on for 2 s after one root is read, and no frame is discarded when it is removed; the fault summary counts DELAYED frames and no erased ones; the reader is clean. Delay and erasure are separate lines of the report',
  r1?.outcome === 'converged' && r1.completedUnderFault >= 1 && r1.discardedAtRemoval === 0 && (r1.fault.delay?.frames || 0) >= 1 && (r1.fault.erasure?.frames || 0) === 0 && r1.reconcile.clean === true, JSON.stringify(brief(r1)));
check('4 RUN 2, EVERY HAND-OVER FRAME ERASED: the run ends as TIMEOUT at its 15 s budget with no time to one root, and it is still scored: erased frames counted, no delayed ones, and NO round completed under the fault (a round that completes after the control is removed is counted apart and printed below). The control is gone when the sheet ends',
  r2?.outcome === 'timeout' && r2.edgeToRootMs == null && r2.timeoutAt === 'no single root' && (r2.fault.erasure?.frames || 0) >= 1 && (r2.fault.delay?.frames || 0) === 0 && r2.completedUnderFault === 0 && !existsSync(control), JSON.stringify(brief(r2)));
for (const r of out.runs) console.log(`     observed run ${r.id} (${r.kind}): ${r.outcome}; to one root ${r.edgeToRootMs} ms (assisted, in-process); rounds ${r.rounds?.length} (completed under the fault ${r.completedUnderFault}, after it ${r.completedAfterFault}; discarded at removal ${r.discardedAtRemoval}); delayed ${r.fault?.delay?.frames ?? 0}, erased ${r.fault?.erasure?.frames ?? 0}; replica frames ${r.replicaFrames}, ordinary sync frames ${r.syncFrames}; reader ${JSON.stringify(r.reconcile)}`);
// A READER THAT CAN CHANGE OWNERSHIP, AS ITS OWN CASE: rank 2 (closer than five of the six, farther than the root) and able to serve.
const out2 = await runSheet({ wallBudgetMs: 300_000, runs: [{ id: 'rank2', kind: 'check', fault: { dropPct: 0, delayMs: 0 }, cutMs: 1500, checkMs: 500, budgetMs: 60_000, settleMs: 2000, cleanMs: 1000, probeMs: 35_000, expectedMessages: 4, preload: 0, writesPerSide: { A: 3, B: 1 }, stopGapMs: 70_000, clockSlackMs: 250, reader: STATED, readerRank: [2, 3], readerServes: true }] }, d, { pre: PRE, mode: 'sim' });
const q = out2.runs[0], claim = q?.reconcile && (q.reconcile.readerHeldRoot === true || q.reconcile.rootsDuringReplay !== 1 || q.reconcile.rootsAfterReader !== 1);
check('5 A CLOSE READER THAT CAN SERVE IS COUNTED: the reader is drawn at rank 2 or 3 (closer to the topic than at least four of the six, farther than the root) and left able to take a root. Whatever it does is in the report: its rank, whether it held a root, the roots counted across all seven while it read and the roots left after it went. IF any second claim was seen, the gate names it; a full replay does not hide it',
  [2, 3].includes(q?.reconcile?.readerRank) && q.reconcile.readerServes === true && typeof q.reconcile.readerHeldRoot === 'boolean' && Number.isInteger(q.reconcile.rootsDuringReplay) && (!claim || q.gate.missing.some((m) => m.includes('no second root'))), JSON.stringify(brief(q)));
if (!q?.reconcile) console.log('     close-reader sheet: ' + JSON.stringify({ ended: out2.ended, stop: out2.stop, problems: out2.problems, outcome: q?.outcome, error: q?.error, deadline: q?.deadline, roots: q?.rootsUnderCut }));
console.log(`     observed close reader, rank ${q?.reconcile?.readerRank}: held a root ${q?.reconcile?.readerHeldRoot}; roots across all seven while it read ${q?.reconcile?.rootsDuringReplay}; roots after it left ${q?.reconcile?.rootsAfterReader}; replay ${q?.reconcile?.received}/${q?.reconcile?.expected}; winner holds ${q?.reconcile?.winnerHolds}`);
sw.stop(); rmSync(dir, { recursive: true, force: true });
for (const p of [...raw, ...extra]) { try { await p.peer.stop(); } catch { /* */ } }
console.log(`\ntest-controller-sim: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
