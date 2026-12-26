#!/usr/bin/env node
// HOW TWO ROOTS ARE MADE, and what the frame switch can and cannot do about it.
// Six real peers of the kernel under test on its in-process sim network, in two
// groups of three joined by one link, as the kernel's own partition fence
// builds them. NO testnet, no network. Run:
//   node ops/two-roots-measure/test-two-roots-sim.mjs /abs/path/to/kernel-worktree
import { mkdtempSync, writeFileSync, rmSync, existsSync, utimesSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createFaultSwitch } from './fault-switch.mjs';

const K = process.argv[2];
if (!K) { console.error('usage: test-two-roots-sim.mjs <kernel worktree>'); process.exit(2); }
process.env.CUTOVER = '1';                                           // as the testnet relays run
const imp = (p) => import(pathToFileURL(join(K, p)).href);
const { AxonaPeer } = await imp('src/dht/AxonaPeer.js');
const { AxonaDomain } = await imp('src/dht/AxonaDomain.js');
const { NeuronNode } = await imp('src/dht/NeuronNode.js');
const { Synapse } = await imp('src/dht/Synapse.js');
const { SimNetwork, simTransport } = await imp('src/transport/sim/index.js');
const { createNodeIdentity, createAuthorIdentity } = await imp('src/identity/index.js');
const { fromHex, clz264 } = await imp('src/utils/hexid.js');
const { deriveTopicIdBig } = await imp('src/pubsub/post.js');
const { ROOT_VERIFY_FIRST_MS } = await imp('src/pubsub/constants.js');
const { AxonaManager } = await imp('src/pubsub/AxonaManager.js');

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (fn, ms = 8000, step = 25) => { const t0 = Date.now(); while (Date.now() - t0 < ms) { if (fn()) return true; await wait(step); } return fn(); };
const dir = mkdtempSync(join(tmpdir(), 'two-roots-sim-'));
const control = join(dir, 'control.json');
const sw = createFaultSwitch({ controlPath: control, logPath: null });
sw.install(AxonaManager);
let mt = Date.now() / 1000;
const setControl = (c) => { writeFileSync(control, JSON.stringify(c)); mt += 2; utimesSync(control, mt, mt); sw.refresh(); };
const clearControl = () => { if (existsSync(control)) rmSync(control); sw.refresh(); };

const net = new SimNetwork(); const domain = new AxonaDomain(); const author = await createAuthorIdentity();
async function makePeer(i) {
  const lat = 40 + i * 0.01, lng = -70 + i * 0.01;
  const id = await createNodeIdentity({ lat, lng });
  const transport = simTransport({ network: net, identity: id, heartbeatMs: 0 });
  await transport.start(id.id);
  const node = new NeuronNode({ id: fromHex(id.id), lat, lng }); node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport, mergeCapable: true });
  await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }
  const am = peer._requireAxonaManager('sim');
  const logs = []; const orig = am._log.bind(am);
  am._log = (lvl, ev, ctx) => { logs.push({ ev: String(ev).replace(/^pubsub:/, ''), ctx, at: Date.now() }); return orig(lvl, ev, ctx); };
  return { hex: id.id, big: fromHex(id.id), node, peer, transport, am, logs };
}
const link = async (a, b) => {
  a.node.synaptome.set(b.big, new Synapse({ peerId: b.big, latencyMs: 5, stratum: clz264(a.big ^ b.big) }));
  b.node.synaptome.set(a.big, new Synapse({ peerId: a.big, latencyMs: 5, stratum: clz264(b.big ^ a.big) }));
  await a.transport.openConnection(b.hex); await wait(10);
};
// THE LINK CUT, as the kernel's partition fence makes it: each end forgets the other and the connection is closed.
const unlink = async (a, b) => {
  a.node.synaptome.delete(b.big); b.node.synaptome.delete(a.big);
  try { await a.transport.closeConnection(b.hex); } catch { /* */ }
  try { await b.transport.closeConnection(a.hex); } catch { /* */ }
  await wait(10);
};
const rows = (p, ev) => p.logs.filter((l) => l.ev === ev);

console.log('test-two-roots-sim: how two roots are made, and what the frame switch does to their merge (sim network, no testnet)');
const raw = []; for (let i = 0; i < 6; i++) raw.push(await makePeer(i));
async function scene(name) {
  const desc = { region: 'useast', owner: null, name: `two-roots-probe/${name}-${Date.now().toString(36)}`, write: 'open' };
  const T = await deriveTopicIdBig(desc);
  const sorted = [...raw].sort((p, q) => ((p.big ^ T) < (q.big ^ T) ? -1 : 1));
  const B = sorted.slice(0, 3), A = sorted.slice(3);               // B[0] is the closest to the topic
  for (const p of raw) for (const q of raw) if (p !== q) { p.node.synaptome.delete(q.big); try { await p.transport.closeConnection(q.hex); } catch { /* */ } }
  for (const c of [A, B]) { await link(c[0], c[1]); await link(c[1], c[2]); await link(c[0], c[2]); }
  await link(A[0], B[0]);
  const role = (p) => p.am.axonRoles.get(T);
  const roots = () => raw.filter((p) => role(p)?.isRoot);
  for (const p of raw) p.logs.length = 0;
  return { desc, T, A, B, role, roots, tHex: T.toString(16).padStart(66, '0') };
}
const pub = (p, S, body) => p.peer.pub(S.desc, body, { signWith: author });

{ // 1. the frame switch alone makes no second root
  clearControl();
  const S = await scene('switch-only');
  await pub(S.B[2], S, { side: 'B', k: 1 }); await wait(300);
  const first = S.roots();
  setControl({ enabled: true, seed: 1, peers: raw.map((p) => p.hex), types: null, dropPct: 100, delayMs: 0 });   // EVERY hand-over frame to EVERY peer is dropped
  const n0 = sw.rows().length;
  await pub(S.A[2], S, { side: 'A', k: 2 }); await wait(500);
  const after = S.roots();
  check('1 THE FRAME SWITCH MAKES NO SECOND ROOT. With every link up and every hand-over frame to every peer dropped, a write from the far group travels to the one root there is: still ONE root, holding both messages. The switch saw no frame at all, because a write is not a hand-over frame. Cutting hand-over frames cannot stand in for "cut the path 60 s"',
    first.length === 1 && after.length === 1 && after[0] === first[0] && S.role(after[0]).cache.length === 2 && sw.rows().length === n0,
    JSON.stringify({ first: first.length, after: after.length, cache: after[0] && S.role(after[0]).cache.length, switchRows: sw.rows().length - n0 }));
}
{ // 2 and 3. a LINK cut makes two roots; the switch then shapes their merge
  clearControl();
  const S = await scene('link-cut');
  await unlink(S.A[0], S.B[0]);
  // THREE large writes on the side that will hand over, so its export is SEVERAL frames and there are real gaps between them
  for (let k = 1; k <= 3; k++) { await pub(S.A[2], S, { side: 'A', k, pad: 'x'.repeat(16000) }); await wait(150); }
  await wait(200);
  await pub(S.B[2], S, { side: 'B', k: 9 }); await wait(300);
  const two = S.roots(); const aRoot = S.A.find((p) => S.role(p)?.isRoot), bRoot = S.B.find((p) => S.role(p)?.isRoot);
  check('2 A LINK CUT MAKES TWO ROOTS. With the one link between the groups closed and each end forgetting the other, a write in each group ends at a root in that group: TWO roots stand at once, one per group, each holding its own messages (three and one). This is the kernel\'s own partition fence. It is a change to CONNECTIONS, which the frame switch does not make',
    two.length === 2 && !!aRoot && !!bRoot && S.role(aRoot).cache.length === 3 && S.role(bRoot).cache.length === 1, JSON.stringify({ roots: two.length, a: aRoot && S.role(aRoot).cache.length, b: bRoot && S.role(bRoot).cache.length }));
  if (aRoot && bRoot) {
    // the path returns, DEGRADED: 200 ms on every hand-over frame between the two roots, this topic only
    setControl({ enabled: true, seed: 1, peers: [aRoot.hex, bRoot.hex], types: null, dropPct: 0, delayMs: 200, topics: [S.tHex.slice(0, 12)] });
    const idsA = new Set(S.role(aRoot).cacheIds), idsB = new Set(S.role(bRoot).cacheIds), unionIds = new Set([...idsA, ...idsB]);   // the message ids each root holds BEFORE the path returns
    const n0 = sw.rows().length, t0 = Date.now();
    await link(S.A[0], S.B[0]);
    const lr = S.role(aRoot); lr.formedAt = Date.now() - ROOT_VERIFY_FIRST_MS - 1; lr.lastVerify = 0;
    aRoot.am._verifyRoots(Date.now());                               // the farther root's own periodic check, run now (the sim does not wait for it)
    const done = await until(() => S.roots().length === 1 && rows(bRoot, 'merge-complete').length >= 1, 15000);
    const ms = Date.now() - t0; await wait(500);
    const fr = sw.rows().slice(n0), decided = fr.filter((r) => r.action === 'delay'), released = fr.filter((r) => r.action === 'release');
    const toA = decided.filter((r) => r.to === aRoot.hex.slice(0, 10)).length, toB = decided.filter((r) => r.to === bRoot.hex.slice(0, 10)).length;
    const waits = released.map((r) => r.delayMs);
    const theRound = rows(bRoot, 'merge-complete')[0]?.ctx?.corr ?? null;
    const applied = rows(bRoot, 'merge-frame-applied').filter((l) => l.ctx.corr === theRound && l.ctx.topic === S.tHex.slice(0, 12)).map((l) => l.ctx.sincePrevMs);   // this topic, this round
    const one = S.roots();
    const endIds = one[0] ? new Set(S.role(one[0]).cacheIds) : new Set();
    const sameSet = endIds.size === unionIds.size && [...unionIds].every((x) => endIds.has(x));
    const gaps = applied.slice(1);
    check('3 RUN 0\'S FOUR THINGS, SHOWN ON THE SIM. (a) two roots stood (check 2). (b) the round\'s frames are seen by the switch in BOTH directions, each row naming its target root and this topic. (c) the delay observed against the delay set: every released frame waited at least 200 ms, and the winner applied TWO OR MORE frames of this round with at least 200 ms between each pair (a one-frame round would test no gap, and fails this check). (d) nothing was dropped: zero drop rows. The hand-over completes: ONE root, the closest, and the SET OF MESSAGE IDS it holds is exactly the union of the two sets read at the two roots before the path returned (three and one)',
      done && one.length === 1 && one[0] === S.B[0] && toA >= 1 && toB >= 1 && decided.every((r) => r.topic === S.tHex.slice(0, 12)) && released.length === decided.length && waits.every((w) => w >= 199) && fr.every((r) => r.action !== 'drop') && applied.length >= 2 && gaps.length >= 1 && gaps.every((g) => g >= 199) && idsA.size === 3 && idsB.size === 1 && unionIds.size === 4 && sameSet && ms >= 600,
      JSON.stringify({ done, roots: one.length, closest: one[0] === S.B[0], toA, toB, minWait: Math.min(...waits), types: [...new Set(decided.map((r) => r.type.replace('pubsub:', '')))], applied, gaps, ids: [idsA.size, idsB.size, endIds.size], sameSet, ms }));
    console.log(`     observed: applied-frame intervals ${JSON.stringify(applied)} ms; ids ${idsA.size} + ${idsB.size} -> ${endIds.size}`);
  }
}
{ // 4. erasure after the path returns: two roots stay, and it is counted
  clearControl();
  const S = await scene('erasure');
  await unlink(S.A[0], S.B[0]);
  await pub(S.A[2], S, { side: 'A', k: 1 }); await wait(300);
  await pub(S.B[2], S, { side: 'B', k: 2 }); await wait(300);
  const aRoot = S.A.find((p) => S.role(p)?.isRoot), bRoot = S.B.find((p) => S.role(p)?.isRoot);
  if (!aRoot || !bRoot) check('4 (two roots did not form)', false);
  else {
    setControl({ enabled: true, seed: 1, peers: raw.map((p) => p.hex), types: null, dropPct: 100, delayMs: 0, topics: [S.tHex.slice(0, 12)], syncTrace: true });   // this topic's hand-over frames erased at every peer; its ordinary sync only RECORDED, at every peer
    const aBefore = new Set(S.role(aRoot).cacheIds), bBefore = new Set(S.role(bRoot).cacheIds);   // the ids each root holds BEFORE the path returns
    const n0 = sw.rows().length; const healAt = Date.now();
    await link(S.A[0], S.B[0]);
    const lr = S.role(aRoot); lr.formedAt = Date.now() - ROOT_VERIFY_FIRST_MS - 1; lr.lastVerify = 0;
    aRoot.am._verifyRoots(Date.now()); await wait(800);
    const dropped = sw.rows().slice(n0).filter((r) => r.action === 'drop');
    const trace = sw.rows().slice(n0).filter((r) => r.why === 'sync-trace');
    const name = (h) => (h === aRoot.hex.slice(0, 10) ? 'rootA' : (h === bRoot.hex.slice(0, 10) ? 'rootB' : (S.A.some((p) => p.hex.slice(0, 10) === h) ? 'otherA' : 'otherB')));
    const traced = trace.map((r) => `${name(r.from)}>${name(r.to)}:${r.type.replace('pubsub:', '')}${r.type === 'pubsub:pullup' ? `(since ${r.sinceHw === 0 ? '0' : 'hw'})` : `(${r.msgs} msgs)`}`);   // the ACTUAL frame type, sender and target; a route attempt, not an arrival
    const held = S.roots().length;
    clearControl();
    const union = raw.flatMap((p) => p.logs).filter((l) => l.ev === 'split-union-pull' && l.at >= healAt).length;   // at ANY peer, and only since the path returned
    const aN = S.role(aRoot).cache.length, bN = S.role(bRoot).cache.length;
    const aAfter = new Set(S.role(aRoot).cacheIds), bAfter = new Set(S.role(bRoot).cacheIds);
    const keepsOwn = [...aBefore].every((x) => aAfter.has(x)) && [...bBefore].every((x) => bAfter.has(x));
    const crossedToA = [...bBefore].filter((x) => aAfter.has(x)).length, crossedToB = [...aBefore].filter((x) => bAfter.has(x)).length;
    check('4 ERASURE IS COUNTED AND IS NOT DELAY: the path returns with every hand-over frame between the two roots dropped. The offer is dropped (why loss; the unit is a FRAME) and TWO ROOTS STILL STAND. The id set at each root is read before and after: each still holds its own write. A MESSAGE CAN STILL CROSS, and the line below prints whether one did: the verify\'s subscribe can be answered with an ORDINARY sync pull (logged as split-union-pull in one of its two forms, not logged in the other). That pull carries no round id, so the switch does not touch it. A run that drops hand-over frames does not isolate the two caches',
      dropped.length >= 1 && dropped.every((r) => r.why === 'loss') && dropped.some((r) => r.type === 'pubsub:mergeoffer') && held === 2 && aBefore.size === 1 && bBefore.size === 1 && keepsOwn && [...aBefore].every((x) => !bBefore.has(x)),
      JSON.stringify({ dropped: dropped.map((r) => r.type), held, aBefore: aBefore.size, bBefore: bBefore.size, aAfter: aAfter.size, bAfter: bAfter.size, keepsOwn, crossedToA, crossedToB, union }));
    console.log(`     observed: ordinary sync and replication attempts on this topic (sender>target:type): ${traced.join(', ') || 'none'}`);
    console.log(`     observed: AUTHORITY not converged (${held} roots). By the id sets READ AT EACH ROOT before and after: ${crossedToA} of the other root's ids now at A, ${crossedToB} at B; each root still holds its own. split-union-pull rows since the path returned, any peer: ${union}`);
  }
}
{ // 5. ONE assisted reconnection, then the kernel's OWN root check on its OWN clock
  clearControl();
  const S = await scene('unforced');
  await unlink(S.A[0], S.B[0]);
  for (let k = 1; k <= 3; k++) { await pub(S.A[2], S, { side: 'A', k, pad: 'x'.repeat(16000) }); await wait(150); }
  await wait(200);
  await pub(S.B[2], S, { side: 'B', k: 9 }); await wait(300);
  const aRoot = S.A.find((p) => S.role(p)?.isRoot), bRoot = S.B.find((p) => S.role(p)?.isRoot);
  if (!aRoot || !bRoot) check('5 (two roots did not form)', false);
  else {
    const idsA = new Set(S.role(aRoot).cacheIds), idsB = new Set(S.role(bRoot).cacheIds), unionIds = new Set([...idsA, ...idsB]);
    const formed = { a: S.role(aRoot).formedAt, b: S.role(bRoot).formedAt, lvA: S.role(aRoot).lastVerify, lvB: S.role(bRoot).lastVerify };
    const tLink = Date.now();
    await link(S.A[0], S.B[0]);                                     // THE ASSISTED STEP: this test restores the one link. Nothing else is assisted.
    const linkMs = Date.now() - tLink;
    const tWait = Date.now();
    const oneRootMs = await until(() => S.roots().length === 1, 120_000, 250).then((ok) => (ok ? Date.now() - tWait : null));
    await wait(1500);
    const one = S.roots(); const endIds = one[0] ? new Set(S.role(one[0]).cacheIds) : new Set();
    const sameSet = endIds.size === unionIds.size && [...unionIds].every((x) => endIds.has(x));
    // a FRESH reader: a seventh peer that did not exist until now, joined to the far group, reading from the start
    const fresh = await makePeer(7 + Math.floor(Math.random() * 1000));
    // The reader's id is random, so its RANK among the six by distance to the topic is recorded (1 closest, 7 farthest), and all
    // seven are counted for a root while it reads (Aster c21060d0, 709b3341). This case asserts nothing about either: it reports.
    const rank = 1 + raw.filter((p) => (p.big ^ S.T) < (fresh.big ^ S.T)).length; let rMin = Infinity, rMax = 0, readerRoot = false;
    await link(fresh, S.A[1]); await link(fresh, S.A[2]);
    // THE REPLAY IS TIMED, NOT SAMPLED ONCE. A fixed look at 2.5 s read 0 of 4 in about one run in ten (Aster c21060d0; seen here
    // 2 runs in 13), with a rank-7 reader holding no root and one root standing: the ids came 15 s after the subscribe. So the
    // reader waits up to 30 s for the union, the time is reported, and all seven are counted for a root for at least 2.5 s.
    const tSub = Date.now(); let replayMs = null;
    const got = new Map(); await fresh.peer.sub(S.desc, (env) => { got.set(env.msgId, (got.get(env.msgId) || 0) + 1); }, { since: 'all' });
    for (;;) { const el = Date.now() - tSub; const n = [...raw, fresh].filter((p) => S.role(p)?.isRoot).length; rMin = Math.min(rMin, n); rMax = Math.max(rMax, n); if (S.role(fresh)?.isRoot) readerRoot = true; if (replayMs === null && got.size >= unionIds.size) replayMs = el; if ((replayMs !== null && el >= 2500) || el >= 30_000) break; await wait(50); }
    if (replayMs === null || replayMs > 2500) console.log(`     SLOW REPLAY: ${replayMs === null ? 'NOT complete in 30 s' : 'all ' + unionIds.size + ' ids ' + replayMs + ' ms after the subscribe'}; the reader's last pub/sub log events: ${JSON.stringify(fresh.logs.slice(-8).map((l) => l.ev))}`);
    const replay = { n: got.size, once: [...got.values()].every((c) => c === 1), all: [...unionIds].every((x) => got.has(x)) };
    const untouched = formed.a === S.role(aRoot)?.formedAt || S.role(aRoot)?.isRoot !== true;   // this test never wrote formedAt or lastVerify, and never called _verifyRoots in this scene
    check('5 ONE ASSISTED RECONNECTION, THEN THE KERNEL ALONE (in-memory transport, six peers). This test restores the one link and does nothing else: it does not set formedAt, does not set lastVerify, and does not call the root check. The kernel\'s own periodic check then finds the closer root, the hand-over runs, and ONE root remains holding exactly the union of the two id sets read under the cut. A peer that did not exist until then, reading from the start, receives every one of those ids once inside 30 s; how long it took is printed, and it is NOT always prompt. The times below are an in-process sim\'s and say nothing about a fleet finding itself again',
      oneRootMs !== null && one.length === 1 && one[0] === S.B[0] && sameSet && unionIds.size === 4 && replay.all && replay.once && replay.n === 4 && replayMs !== null && untouched,
      JSON.stringify({ linkMs, oneRootMs, roots: one.length, closest: one[0] === S.B[0], ids: [idsA.size, idsB.size, endIds.size], sameSet, replay }));
    console.log(`     observed: assisted link restoration ${linkMs} ms (recorded apart); then ${oneRootMs} ms to one root with nothing forced; id union ${endIds.size} of ${unionIds.size}; fresh replay ${replay.n} ids, each once: ${replay.once}, complete ${replayMs} ms after the subscribe; READER rank ${rank} of 7, held a root: ${readerRoot}; roots across all seven while it read: ${rMin} to ${rMax}`);
    try { await fresh.peer.stop(); } catch { /* */ }
  }
}
sw.stop(); rmSync(dir, { recursive: true, force: true });
for (const p of raw) { try { await p.peer.stop(); } catch { /* */ } }
console.log(`\ntest-two-roots-sim: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
