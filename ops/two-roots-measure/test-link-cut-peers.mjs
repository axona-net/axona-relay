#!/usr/bin/env node
// STEP 1b of the local rehearsal: the link cut under two FULL kernel peers on
// the REAL WebRTC transport. One process, loopback, no bridge, no ICE server
// (the built-in STUN list is emptied for this test). The two peers are BOUND
// BY HAND: the mesh-auth handshake that binds peers on a real fleet is not run.
// NO testnet. Run:
//   node ops/two-roots-measure/test-link-cut-peers.mjs <kernel worktree> <relay checkout with node_modules>
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { installLinkCut } from './link-cut.mjs';
import { candidateSink, loopbackVerdict } from "./loopback-candidates.mjs";
const CAND = {};
const [K, R] = process.argv.slice(2);
if (!K || !R) { console.error('usage: test-link-cut-peers.mjs <kernel worktree> <relay checkout>'); process.exit(2); }
process.env.CUTOVER = '1';
const ndc = await import(createRequire(join(R, 'package.json')).resolve('node-datachannel/polyfill'));
globalThis.RTCPeerConnection = ndc.RTCPeerConnection; globalThis.RTCSessionDescription = ndc.RTCSessionDescription; globalThis.RTCIceCandidate = ndc.RTCIceCandidate;
const imp = (p) => import('file://' + K + '/' + p);
const { MeshManager } = await imp('src/transport/web/mesh.js'); const { WebRTCTransport } = await imp('src/transport/web/webrtc.js');
const { AxonaPeer } = await imp('src/dht/AxonaPeer.js'); const { AxonaDomain } = await imp('src/dht/AxonaDomain.js'); const { NeuronNode } = await imp('src/dht/NeuronNode.js'); const { Synapse } = await imp('src/dht/Synapse.js');
const { createNodeIdentity, createAuthorIdentity } = await imp('src/identity/index.js'); const { fromHex, clz264 } = await imp('src/utils/hexid.js'); const { deriveTopicIdBig } = await imp('src/pubsub/post.js');
const { ROOT_VERIFY_FIRST_MS } = await imp('src/pubsub/constants.js');
let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const domain = new AxonaDomain(); const P = {};
async function mk(name, i) {
  const lat = 40 + i * 0.01, lng = -70 + i * 0.01; const id = await createNodeIdentity({ lat, lng });
  const mesh = new MeshManager({ sendSignal: (to, payload) => { queueMicrotask(() => { try { P[to]?.mesh.onSignal(name, payload); } catch { /* */ } }); return true; }, log: candidateSink(CAND, name) });
  mesh._iceConfig = () => ({ iceServers: [], bindAddress: '127.0.0.1' }); mesh.setMyId(name);
  const transport = new WebRTCTransport({ log: () => {} }); await transport.start(fromHex(id.id), mesh);
  const node = new NeuronNode({ id: fromHex(id.id), lat, lng }); node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport, mergeCapable: true }); await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }
  const am = peer._requireAxonaManager('rehearse'); const logs = []; const orig = am._log.bind(am); am._log = (l, ev, ctx) => { logs.push(String(ev).replace(/^pubsub:/, '')); return orig(l, ev, ctx); };
  return { name, hex: id.id, big: fromHex(id.id), mesh, transport, node, peer, am, logs, cut: installLinkCut(mesh) };
}
P.a = await mk('a', 0); P.b = await mk('b', 1);
const link = async () => { P.a.mesh.onPeerList(['b']); P.b.mesh.onPeerJoined('a'); for (let i = 0; i < 100 && !(P.a.mesh.isConnected('b') && P.b.mesh.isConnected('a')); i++) await wait(50);
  P.a.transport.bindPeer(P.b.big, 'b'); P.b.transport.bindPeer(P.a.big, 'a');
  P.a.node.synaptome.set(P.b.big, new Synapse({ peerId: P.b.big, latencyMs: 5, stratum: clz264(P.a.big ^ P.b.big) })); P.b.node.synaptome.set(P.a.big, new Synapse({ peerId: P.a.big, latencyMs: 5, stratum: clz264(P.a.big ^ P.b.big) })); await wait(100); };
console.log('test-link-cut-peers: the link cut under two full kernel peers on real WebRTC (one process, loopback, no bridge, no ICE server, bound by hand)');
await link();
const author = await createAuthorIdentity(); const desc = { region: 'useast', owner: null, name: 'two-roots-probe/rtc-' + Date.now().toString(36), write: 'open' }; const T = await deriveTopicIdBig(desc);
const role = (p) => p.am.axonRoles.get(T); const roots = () => Object.values(P).filter((p) => role(p)?.isRoot);
const until = async (fn, ms) => { const t0 = Date.now(); while (Date.now() - t0 < ms) { if (fn()) return Date.now() - t0; await wait(25); } return fn() ? Date.now() - t0 : null; };
const got = []; await P.b.peer.sub(desc, (env) => got.push(env.message), {}); await wait(200);
await P.a.peer.pub(desc, { k: 0 }, { signWith: author }); await wait(500);
const r0 = roots();
check('1 BEFORE THE CUT: two full kernel peers joined over a real peer connection, a signed write from one, delivered to the other\'s subscription: ONE root', P.a.transport.isConnected(P.b.big) && P.b.transport.isConnected(P.a.big) && r0.length === 1 && got.length === 1, JSON.stringify({ roots: r0.map((p) => p.name), got: got.length }));
const first = r0[0], other = first === P.a ? P.b : P.a;
// THE CUT
P.a.cut.cut(['b']); P.b.cut.cut(['a']); await wait(500);
const table = { a: P.a.node.synaptome.has(P.b.big), b: P.b.node.synaptome.has(P.a.big) };
check('2 THE CUT REACHES THE ROUTING TABLE BY THE KERNEL\'S OWN PATH: the cut only closes the channel and holds the door. Neither transport reports the other connected, and EACH kernel has removed the other from its own routing table without being told to', !P.a.transport.isConnected(P.b.big) && !P.b.transport.isConnected(P.a.big) && table.a === false && table.b === false, JSON.stringify(table));
let e1 = null, e2 = null;
try { await P.a.peer.pub(desc, { k: 1, side: 'a' }, { signWith: author }); } catch (e) { e1 = e.code || e.message; } await wait(400);
try { await P.b.peer.pub(desc, { k: 2, side: 'b' }, { signWith: author }); } catch (e) { e2 = e.code || e.message; } await wait(400);
const r1 = roots();
const idsA = new Set(role(P.a)?.cacheIds ?? []), idsB = new Set(role(P.b)?.cacheIds ?? []), union = new Set([...idsA, ...idsB]);
check('3 TWO ROOTS UNDER THE CUT, ON REAL WEBRTC: one signed write at each peer while the link is cut, neither refused: BOTH peers are root. Each holds two messages (the one from before the cut and its own); the union is three', e1 === null && e2 === null && r1.length === 2 && idsA.size === 2 && idsB.size === 2 && union.size === 3, JSON.stringify({ e1, e2, roots: r1.map((p) => p.name), a: idsA.size, b: idsB.size, union: union.size }));
// RELEASE, then an ASSISTED return: this test redials, rebinds and runs the newer root's own periodic check at once.
P.a.cut.release(); P.b.cut.release();
const quiet = await until(() => P.a.transport.isConnected(P.b.big), 2000);
const t0 = Date.now(); await link();
const lr = role(other); if (lr) { lr.formedAt = Date.now() - ROOT_VERIFY_FIRST_MS - 1; lr.lastVerify = 0; }
other.am._verifyRoots(Date.now()); first.am._verifyRoots(Date.now());
const ms = await until(() => roots().length === 1, 15000);
await wait(500);
const r2 = roots(); const end = r2[0] ? new Set(role(r2[0]).cacheIds) : new Set();
const sameSet = end.size === union.size && [...union].every((x) => end.has(x));
check('4 AFTER RELEASE (ASSISTED): nothing reconnects on its own in 2 s (no bridge here; native rediscovery is NOT shown). With the redial, the rebinding and the root check all done by this test, the two roots become ONE over the real peer connection, and the set of message ids it holds is exactly the union read under the cut', quiet === null && ms !== null && r2.length === 1 && sameSet,
  JSON.stringify({ quiet, ms, roots: r2.map((p) => p.name), end: end.size, sameSet, aEv: [...new Set(P.a.logs)].filter((e) => /merge|split|verify/.test(e)), bEv: [...new Set(P.b.logs)].filter((e) => /merge|split|verify/.test(e)) }));
console.log(`     observed: one root ${ms} ms after the assisted redial began (${Date.now() - t0} ms incl. settle); merge rows at a: ${[...new Set(P.a.logs)].filter((e) => /^merge-/.test(e)).join(' ') || 'none'}`);
for (const p of Object.values(P)) { try { p.cut.uninstall(); await p.peer.stop(); p.mesh.dispose(); } catch { /* */ } } try { ndc.RTCPeerConnection?.cleanup?.(); } catch { /* */ }
{
  const v = loopbackVerdict(CAND);
  check("5 THE PEERS WERE ON LOOPBACK, CHECKED: every local candidate either mesh gathered in this run, the redial included, was host / udp / 127.0.0.1, and each mesh gathered at least one. A bind that was ignored fails here", v.ok, JSON.stringify(v.problems));
  console.log(`    local candidates seen: ${v.candidates} over ${v.ends} ends`);
}
console.log(`\ntest-link-cut-peers: ${passed} passed, ${failed} failed`);
setTimeout(() => process.exit(failed ? 1 : 0), 300);
