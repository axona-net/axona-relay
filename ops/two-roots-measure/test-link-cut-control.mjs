#!/usr/bin/env node
// The control-file link cut under two FULL kernel peers on the REAL WebRTC transport.
// One process, loopback, no bridge, no ICE server, peers bound by hand. NO testnet.
//   node ops/two-roots-measure/test-link-cut-control.mjs <kernel worktree> <relay checkout with node_modules>
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { mkdtempSync, writeFileSync, rmSync, utimesSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { createLinkCutControl } from './link-cut-control.mjs';
import { candidateSink, loopbackVerdict } from "./loopback-candidates.mjs";
const CAND = {};
const [K, R] = process.argv.slice(2);
if (!K || !R) { console.error('usage: test-link-cut-control.mjs <kernel worktree> <relay checkout>'); process.exit(2); }
process.env.CUTOVER = '1';
const ndc = await import(createRequire(join(R, 'package.json')).resolve('node-datachannel/polyfill'));
globalThis.RTCPeerConnection = ndc.RTCPeerConnection; globalThis.RTCSessionDescription = ndc.RTCSessionDescription; globalThis.RTCIceCandidate = ndc.RTCIceCandidate;
const imp = (p) => import('file://' + K + '/' + p);
const { MeshManager } = await imp('src/transport/web/mesh.js'); const { WebRTCTransport } = await imp('src/transport/web/webrtc.js');
const { AxonaPeer } = await imp('src/dht/AxonaPeer.js'); const { AxonaDomain } = await imp('src/dht/AxonaDomain.js'); const { NeuronNode } = await imp('src/dht/NeuronNode.js'); const { Synapse } = await imp('src/dht/Synapse.js');
const { createNodeIdentity } = await imp('src/identity/index.js'); const { fromHex, clz264 } = await imp('src/utils/hexid.js');
let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const dir = mkdtempSync(join(tmpdir(), 'two-roots-link-')); const control = join(dir, 'link.json'); let mt = Date.now() / 1000;
const ctl = createLinkCutControl({ controlPath: control, logPath: null });
const attached = ctl.attach(WebRTCTransport);                        // BEFORE any transport starts, as a preload would
const setControl = (c) => { writeFileSync(control, JSON.stringify(c)); mt += 2; utimesSync(control, mt, mt); ctl.refresh('test'); };
const clearControl = () => { if (existsSync(control)) rmSync(control); ctl.refresh('test'); };
const domain = new AxonaDomain(); const BY = {};                    // signalling by CURRENT handle
async function mk(handle, i) {
  const lat = 40 + i * 0.01, lng = -70 + i * 0.01; const id = await createNodeIdentity({ lat, lng }); const me = { handle };
  const mesh = new MeshManager({ sendSignal: (to, payload) => { queueMicrotask(() => { try { BY[to]?.mesh.onSignal(me.handle, payload); } catch { /* */ } }); return true; }, log: candidateSink(CAND, handle) });
  mesh._iceConfig = () => ({ iceServers: [], bindAddress: '127.0.0.1' }); mesh.setMyId(handle);
  const transport = new WebRTCTransport({ log: () => {} }); await transport.start(fromHex(id.id), mesh);
  const node = new NeuronNode({ id: fromHex(id.id), lat, lng }); node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport, mergeCapable: true }); await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }
  Object.assign(me, { hex: id.id, big: fromHex(id.id), mesh, transport, node, peer }); BY[handle] = me; return me;
}
const a = await mk('c1', 0), b = await mk('c2', 1);
const rehandle = (p, h) => { delete BY[p.handle]; p.handle = h; p.mesh.setMyId(h); BY[h] = p; };   // what a bridge reconnect does to a peer's name
const dial = async () => { a.mesh.onPeerList([b.handle]); b.mesh.onPeerJoined(a.handle); for (let i = 0; i < 100 && !(a.mesh.isConnected(b.handle) && b.mesh.isConnected(a.handle)); i++) await wait(50); return a.mesh.isConnected(b.handle) && b.mesh.isConnected(a.handle); };
const bind = () => { a.transport.bindPeer(b.big, b.handle); b.transport.bindPeer(a.big, a.handle); };
const table = () => { a.node.synaptome.set(b.big, new Synapse({ peerId: b.big, latencyMs: 5, stratum: clz264(a.big ^ b.big) })); b.node.synaptome.set(a.big, new Synapse({ peerId: a.big, latencyMs: 5, stratum: clz264(a.big ^ b.big) })); };
console.log('test-link-cut-control: the link cut from a control file, by node id (two kernel peers, real WebRTC, one process, no bridge)');

check('1 ATTACHED BEFORE THE TRANSPORTS START, AND INERT: wrapping the transport class catches both meshes as their transports start. With no control file nothing is cut: the two peers dial, connect and bind',
  attached === true && ctl.meshes() === 2 && (await dial()) && (bind(), table(), true) && a.transport.isConnected(b.big) && ctl.rows().every((r) => r.action !== 'cut'), JSON.stringify({ attached, meshes: ctl.meshes(), rows: ctl.rows().map((r) => r.action) }));

setControl({ enabled: true, cutNodes: [a.hex, b.hex] }); await wait(600);
const cuts1 = ctl.rows().filter((r) => r.action === 'cut');
check('2 THE CONTROL NAMES NODE IDS; THE CUT LANDS ON THE HANDLES: each mesh resolves the other\'s node id to the handle it holds, closes that channel and cuts both names. Neither transport reports the other connected, and each KERNEL has dropped the other from its own routing table. A node is never cut from itself',
  cuts1.length === 2 && cuts1.every((r) => r.names.length === 2 && r.self !== r.node) && !a.transport.isConnected(b.big) && !b.transport.isConnected(a.big) && !a.node.synaptome.has(b.big) && !b.node.synaptome.has(a.big), JSON.stringify({ cuts1, tA: a.node.synaptome.has(b.big), tB: b.node.synaptome.has(a.big) }));

// both peers reconnect to "the bridge" and come back under NEW handles the cut has never seen
rehandle(a, 'c7'); rehandle(b, 'c9');
const opened = await dial(); const n0 = ctl.rows().length;
bind(); await wait(300);
const atBind = ctl.rows().slice(n0).filter((r) => r.action === 'cut');
check('3 A NEW HANDLE DOES NOT END THE CUT: both peers come back under handles the cut has never seen. The dial is NOT refused and a channel opens: that is the window, and it is stated. At the BIND of each new handle to its node id the cut is applied again at once: the channel is closed, the new handle is cut, and the rows say via bind',
  opened === true && atBind.length === 2 && atBind.every((r) => r.via === 'bind' && r.names.length === 1) && !a.mesh.isConnected('c9') && !b.mesh.isConnected('c7') && !a.transport.isConnected(b.big), JSON.stringify({ opened, atBind, conn: [a.mesh.isConnected('c9'), b.mesh.isConnected('c7')] }));

const n1 = ctl.rows().length;
await a.mesh.onSignal(b.hex, { kind: 'sdp-offer', sdp: 'x', attempt: 1 }); a.mesh.onPeerList(['c9']); await wait(100);
const door = ctl.rows().slice(n1).filter((r) => r.action === 'door');
check('4 BOTH NAMES ARE HELD: a signal arriving under the cut peer\'s NODE ID (the relayed path) is dropped unread, and a dial to its new handle is refused',
  door.some((r) => r.what === 'signal-in-dropped' && r.peer === b.hex.slice(0, 10)) && door.some((r) => r.what === 'dial-refused' && r.peer === 'c9'), JSON.stringify(door));

const n2 = ctl.rows().length; clearControl(); await wait(2000);
const quiet = !a.transport.isConnected(b.big) && !a.mesh.isConnected('c9') && !b.mesh.isConnected('c7');
const rel = ctl.rows().slice(n2).filter((r) => r.action === 'release');
const redial = await dial();
check('5 RELEASE DIALS NOTHING, AND THE DOOR IS OPEN AGAIN: with the control file gone every name is released at both meshes and for 2 s nothing connects (there is no bridge here; what a fleet does next is NOT shown). A dial made by this test afterwards is accepted',
  rel.length === 2 && rel.every((r) => r.names.length === 3) && quiet && redial === true, JSON.stringify({ rel, quiet, redial }));

ctl.stop(); rmSync(dir, { recursive: true, force: true });
for (const p of [a, b]) { try { await p.peer.stop(); p.mesh.dispose(); } catch { /* */ } } try { ndc.RTCPeerConnection?.cleanup?.(); } catch { /* */ }
{
  const v = loopbackVerdict(CAND);
  check("6 THE PEERS WERE ON LOOPBACK, CHECKED: every local candidate any mesh in this run gathered, the ones that came back under new handles included, was host / udp / 127.0.0.1, and every mesh gathered at least one. A bind that was ignored fails here", v.ok, JSON.stringify(v.problems));
  console.log(`    local candidates seen: ${v.candidates} over ${v.ends} ends`);
}
console.log(`\ntest-link-cut-control: ${passed} passed, ${failed} failed`);
setTimeout(() => process.exit(failed ? 1 : 0), 300);
