#!/usr/bin/env node
// STEP 1 of the local rehearsal: the link cut on TWO REAL WebRTC peers.
// Two kernel mesh managers, real RTCPeerConnection (node-datachannel), in ONE
// process, signalled by direct function calls. NO bridge, NO ICE server (the
// built-in STUN list is emptied for this test), host candidates only: nothing
// leaves this Mac. NO testnet. Run:
//   node ops/two-roots-measure/test-link-cut.mjs <kernel worktree> <relay checkout with node_modules>
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { installLinkCut } from './link-cut.mjs';
import { loopbackVerdict } from "./loopback-candidates.mjs";

const [K, R] = process.argv.slice(2);
if (!K || !R) { console.error('usage: test-link-cut.mjs <kernel worktree> <relay checkout>'); process.exit(2); }
const ndc = await import(createRequire(join(R, 'package.json')).resolve('node-datachannel/polyfill'));
globalThis.RTCPeerConnection = ndc.RTCPeerConnection; globalThis.RTCSessionDescription = ndc.RTCSessionDescription; globalThis.RTCIceCandidate = ndc.RTCIceCandidate;
const { MeshManager } = await import(pathToFileURL(join(K, 'src/transport/web/mesh.js')).href);

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (fn, ms) => { const t0 = Date.now(); while (Date.now() - t0 < ms) { if (fn()) return Date.now() - t0; await wait(20); } return fn() ? Date.now() - t0 : null; };

const P = {}; const ice = [];
const mk = (name, other) => {
  const logs = [];
  const m = new MeshManager({ sendSignal: (to, payload) => { queueMicrotask(() => { try { P[to]?.mesh.onSignal(name, payload); } catch { /* */ } }); return true; }, log: (ev, ctx) => logs.push({ at: Date.now(), ev, ctx }) });
  m._iceConfig = () => { ice.push(name); return { iceServers: [], bindAddress: '127.0.0.1' }; };   // NO STUN, NO TURN: nothing outside this machine is asked anything
  m.setMyId(name);
  const got = []; m.onMessage((from, payload) => got.push({ from, payload }));
  const lost = []; m.onPeerLost?.((id, why) => lost.push({ at: Date.now(), id, why }));
  return { name, other, mesh: m, logs, got, lost, cut: installLinkCut(m) };
};
P.a = mk('a', 'b'); P.b = mk('b', 'a');
const both = () => P.a.mesh.isConnected('b') && P.b.mesh.isConnected('a');
const neither = () => !P.a.mesh.isConnected('b') && !P.b.mesh.isConnected('a');
const dial = () => { P.a.mesh.onPeerList(['b']); P.b.mesh.onPeerJoined('a'); };   // what a bridge's peer list would trigger
console.log('test-link-cut: the link cut on two real WebRTC peers (one process, loopback, no bridge, no ICE server)');

{ // 1 baseline
  dial();
  const ms = await until(both, 10_000);
  P.a.mesh.send('b', { type: 'probe', n: 1 }); P.b.mesh.send('a', { type: 'probe', n: 2 });
  await wait(200);
  check('1 BASELINE: two kernel mesh managers open a REAL peer connection to each other with no ICE server configured (the built-in STUN list emptied; the ICE configuration handed to every connection was empty) and a frame crosses in each direction', ms !== null && P.b.got.some((g) => g.payload.n === 1) && P.a.got.some((g) => g.payload.n === 2) && ice.length >= 2, JSON.stringify({ ms, ice: ice.length }));
  console.log(`     observed: connected in ${ms} ms`);
}
{ // 2 the cut, both ends
  const t0 = Date.now();
  const closedA = P.a.cut.cut(['b']), closedB = P.b.cut.cut(['a']);
  const ms = await until(neither, 5_000);
  let threw = 0; try { P.a.mesh.send('b', { type: 'probe', n: 3 }); } catch { threw++; }
  await wait(200);
  check('2 THE CUT, BOTH DIRECTIONS: each end closes its own channel to the other; neither reports the other connected; a frame sent after the cut does not arrive', closedA === 1 && ms !== null && !P.b.got.some((g) => g.payload.n === 3), JSON.stringify({ closedA, closedB, ms, threw }));
  console.log(`     observed: both ends disconnected ${ms} ms after the cut (first end closed ${closedA}, second end had ${closedB} channel left to close)`);
  P.t = t0;
}
{ // 3 redial refused while the cut holds
  const n0a = P.a.cut.rows().length, n0b = P.b.cut.rows().length;
  for (let i = 0; i < 3; i++) { dial(); await wait(400); }
  // one end released, the other still cut: the released end DIALS, the cut end must not answer
  P.a.cut.release();
  P.a.mesh.onPeerList(['b']);
  await wait(1500);
  const oneSided = { a: P.a.mesh.isConnected('b'), b: P.b.mesh.isConnected('a') };
  P.a.cut.cut(['b']);   // back to a full cut for the 60 s question below
  const ra = P.a.cut.rows().slice(n0a), rb = P.b.cut.rows().slice(n0b);
  check('3 REDIAL REFUSED WHILE THE CUT HOLDS: three dial attempts from each end are refused at the door (dial-refused rows at both ends) and no connection forms. With ONE end released and dialling, the end still cut drops the offer unread (signal-in-dropped, kind sdp-offer) and no connection forms. A cut held at one end alone is enough to keep the link down',
    neither() && ra.filter((r) => r.action === 'dial-refused').length >= 3 && rb.filter((r) => r.action === 'dial-refused').length >= 3 && oneSided.a === false && oneSided.b === false && rb.some((r) => r.action === 'signal-in-dropped' && r.kind === 'sdp-offer'),
    JSON.stringify({ a: ra.map((r) => r.action + ':' + (r.via ?? r.kind ?? '')), b: rb.map((r) => r.action + ':' + (r.via ?? r.kind ?? '')), oneSided }));
}
{ // 4 release dials nothing; an assisted redial reconnects
  await wait(1000);
  P.a.cut.release(); P.b.cut.release();
  const quiet = await until(both, 3000);   // nothing here dials: there is no bridge to hand out a peer list
  const t0 = Date.now(); dial();           // the ASSISTED redial: this test plays the bridge's peer list
  const ms = await until(both, 15_000);
  let ok2 = false;
  if (ms !== null) { P.a.mesh.send('b', { type: 'probe', n: 4 }); await wait(300); ok2 = P.b.got.some((g) => g.payload.n === 4); }
  check('4 RELEASE DIALS NOTHING, AND THE LINK CAN COME BACK: for 3 s after both ends release, no connection forms on its own (this arrangement has no bridge to trigger one, so NATIVE rediscovery is NOT shown here). An ASSISTED redial, this test playing a bridge\'s peer list, then reconnects the two and a frame crosses again',
    quiet === null && ms !== null && ok2, JSON.stringify({ quiet, ms, ok2, aEv: [...new Set(P.a.logs.slice(-25).map((l) => l.ev))], cooldown: [P.a.mesh._inRetireCooldown?.('b'), P.b.mesh._inRetireCooldown?.('a')] }));
  console.log(`     observed: assisted redial reconnected in ${ms} ms, ${Date.now() - P.t} ms after the cut began`);
  void t0;
}
for (const p of Object.values(P)) { try { p.cut.uninstall(); p.mesh.dispose(); } catch { /* */ } }
try { ndc.RTCPeerConnection?.cleanup?.(); } catch { /* */ }
{
  const by = {}; for (const k of ["a", "b"]) by[k] = P[k].logs.filter((l) => l.ev === "ice-candidate-local").map((l) => ({ type: l.ctx?.type ?? null, proto: l.ctx?.proto ?? null, addr: l.ctx?.addr ?? null }));
  const v = loopbackVerdict(by);
  check("5 THE PEERS WERE ON LOOPBACK, CHECKED: every local candidate either end gathered in this run, redials included, was host / udp / 127.0.0.1, and each end gathered at least one. A bind that was ignored fails here", v.ok, JSON.stringify(v.problems));
  console.log(`    local candidates seen: ${v.candidates} over ${v.ends} ends`);
}
console.log(`\ntest-link-cut: ${passed} passed, ${failed} failed`);
setTimeout(() => process.exit(failed ? 1 : 0), 300);
