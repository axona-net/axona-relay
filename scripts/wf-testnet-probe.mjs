// scripts/wf-testnet-probe.mjs — kernel 4.164.0 testnet probe (David 2026-12-08:
// "run 4.164.0 on testnet"). Throwaway peers, throwaway author, a topic named for
// this run. Publishes messages far above the old 15 KiB limit, then a LATE
// subscriber asks for all history. Reports what arrived and every frame this
// process sent over the 64 KiB ceiling. Changes nothing on any host.
//
// Usage: node scripts/wf-testnet-probe.mjs <bridgeA> <bridgeB> [count=12] [bytes=20000]
import '../src/polyfill.js';
import { cleanupWebRTC } from '../src/polyfill.js';
import { connectPeer } from '../src/ops.js';
import { KERNEL_VERSION, WIRE_FRAME_CEILING, utf8Bytes } from '../vendor/axona-protocol/src/index.js';

const [bridgeA, bridgeB, countArg, bytesArg] = process.argv.slice(2);
const COUNT = Number(countArg || 12), BYTES = Number(bytesArg || 20000);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const over = [];
const onLog = (lvl, ev, ctx) => { if (ev === 'frame-over-ceiling') over.push(ctx); };
const topic = { region: 'eagle', name: `wf-probe-${Date.now().toString(36)}` };
const out = { kernel: KERNEL_VERSION, ceiling: WIRE_FRAME_CEILING, topic: topic.name, count: COUNT, bytes: BYTES };

const t0 = Date.now();
const A = await connectPeer({ bridge: bridgeA, onLog });
out.publisherPeers = A.peer.health()?.synaptomeSize ?? null;
const live = new Set();
const B = await connectPeer({ bridge: bridgeB, onLog });
await B.peer.sub(topic, (e) => { if (e && 'message' in e) live.add(e.msgId); }, { since: 'all' });
await wait(3000);
const ids = []; const refused = [];
for (let i = 0; i < COUNT; i++) {
  const body = `wf-${i}-` + 'x'.repeat(BYTES);
  try { ids.push(await A.peer.pub(topic, body, { signWith: A.author })); }
  catch (e) { refused.push(String(e.code || e.message).slice(0, 60)); }
  await wait(400);
}
out.published = ids.length; out.refused = refused;
// one message at the limit, and one over it
try { await A.peer.pub(topic, 'y'.repeat(60000), { signWith: A.author }); out.sixtyK = 'published'; ids.push('60k'); } catch (e) { out.sixtyK = String(e.code || e.message).slice(0, 60); }
try { await A.peer.pub(topic, 'z'.repeat(70000), { signWith: A.author }); out.seventyK = 'published'; } catch (e) { out.seventyK = String(e.code || e.message).slice(0, 60); }
await wait(8000);
out.liveReceived = live.size;
// the late subscriber: all history must reach it through replay or a pull
const late = new Set();
const C = await connectPeer({ bridge: bridgeB, onLog });
await C.peer.sub(topic, (e) => { if (e && 'message' in e) late.add(e.msgId); }, { since: 'all' });
await wait(15000);
out.lateReceived = late.size;
out.expected = ids.length;
out.overCeilingLogged = over.length;
out.overCeilingKinds = [...new Set(over.map((c) => c && c.kind))];
out.overCeilingDetail = over.slice(0, 6).map((c) => ({ kind: c.kind, bytes: c.bytes, built: c.built, hops: c.hops, origin: c.origin, msgs: c.msgs, dels: c.dels, part: c.part, corr: c.corr }));
out.ms = Date.now() - t0;
console.log(JSON.stringify(out));
for (const x of [A, B, C]) { try { await x.close(); } catch { /* */ } }
try { cleanupWebRTC(); } catch { /* */ }
setTimeout(() => process.exit(0), 500);
