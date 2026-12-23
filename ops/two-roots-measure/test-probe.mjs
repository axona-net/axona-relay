#!/usr/bin/env node
// Local validation of probe-lib.mjs on REAL kernel peers joined by the
// kernel's in-process sim network. No testnet, no bridge, no socket.
// Run: node ops/two-roots-measure/test-probe.mjs /abs/path/to/kernel-worktree
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { runPublisher, runReader, reconcile, serviceCheck } from './probe-lib.mjs';

const K = process.argv[2];
if (!K) { console.error('usage: test-probe.mjs <kernel worktree>'); process.exit(2); }
const imp = (p) => import(pathToFileURL(join(K, p)).href);
const { AxonaPeer } = await imp('src/dht/AxonaPeer.js');
const { AxonaDomain } = await imp('src/dht/AxonaDomain.js');
const { NeuronNode } = await imp('src/dht/NeuronNode.js');
const { Synapse } = await imp('src/dht/Synapse.js');
const { SimNetwork, simTransport } = await imp('src/transport/sim/index.js');
const { createNodeIdentity, createAuthorIdentity } = await imp('src/identity/index.js');
const { fromHex, clz264 } = await imp('src/utils/hexid.js');

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const net = new SimNetwork(); const domain = new AxonaDomain();
const all = [];
async function makePeer(i) {
  const lat = 40 + i * 0.01, lng = -70 + i * 0.01;
  const id = await createNodeIdentity({ lat, lng });
  const transport = simTransport({ network: net, identity: id, heartbeatMs: 0 });
  await transport.start(id.id);
  const node = new NeuronNode({ id: fromHex(id.id), lat, lng }); node.transport = transport;
  const peer = new AxonaPeer({ domain, node, nodeIdentity: id, transport, mergeCapable: true });
  await peer.start();
  if (peer._maintainTimer) { clearInterval(peer._maintainTimer); peer._maintainTimer = null; }
  peer._requireAxonaManager('probe-test');   // the manager is built lazily on first use; a peer with none handles no pub/sub frame and cannot root a topic (the kernel's own sim fences do the same)
  const p = { hex: id.id, big: fromHex(id.id), node, peer, transport };
  for (const q of all) { p.node.synaptome.set(q.big, new Synapse({ peerId: q.big, latencyMs: 5, stratum: clz264(p.big ^ q.big) })); q.node.synaptome.set(p.big, new Synapse({ peerId: p.big, latencyMs: 5, stratum: clz264(q.big ^ p.big) })); await p.transport.openConnection(q.hex); }
  all.push(p); await wait(10);
  return p;
}
console.log('test-probe: publisher, fresh reader and service check on real peers over the sim network (no testnet)');
const author = await createAuthorIdentity();
for (let i = 0; i < 6; i++) await makePeer(i);
const [pubPeer, readPeer, witPeer] = [all[5], all[4], all[3]];
const topic = (n) => ({ region: 'useast', owner: null, name: 'two-roots-probe/' + n + '-' + Date.now().toString(36), write: 'open' });

{ // 1 the ordinary case
  const desc = topic('plain');
  const pub = await runPublisher(pubPeer.peer, desc, { author, witness: witPeer.peer, run: 'r1', count: 10, intervalMs: 30, confirmWaitMs: 1500 });
  const fresh = await makePeer(6);                                   // a reader that did not exist during the run
  const rd = await runReader(fresh.peer, desc, { run: 'r1', since: 'all', settleMs: 1200 });
  const rec = reconcile(pub, rd);
  check('1 the witness is shown ATTACHED by a priming message before anything is scored. Ten signed messages: each is SENT, CONFIRMED by a live witness on another peer, and read exactly ONCE by a reader that subscribed afterwards from the start of the topic. Stored is null: not read here',
    pub.witnessAttached === true && pub.primes >= 1 && rec.total === 10 && rec.clean && rec.counts.ok === 10 && rec.messages.every((m) => m.sent && m.confirmed && m.freshReads === 1 && m.stored === null && m.confirmMs >= 0), JSON.stringify(rec.counts) + ' ' + JSON.stringify(rec.messages.slice(0, 2)));
  // stored, when the controller supplies the root's ids
  const ids = new Set(pub.rows.slice(0, 9).map((r) => r.msgId ?? rd.ids.get(r.key)).filter(Boolean));
  const rec2 = reconcile(pub, rd, ids);
  const known = rec2.messages.filter((m) => m.stored !== null);
  check('1b with the root\'s message ids supplied, STORED is true for the nine given and false for the one withheld, when the probe saw a message id at all; with none seen it stays null and says so',
    known.length === 0 ? rec2.messages.every((m) => m.stored === null) : (known.filter((m) => m.stored).length === 9 && known.filter((m) => m.stored === false).length === 1), JSON.stringify({ known: known.length, sample: rec2.messages[0] }));
}
{ // 2 a send that fails, and a send that is never confirmed, are different outcomes
  const desc = topic('faults');
  const real = pubPeer.peer.pub.bind(pubPeer.peer); let n = 0;
  const flaky = Object.create(pubPeer.peer);
  flaky.pub = async (...a) => { n++; if (a[1]?.k === 2) throw Object.assign(new Error('no route'), { code: 'PUBLISH_NO_ROUTE' }); return real(...a); };   // the send of message 2 fails
  const mutedWitness = Object.create(witPeer.peer); mutedWitness.sub = async (d, handler, opts) => witPeer.peer.sub(d, (env) => { if (env?.message?.k === 4) return; return handler(env); }, opts);   // message 4 never reaches the witness   // message 4's echo never reaches the publisher
  const pub = await runPublisher(flaky, desc, { author, witness: mutedWitness, run: 'r2', count: 6, intervalMs: 30, confirmWaitMs: 800 });
  const fresh = await makePeer(7);
  const rd = await runReader(fresh.peer, desc, { run: 'r2', since: 'all', settleMs: 1200 });
  const rec = reconcile(pub, rd);
  const by = Object.fromEntries(rec.messages.map((m) => [m.k, m.outcome]));
  check('2 a send that THROWS is send-failed (with its error) and is not read; a message sent but never seen by the witness is sent-unconfirmed-read-once: its own outcome, neither a loss nor a success. The other four are ok, and the run is not clean',
    by[2] === 'send-failed' && rec.messages[2].sendError === 'PUBLISH_NO_ROUTE' && by[4] === 'sent-unconfirmed-read-once' && [0, 1, 3, 5].every((k) => by[k] === 'ok') && rec.clean === false, JSON.stringify(by));
}
{ // 3 a duplicate is seen
  const desc = topic('dup');
  const pub = await runPublisher(pubPeer.peer, desc, { author, witness: witPeer.peer, run: 'r3', count: 3, intervalMs: 30, confirmWaitMs: 800 });
  const rd = await runReader(readPeer.peer, desc, { run: 'r3', since: 'all', settleMs: 1000 });
  rd.counts.set('r3:1', 2);                                          // as if message 1 had been delivered twice
  rd.counts.set('r3:99', 1);                                         // and one the publisher never sent
  const rec = reconcile(pub, rd);
  check('3 the reconciliation counts a message read twice as duplicated and a message nobody sent as a stray; neither run is clean',
    rec.messages[1].outcome === 'duplicated' && rec.strays === 1 && rec.clean === false && rec.messages[0].outcome === 'ok', JSON.stringify({ counts: rec.counts, strays: rec.strays }));
}
{ // 4 a run that must stay empty writes nothing until it is told
  const desc = topic('empty');
  let allowed = false; const sentAt = [];
  setTimeout(() => { allowed = true; }, 400);
  const t0 = Date.now();
  const pub = await runPublisher(pubPeer.peer, desc, { author, witness: witPeer.peer, run: 'r4', count: 2, intervalMs: 30, confirmWaitMs: 800, shouldWrite: () => allowed, prime: false });   // an EMPTY topic gets no priming message either
  for (const r of pub.rows) sentAt.push(r.sendAt - t0);
  check('4 the empty hand-over run: with writes withheld and priming OFF the publisher sends NOTHING for 400 ms (not even a priming message), then sends both messages once it is allowed; the witness\'s attachment is reported as not checked',
    sentAt.length === 2 && sentAt.every((ms) => ms >= 380) && pub.withheldTicks >= 1 && pub.rows.every((r) => r.sentAt !== null) && pub.primes === 0 && pub.witnessAttached === null, JSON.stringify({ sentAt, withheld: pub.withheldTicks }));
}
{ // 5 the rollback's service check
  const desc = topic('service');
  const good = await serviceCheck(pubPeer.peer, readPeer.peer, desc, { author, run: 's1', n: 3, intervalMs: 50, settleMs: 1000 });
  const deaf = Object.create(readPeer.peer); deaf.sub = async (d, h, o) => readPeer.peer.sub(d, () => {}, o);   // a reader that receives nothing
  const bad = await serviceCheck(pubPeer.peer, deaf, topic('service-bad'), { author, run: 's2', n: 3, intervalMs: 50, settleMs: 600, primeWaitMs: 1200 });
  check('5 the SERVICE CHECK the rollback runs before disarming: three messages published, read live and replayed from the start through a pair of peers is ok; a reader that receives nothing makes it NOT ok, and it says why (the reader never saw the priming message)',
    good.ok === true && good.published === 3 && good.readLive === 3 && good.replayed === 3 && bad.ok === false && bad.readLive === 0 && typeof bad.why === 'string' && bad.why.includes('priming'), JSON.stringify({ good, bad }));
}
{ // 6 a witness that never attaches is an error, not a row of unconfirmed messages
  const deafWitness = Object.create(witPeer.peer); deafWitness.sub = async (d, h, o) => witPeer.peer.sub(d, () => {}, o);
  let err = null; try { await runPublisher(pubPeer.peer, topic('deaf'), { author, witness: deafWitness, run: 'r6', count: 3, intervalMs: 30, primeWaitMs: 1500 }); } catch (e) { err = String(e.message); }
  check('6 a witness that never receives the priming message makes the run an ERROR that says nothing was scored; it does not return three unconfirmed messages', !!err && err.includes('never received a priming message') && err.includes('nothing was scored'), String(err));
}
for (const p of all) { try { await p.peer.stop(); } catch { /* */ } try { await p.transport.stop(); } catch { /* */ } }
console.log(`\ntest-probe: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
