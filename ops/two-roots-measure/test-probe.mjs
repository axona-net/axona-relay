#!/usr/bin/env node
// Local validation of probe-lib.mjs on REAL kernel peers joined by the
// kernel's in-process sim network. No testnet, no bridge, no socket.
// Run: node ops/two-roots-measure/test-probe.mjs /abs/path/to/kernel-worktree
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { runPublisher, runReader, reconcile, serviceCheck, scoreEmptyPhase } from './probe-lib.mjs';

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
  check('1 the witness is shown ATTACHED by a priming message before anything is scored. Ten signed messages: each is SENT, CONFIRMED by a live witness on another peer, and read exactly ONCE by a reader that subscribed afterwards from the start of the topic. The message id the witness saw and the id the fresh reader saw are both kept and are EQUAL. Stored is null and storage says not-read, so the run is clean but NOT a full reconciliation',
    pub.witnessAttached === true && pub.primes >= 1 && rec.total === 10 && rec.clean && rec.counts.ok === 10 && rec.messages.every((m) => m.sent && m.confirmed && m.freshReads === 1 && m.stored === null && m.confirmMs >= 0 && typeof m.witnessId === 'string' && m.witnessId.length === 64 && m.witnessId === m.freshId) && rec.storage === 'not-read' && rec.full === false, JSON.stringify(rec.counts) + ' ' + JSON.stringify(rec.messages.slice(0, 2)));
  // storage, when the controller supplies the root's ids
  const all = new Set(pub.rows.map((r) => r.msgId));
  const full = reconcile(pub, rd, all);
  const nine = reconcile(pub, rd, new Set(pub.rows.slice(0, 9).map((r) => r.msgId)));
  const none = reconcile(pub, rd, new Set());
  check('1b STORAGE is its own evidence. With all ten ids read at the root: consistent, and only then is the reconciliation FULL. With one id absent: that message is stored false, storage is contradicted, and the run is neither full nor clean. With an EMPTY set read at the root: every message stored false, contradicted, not clean',
    full.storage === 'consistent' && full.full === true && full.messages.every((m) => m.stored === true)
    && nine.storage === 'contradicted' && nine.full === false && nine.clean === false && nine.messages.filter((m) => m.stored === false).length === 1
    && none.storage === 'contradicted' && none.clean === false && none.full === false && none.messages.every((m) => m.stored === false),
    JSON.stringify({ full: [full.storage, full.full], nine: [nine.storage, nine.clean], none: [none.storage, none.clean] }));
  // ids are compared, not assumed
  const clone = () => ({ ...pub, rows: pub.rows.map((r) => ({ ...r, msgIds: new Set(r.msgIds) })) });
  const wrongId = clone(); wrongId.rows[3].msgId = 'f'.repeat(64); wrongId.rows[3].msgIds = new Set(['f'.repeat(64)]);
  const noId = clone(); noId.rows[4].msgId = null; noId.rows[4].msgIds = new Set();
  const twoIds = clone(); twoIds.rows[5].msgIds.add('e'.repeat(64));
  const noFreshId = { counts: rd.counts, ids: new Map([...rd.ids].filter(([k]) => k !== 'r1:6')), idsAll: new Map([...rd.idsAll].filter(([k]) => k !== 'r1:6')) };
  const r1 = reconcile(wrongId, rd), r2 = reconcile(noId, rd), r3 = reconcile(twoIds, rd), r4 = reconcile(pub, noFreshId);
  check('1c IDS ARE COMPARED: the same run and index under a DIFFERENT message id at the witness and the fresh reader is id-mismatch; an id the witness never saw, or the fresh reader never saw, is id-missing; one index under two ids is id-ambiguous. None of the four runs is clean, and each row keeps the ids it saw',
    r1.messages[3].outcome === 'id-mismatch' && r1.clean === false && r1.messages[3].witnessId === 'f'.repeat(64) && r1.messages[3].freshId === pub.rows[3].msgId
    && r2.messages[4].outcome === 'id-missing' && r2.clean === false && r3.messages[5].outcome === 'id-ambiguous' && r3.clean === false && r4.messages[6].outcome === 'id-missing' && r4.clean === false,
    JSON.stringify([r1.messages[3].outcome, r2.messages[4].outcome, r3.messages[5].outcome, r4.messages[6].outcome]));
}
{ // 1d scoring cases on synthetic inputs (Aster 79a3dc45). No claim that the network delivered any of these.
  const id = (c) => c.repeat(64);
  const row = (k, mid, echoes = 1) => ({ key: `z:${k}`, k, sendAt: 1, sentAt: 2, sendError: null, confirmedAt: 3, msgId: mid, msgIds: new Set([mid]), echoes });
  const rd = (pairs) => ({ counts: new Map(pairs.map(([k, n]) => [`z:${k}`, n])), ids: new Map(pairs.map(([k, , mid]) => [`z:${k}`, mid])), idsAll: new Map(pairs.map(([k, , mid]) => [`z:${k}`, new Set([mid])])) });
  const nothing = reconcile({ rows: [] }, rd([]), new Set());
  const twoEchoes = reconcile({ rows: [row(0, id('a'), 2)] }, rd([[0, 1, id('a')]]), new Set([id('a')]));
  const reused = reconcile({ rows: [row(0, id('a')), row(1, id('a'))] }, rd([[0, 1, id('a')], [1, 1, id('a')]]), new Set([id('a')]));
  const short = reconcile({ rows: [row(0, id('a'))] }, rd([[0, 1, id('a')]]), new Set([id('a')]), { expectedKeys: ['z:0', 'z:1'] });
  const extra = reconcile({ rows: [row(0, id('a')), row(1, id('b'))] }, rd([[0, 1, id('a')], [1, 1, id('b')]]), new Set([id('a'), id('b')]), { expectedKeys: ['z:0'] });
  const good = reconcile({ rows: [row(0, id('a')), row(1, id('b'))] }, rd([[0, 1, id('a')], [1, 1, id('b')]]), new Set([id('a'), id('b')]), { expectedKeys: ['z:0', 'z:1'] });
  const unread = reconcile({ rows: [row(0, id('a'))] }, rd([[0, 1, id('a')]]), null, { expectedKeys: ['z:0'] });
  check('1d SCORING CASES (synthetic): ZERO expected messages with an empty root is neither clean nor full, and its storage is nothing-to-check; TWO live echoes of one id with one replay is duplicated-live; ONE id under two indices is id-reused on both; a key the controller expected and the publisher never attempted is not-attempted and coverage is incomplete; a key written OUTSIDE the expected set is a stray. Each is not clean. The complete case (two expected, two written, one echo and one replay each, two different ids, both at the root) is clean AND full; the same with storage not read is clean and NOT full',
    nothing.clean === false && nothing.full === false && nothing.storage === 'nothing-to-check' && nothing.coverage.complete === false
    && twoEchoes.messages[0].outcome === 'duplicated-live' && twoEchoes.clean === false
    && reused.messages.every((m) => m.outcome === 'id-reused') && reused.clean === false
    && short.messages[1].outcome === 'not-attempted' && short.coverage.complete === false && short.clean === false
    && extra.strays === 1 && extra.clean === false
    && good.clean === true && good.full === true && good.coverage.complete === true && unread.clean === true && unread.full === false && unread.storage === 'not-read',
    JSON.stringify({ nothing: [nothing.clean, nothing.storage], twoEchoes: twoEchoes.messages[0].outcome, reused: reused.messages.map((m) => m.outcome), short: short.coverage, extra: extra.strays, good: [good.clean, good.full] }));
  // malformed evidence (Aster 3d7897e0): a matching id and a confirmation time are not enough
  const noEcho = reconcile({ rows: [row(0, id('a'), 0)] }, rd([[0, 1, id('a')]]), new Set([id('a')]), { expectedKeys: ['z:0'] });
  const omitted = (() => { const r = row(0, id('a')); delete r.echoes; return reconcile({ rows: [r] }, rd([[0, 1, id('a')]]), new Set([id('a')]), { expectedKeys: ['z:0'] }); })();
  const twoRows = reconcile({ rows: [row(0, id('a')), row(0, id('a'))] }, rd([[0, 1, id('a')]]), new Set([id('a')]), { expectedKeys: ['z:0'] });
  const twiceExpected = reconcile({ rows: [row(0, id('a'))] }, rd([[0, 1, id('a')]]), new Set([id('a')]), { expectedKeys: ['z:0', 'z:0'] });
  check('1f MALFORMED EVIDENCE IS REFUSED, not scored: a confirmed row with ZERO live echoes, or with the echo count missing, is echo-missing; TWO publisher rows for one key is duplicate-row and is named; an expected key listed TWICE is named and counted once. None of the four is clean or full, though each has a matching id, a confirmation time, one replay and the id at the root',
    noEcho.messages[0].outcome === 'echo-missing' && noEcho.full === false && omitted.messages[0].outcome === 'echo-missing' && omitted.full === false
    && twoRows.messages[0].outcome === 'duplicate-row' && twoRows.malformed.duplicateRows.join() === 'z:0' && twoRows.wellFormed === false && twoRows.full === false
    && twiceExpected.malformed.duplicateExpected.join() === 'z:0' && twiceExpected.total === 1 && twiceExpected.clean === false && twiceExpected.full === false && good.wellFormed === true,
    JSON.stringify({ noEcho: noEcho.messages[0].outcome, omitted: omitted.messages[0].outcome, twoRows: [twoRows.messages[0].outcome, twoRows.full], twice: [twiceExpected.malformed, twiceExpected.full] }));
  const e1 = scoreEmptyPhase({ sentBeforeRelease: 0, primes: 0, storedAtOldRoot: new Set(), storedAtNewRoot: new Set() });
  const e2 = scoreEmptyPhase({ sentBeforeRelease: 0, primes: 0, storedAtOldRoot: new Set(), storedAtNewRoot: null });
  const e3 = scoreEmptyPhase({ sentBeforeRelease: 0, primes: 1, storedAtOldRoot: new Set([id('p')]), storedAtNewRoot: new Set() });
  check('1e THE EMPTY HAND-OVER IS SCORED ON ITS OWN: empty only when the publisher sent nothing, no priming message was sent, and BOTH roots were read holding nothing. One root not read is unverified, never empty. A priming message, or a root holding one message, is not-empty',
    e1.verdict === 'empty' && e2.verdict === 'unverified' && e2.facts.newRootHeldNothing === null && e3.verdict === 'not-empty', JSON.stringify([e1.verdict, e2.verdict, e3.verdict]));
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
  // a replay that returns a DIFFERENT message under the same run and index: three read, three replayed, and still not ok
  const liar = Object.create(readPeer.peer);
  liar.sub = async (d, h, o) => readPeer.peer.sub(d, (env) => h(o && o.since === 'all' && env?.message?.k === 1 ? { ...env, msgId: 'd'.repeat(64) } : env), o);
  const swapped = await serviceCheck(pubPeer.peer, liar, topic('service-ids'), { author, run: 's3', n: 3, intervalMs: 50, settleMs: 1000 });
  const bad = await serviceCheck(pubPeer.peer, deaf, topic('service-bad'), { author, run: 's2', n: 3, intervalMs: 50, settleMs: 600, primeWaitMs: 1200 });
  check('5 the SERVICE CHECK the rollback runs before disarming: three messages published, read live and replayed from the start through a pair of peers, with the SAME message ids live and on replay, is ok; a replay that returns another message id for one of them is NOT ok though all three counts are three; a reader that receives nothing makes it NOT ok, and it says why (the reader never saw the priming message)',
    good.ok === true && good.published === 3 && good.readLive === 3 && good.replayed === 3 && good.idsMatch === 3 && good.ids.every((i) => i.live.length === 1 && i.live[0] === i.replay[0]) && swapped.ok === false && swapped.idsMatch < 3 && /ids differ/.test(swapped.why) && bad.ok === false && bad.readLive === 0 && typeof bad.why === 'string' && bad.why.includes('priming'), JSON.stringify({ good, bad }));
}
{ // 6 a witness that never attaches is an error, not a row of unconfirmed messages
  const deafWitness = Object.create(witPeer.peer); deafWitness.sub = async (d, h, o) => witPeer.peer.sub(d, () => {}, o);
  let err = null; try { await runPublisher(pubPeer.peer, topic('deaf'), { author, witness: deafWitness, run: 'r6', count: 3, intervalMs: 30, primeWaitMs: 1500 }); } catch (e) { err = String(e.message); }
  check('6 a witness that never receives the priming message makes the run an ERROR that says nothing was scored; it does not return three unconfirmed messages', !!err && err.includes('never received a priming message') && err.includes('nothing was scored'), String(err));
}
for (const p of all) { try { await p.peer.stop(); } catch { /* */ } try { await p.transport.stop(); } catch { /* */ } }
console.log(`\ntest-probe: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
