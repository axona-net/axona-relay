#!/usr/bin/env node
// Local validation of fault-switch.mjs against the kernel under test, on two
// real managers joined by the in-memory wire of the kernel's own fixture.
// NO testnet, no network. Run:
//   node ops/two-roots-measure/test-fault-switch.mjs /abs/path/to/kernel-worktree
import { mkdtempSync, writeFileSync, rmSync, readFileSync, existsSync, utimesSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createFaultSwitch } from './fault-switch.mjs';

const K = process.argv[2];
if (!K) { console.error('usage: test-fault-switch.mjs <kernel worktree>'); process.exit(2); }
const { splitScene, idHex } = await import(pathToFileURL(join(K, 'test/lib/mergeFixture.mjs')).href);
const { AxonaManager } = await import(pathToFileURL(join(K, 'src/pubsub/AxonaManager.js')).href);

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const dir = mkdtempSync(join(tmpdir(), 'two-roots-fault-'));
const control = join(dir, 'control.json'), logFile = join(dir, 'fault.jsonl');
let mt = Date.now() / 1000;
const setControl = (c) => { writeFileSync(control, JSON.stringify(c)); mt += 2; utimesSync(control, mt, mt); sw.refresh(); };
const clearControl = () => { if (existsSync(control)) rmSync(control); sw.refresh(); };
const sw = createFaultSwitch({ controlPath: control, logPath: logFile });
sw.install(AxonaManager);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

const CUT = { cutover: true };
// A hand-over of several frames from A (closer, epoch 5) to B (farther, epoch 6).
async function scene(name, n = 6) {
  const S = await splitScene(name, { wOpts: CUT, lOpts: CUT });
  S.wRole.epoch = 5; S.lRole.epoch = 6;
  S.W.am.saturated = () => false; S.Ln.am.saturated = () => false;
  S.ids = []; for (let k = 10; k < 10 + n; k++) S.ids.push(await S.stamp(S.W, k, 20_000));
  S.aHex = idHex(S.wId).toLowerCase(); S.bHex = idHex(S.lId).toLowerCase();
  S.a = () => S.W.am.axonRoles.get(S.Lt.topicId); S.b = () => S.Ln.am.axonRoles.get(S.Lt.topicId);
  S.rows = (n2, ev) => S.logs(n2, ev);
  S.offer = async () => { S.W.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon'); await S.fab.settle(); };
  S.drain = async (ms = 0) => { const end = Date.now() + ms; do { await S.fab.settle(); if (ms) await wait(10); } while (Date.now() < end); await S.fab.settle(); };
  return S;
}
console.log('test-fault-switch: the user-space frame switch, on two real managers (no network)');

{ // 1. inert
  clearControl();
  const S = await scene('fs-inert');
  await S.offer();
  check('1 with NO control file the switch does nothing: the hand-over completes, every body moves, and the switch logged no row', S.b().isRoot === true && S.a().isRoot === false && S.ids.every((id) => S.b().cacheIds.has(id)) && sw.rows().length === 0, JSON.stringify(sw.counts()));
}
{ // 2. eligibility
  const S = await scene('fs-eligible');
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 0, delayMs: 0 });
  const n0 = sw.rows().length;
  await S.offer();
  const rows = sw.rows().slice(n0);
  check('2 enabled with no impairment: only frames TO the named peer are eligible (every row names B), all pass, and the hand-over completes. Frames to the other peer are not even logged',
    rows.length >= 3 && rows.every((r) => r.action === 'pass' && r.to === S.bHex.slice(0, 10)) && S.b().isRoot === true && rows.some((r) => r.type === 'pubsub:mergeoffer') && rows.some((r) => r.type === 'pubsub:replayup') && rows.some((r) => r.type === 'pubsub:sub'),
    JSON.stringify({ n: rows.length, types: [...new Set(rows.map((r) => r.type))] }));
}
{ // 3. queued delay keeps order, and the delay is MEASURED
  const S = await scene('fs-delay');
  setControl({ enabled: true, seed: 1, peers: [S.bHex, S.aHex], types: null, dropPct: 0, delayMs: 60 });   // every hand-over frame, the completion subscribe included, both directions
  const n0 = sw.rows().length, t0 = Date.now();
  await S.offer();
  while (!(S.b().isRoot === true && S.a().isRoot === false) && Date.now() - t0 < 5000) await S.drain(20);   // ends when the hand-over does, not after a fixed wait
  const ms = Date.now() - t0; await S.drain(400);   // the last frames queued (the close answer) leave too
  const rows = sw.rows().slice(n0), decided = rows.filter((r) => r.action === 'delay'), released = rows.filter((r) => r.action === 'release');
  const frames = S.rows(S.Ln, 'merge-frame-applied').map((l) => l.ctx.n);
  check('3 a QUEUED DELAY of 60 ms on EVERY hand-over frame, both directions, the completion subscribe included: each emission is decided once (delay) and released once, and each release row shows an ACTUAL wait of at least 60 ms; none is dropped; the winner applies the frames in order 1, 2, 3, ...; the hand-over completes with every body, and no sooner than its frames x 60 ms',
    decided.length >= 5 && released.length === decided.length && released.every((r) => r.delayMs >= 59) && rows.every((r) => r.action === 'delay' || r.action === 'release') && decided.some((r) => r.type === 'pubsub:sub') && frames.length >= 3 && frames.every((n2, k) => n2 === k + 1) && S.b().isRoot === true && S.a().isRoot === false && S.ids.every((id) => S.b().cacheIds.has(id)) && ms >= frames.length * 60,
    JSON.stringify({ decided: decided.length, released: released.length, minWait: Math.min(...released.map((r) => r.delayMs)), types: [...new Set(decided.map((r) => r.type))], frames, ms }));
}
{ // 4. erasure: one dropped pull is never re-sent
  const S = await scene('fs-drop');
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: ['pubsub:replayup'], dropPct: 100, delayMs: 0 });   // every frame of the export, header included
  const n0 = sw.rows().length;
  await S.offer();
  const dropped = sw.rows().slice(n0).filter((r) => r.action === 'drop');
  const mid = { aRoot: S.a().isRoot, gate: !!S.a().merge?.gate };
  clearControl();                                                  // the path is open again, and nothing re-sends the pull
  await S.drain(100);
  S.fab.clock += 31_000; S.W.am._mergeSweep(S.fab.clock); S.Ln.am._mergeSweep(S.fab.clock); await S.fab.settle();
  check('4 ERASURE: every export frame to B is dropped (why loss). The round is bound and does not advance; opening the path again re-sends nothing; at the first sweep past 30 s the old root ends the round as stalled and KEEPS its root and every body. A dropped frame is an erasure, not a delay',
    dropped.length >= 1 && dropped.every((r) => r.why === 'loss' && r.type === 'pubsub:replayup') && mid.aRoot === true && mid.gate === true && S.a().isRoot === true && S.b().isRoot === true && S.rows(S.W, 'merge-abort').some((l) => l.ctx.why === 'stalled') && S.ids.every((id) => S.a().cacheIds.has(id)),
    JSON.stringify({ dropped: dropped.length, mid, aborts: S.rows(S.W, 'merge-abort').map((l) => l.ctx.why) }));
}
{ // 5. seeded loss is reproducible
  const S = await scene('fs-seed', 1);
  const pattern = (seed) => {
    clearControl(); sw.state.seed = null;
    setControl({ enabled: true, seed, peers: [S.bHex], types: null, dropPct: 40, delayMs: 0 });
    const n0 = sw.rows().length;
    for (let i = 0; i < 40; i++) S.W.am._route(S.lId, 'pubsub:mergeclosed', { topicId: idHex(S.Lt.topicId), corr: 'e'.repeat(32) });
    return sw.rows().slice(n0).map((r) => r.action[0]).join('');
  };
  const a1 = pattern(7), a2 = pattern(7), b1 = pattern(8);
  const drops = (a1.match(/d/g) || []).length;
  check('5 loss is SEEDED: 40 frames at 40% give the same sequence of pass and drop for the same seed and another for another seed; between 8 and 24 of the 40 are dropped', a1.length === 40 && a1 === a2 && a1 !== b1 && drops >= 8 && drops <= 24, JSON.stringify({ a1, a2, b1, drops }));
  await S.fab.settle();
}
{ // 6. burst and cut windows
  clearControl();
  const S = await scene('fs-windows');
  const t = Date.now();
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 0, delayMs: 0, burst: { deadMs: 10_000, periodMs: 20_000, t0: t - 1_000 } });
  const n0 = sw.rows().length;
  await S.offer();
  const inBurst = sw.rows().slice(n0);
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 0, delayMs: 0, burst: { deadMs: 10_000, periodMs: 20_000, t0: t - 11_000 } });
  const n1 = sw.rows().length;
  S.fab.clock += 20_000; S.W.am._mergeSweep(S.fab.clock); S.W.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon'); await S.fab.settle();
  const outBurst = sw.rows().slice(n1);
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 0, delayMs: 0, cutFrom: Date.now() - 5, cutTo: Date.now() + 60_000 });
  const n2 = sw.rows().length;
  S.W.am._route(S.lId, 'pubsub:mergeclosed', { topicId: idHex(S.Lt.topicId), corr: 'c'.repeat(32) });
  const inCut = sw.rows().slice(n2);
  check('6 a BURST drops every eligible frame inside its dead part (why burst) and none outside it; a CUT window drops everything eligible (why cut)',
    inBurst.length >= 1 && inBurst.every((r) => r.action === 'drop' && r.why === 'burst') && outBurst.length >= 1 && outBurst.every((r) => r.action === 'pass') && inCut.length === 1 && inCut[0].why === 'cut',
    JSON.stringify({ inBurst: inBurst.map((r) => r.why), outBurst: outBurst.map((r) => r.action), inCut: inCut.map((r) => r.why) }));
}
{ // 7. disable discards what is queued
  clearControl();
  const S = await scene('fs-disable');
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: ['pubsub:mergeoffer'], dropPct: 0, delayMs: 5_000 });
  const n0 = sw.rows().length;
  S.W.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon');
  await wait(30);
  const queued = sw.rows().slice(n0).filter((r) => r.action === 'delay').length;
  clearControl();                                                  // ROLLBACK's first step: the control file is removed
  await S.drain(200);
  const rows = sw.rows().slice(n0);
  const pulledAfter = S.rows(S.Ln, 'merge-pull-start').length;
  setControl({ enabled: false });
  check('7 DISABLE (the control file removed, as rollback does first): a frame queued under a 5 s delay is DISCARDED and counted, never sent late; nothing reaches the other relay; and enabled:false is the same as no file',
    queued === 1 && rows.filter((r) => r.action === 'discard').length === 1 && pulledAfter === 0 && sw.state.ctl === null, JSON.stringify({ queued, actions: rows.map((r) => r.action), pulledAfter }));
}
// The EMPTY hand-over: B (epoch 6, nothing stored) is root, A is closer and holds no role.
async function emptyScene(name) {
  const S = await splitScene(name, { wOpts: CUT, lOpts: CUT });
  S.lRole.epoch = 6; S.W.am.saturated = () => false; S.Ln.am.saturated = () => false;
  S.W.am.axonRoles.delete(S.Lt.topicId);
  S.aHex = idHex(S.wId).toLowerCase(); S.bHex = idHex(S.lId).toLowerCase();
  S.a = () => S.W.am.axonRoles.get(S.Lt.topicId); S.b = () => S.Ln.am.axonRoles.get(S.Lt.topicId);
  S.drain = async (ms = 0) => { const end = Date.now() + ms; do { await S.fab.settle(); if (ms) await wait(10); } while (Date.now() < end); await S.fab.settle(); };
  await S.fab.settle();
  return S;
}
{ // 9. ONE decision per emission (Aster 5adcfa25)
  clearControl();
  const S = await emptyScene('fs-empty-delay');
  setControl({ enabled: true, seed: 1, peers: [S.aHex, S.bHex], types: null, dropPct: 0, delayMs: 20 });
  const n0 = sw.rows().length;
  await S.trigger(); await S.drain(1000);
  const rows = sw.rows().slice(n0), subs = rows.filter((r) => r.type === 'pubsub:sub');
  check('9 ONE DECISION PER EMISSION: the kernel\'s _send hands its frame to _route, so only _route is wrapped. An EMPTY hand-over with 20 ms of delay on every hand-over frame in both directions completes: the completion subscribe is decided once, it arrives, A is the one root and B is not',
    subs.filter((r) => r.action === 'delay').length === 1 && S.a()?.isRoot === true && S.b()?.isRoot === false && !S.b()?.merge?.completing,
    JSON.stringify({ subs: subs.map((r) => r.action), aRoot: S.a()?.isRoot, aStaging: !!S.a()?.staging, bRoot: S.b()?.isRoot, completing: !!S.b()?.merge?.completing }));
}
{ // 10. removal is seen at the moment of sending, without the poll
  clearControl();
  const S = await scene('fs-remove', 1);
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 0, delayMs: 30 });
  const n0 = sw.rows().length, arrived0 = S.rows(S.Ln, 'merge-pull-start').length;
  S.W.am._mergeCandidate(S.Lt.topicId, S.bHex, 6, 'beacon');         // one offer, queued for 30 ms
  const queuedAt = Date.now();
  rmSync(control);                                                   // removed; NO refresh() call and no poll timer is running in this test
  await S.drain(150);
  const rows = sw.rows().slice(n0), d = rows.find((r) => r.action === 'discard');
  check('10 the control file is removed while a frame waits 30 ms, and nothing tells the switch: at the moment the frame is due the switch reads the control AGAIN, finds it gone, and DISCARDS the frame (why control-removed) with the time it did so. Nothing is released and nothing reaches the other relay',
    rows.filter((r) => r.action === 'delay').length === 1 && !!d && d.why === 'control-removed' && d.at >= queuedAt + 25 && rows.every((r) => r.action !== 'release') && S.rows(S.Ln, 'merge-pull-start').length === arrived0 && sw.state.ctl === null,
    JSON.stringify({ actions: rows.map((r) => `${r.action}:${r.why}`), afterMs: d ? d.at - queuedAt : null }));
}
{ // 11. order survives a change of delay
  const S = await scene('fs-fifo', 1);
  const closed = (c) => S.W.am._route(S.lId, 'pubsub:mergeclosed', { topicId: idHex(S.Lt.topicId), corr: c.repeat(32) });
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 0, delayMs: 50 });
  const n0 = sw.rows().length;
  closed('1');                                                       // waits 50 ms
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 0, delayMs: 0 });
  closed('2');                                                       // no delay now, but the first has not left
  await S.drain(200);
  const rows = sw.rows().slice(n0).map((r) => `${r.action}:${r.corr[0]}`);
  check('11 FIFO ACROSS A CHANGE OF DELAY: a frame queued under 50 ms, then the delay set to zero and a second frame sent at once: the second waits BEHIND the first and leaves after it', rows.join(' ') === 'delay:1 delay:2 release:1 release:2' && sw.rows().slice(n0)[1].why === 'behind-queue', rows.join(' '));
}
{ // 12. only hand-over frames, only the named topics
  const S = await scene('fs-scope', 1);
  const tHex = idHex(S.Lt.topicId).toLowerCase();
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0 });
  const n0 = sw.rows().length;
  S.W.am._route(S.lId, 'pubsub:pullup', { topicId: tHex, sinceHw: 0, parentId: S.aHex });        // an ORDINARY pull-up: no round id
  S.W.am._route(S.lId, 'pubsub:sub', { topicId: tHex, subscriberId: S.aHex });                    // an ordinary subscribe
  const plain = sw.rows().slice(n0).length;
  S.W.am._route(S.lId, 'pubsub:pullup', { topicId: tHex, corr: 'a'.repeat(32), parentId: S.aHex }); // a hand-over's pull
  const merge = sw.rows().slice(n0).length;
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, topics: ['ffffffffffff'] });
  S.W.am._route(S.lId, 'pubsub:mergeclosed', { topicId: tHex, corr: 'b'.repeat(32) });
  const otherTopic = sw.rows().slice(n0).length;
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, topics: [tHex.slice(0, 12)] });
  S.W.am._route(S.lId, 'pubsub:mergeclosed', { topicId: tHex, corr: 'c'.repeat(32) });
  const last = sw.rows().slice(-1)[0];
  check('12 SCOPE: at 100% loss an ordinary pull-up and an ordinary subscribe (no round id) are neither dropped nor counted; a pull-up that carries a round id is; with topics named, a round on another topic is left alone and a round on a named topic is dropped, and its row names the topic',
    plain === 0 && merge === 1 && otherTopic === 1 && sw.rows().slice(n0).length === 2 && last.action === 'drop' && last.topic === tHex.slice(0, 12), JSON.stringify({ plain, merge, otherTopic, total: sw.rows().slice(n0).length, last }));
  await S.drain(20);
}
{ // 13. the paired control for ordinary sync
  const S = await scene('fs-sync', 1);
  const tHex = idHex(S.Lt.topicId).toLowerCase();
  const pull = () => S.W.am._route(S.lId, 'pubsub:pullup', { topicId: tHex, sinceHw: 0, parentId: S.aHex });
  const n0 = sw.rows().length;
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, sync: true });   // sync asked for, but NO topics: stays off
  pull(); const unscoped = sw.rows().length - n0;
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, sync: true, topics: ['ffffffffffff'] });
  pull(); const other = sw.rows().length - n0;
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, sync: true, topics: [tHex.slice(0, 12)] });
  pull(); S.W.am._route(S.lId, 'pubsub:sub', { topicId: tHex, subscriberId: S.aHex });   // an ordinary subscribe is still never touched
  const rowsNow = sw.rows().slice(n0);
  check('13 THE PAIRED CONTROL (off unless asked): with sync:true and NO topics an ordinary sync pull is left alone; with another topic named it is left alone; with THIS topic named it is dropped, and its row says sync:true with an empty round id so it is never counted as a hand-over frame. An ordinary subscribe is not touched in any mode',
    unscoped === 0 && other === 0 && rowsNow.length === 1 && rowsNow[0].action === 'drop' && rowsNow[0].sync === true && rowsNow[0].corr === '' && rowsNow[0].type === 'pubsub:pullup', JSON.stringify({ unscoped, other, rows: rowsNow }));
  await S.drain(20);
}
{ // 14. the sync trace records and never shapes
  const S = await scene('fs-trace', 1);
  const tHex = idHex(S.Lt.topicId).toLowerCase();
  const n0 = sw.rows().length;
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, syncTrace: true, topics: [tHex.slice(0, 12)] });   // 100% loss on hand-over frames; the trace must NOT drop a sync frame
  S.W.am._route(S.lId, 'pubsub:pullup', { topicId: tHex, sinceHw: 7, parentId: S.aHex });
  S.W.am._route(S.lId, 'pubsub:replayup', { topicId: tHex, msgs: [{}, {}], dels: [] });
  S.W.am._route(S.lId, 'pubsub:mergeclosed', { topicId: tHex, corr: 'd'.repeat(32) });
  const r = sw.rows().slice(n0);
  check('14 THE SYNC TRACE: with syncTrace on and 100% loss set, an ordinary pull and its answer on the named topic are each RECORDED (pass, why sync-trace, marked sync, the pull with its sinceHw and the answer with its message count) and NOT dropped; the hand-over frame beside them is dropped as before',
    r.length === 3 && r[0].action === 'pass' && r[0].why === 'sync-trace' && r[0].sync === true && r[0].sinceHw === 7 && r[1].action === 'pass' && r[1].msgs === 2 && r[2].action === 'drop' && r[2].why === 'loss' && !r[2].sync, JSON.stringify(r));
  await S.drain(20);
}
{ // 15. replication: recorded under the trace, shaped only under its own opt-in
  const S = await scene('fs-repl', 1);
  const tHex = idHex(S.Lt.topicId).toLowerCase();
  const repl = () => S.W.am._route(S.lId, 'pubsub:replicate', { topicId: tHex, msgs: [{}, {}, {}], dels: [] });
  const n0 = sw.rows().length;
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, topics: [tHex.slice(0, 12)] });
  repl(); const plain = sw.rows().length - n0;                       // neither traced nor shaped
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, topics: [tHex.slice(0, 12)], syncTrace: true });
  repl(); const traced = sw.rows().slice(n0);
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, topics: [tHex.slice(0, 12)], replicate: true });
  repl(); const shaped = sw.rows().slice(n0);
  setControl({ enabled: true, seed: 1, peers: [S.bHex], types: null, dropPct: 100, delayMs: 0, replicate: true });   // no topics: stays off
  repl(); const unscoped = sw.rows().slice(n0).length;
  check('15 REPLICATION between roots moves custody with no round, so it is its own setting: with neither option a replicate frame is not touched or counted at 100% loss; with syncTrace it is RECORDED (pass, marked replicate, three messages) and not dropped; with replicate:true it is DROPPED, its row marked replicate and carrying no round id; and without topics the option stays off',
    plain === 0 && traced.length === 1 && traced[0].action === 'pass' && traced[0].replicate === true && traced[0].msgs === 3 && shaped.length === 2 && shaped[1].action === 'drop' && shaped[1].replicate === true && shaped[1].corr === '' && unscoped === 2, JSON.stringify({ plain, traced, shaped: shaped[1], unscoped }));
  await S.drain(20);
}
{ // 16. the sender is recorded, and a single ordered pair can be shaped
  const S = await scene('fs-from', 1);
  const tHex = idHex(S.Lt.topicId).toLowerCase();
  const n0 = sw.rows().length;
  setControl({ enabled: true, seed: 1, peers: [S.aHex, S.bHex], fromPeers: [S.aHex], types: null, dropPct: 100, delayMs: 0, topics: [tHex.slice(0, 12)] });
  S.W.am._route(S.lId, 'pubsub:mergeclosed', { topicId: tHex, corr: 'e'.repeat(32) });    // A -> B: named sender
  S.Ln.am._route(S.wId, 'pubsub:mergeclosed', { topicId: tHex, corr: 'f'.repeat(32) });   // B -> A: sender not named
  const r = sw.rows().slice(n0);
  check('16 SENDER: every row carries the sender it was routed by as well as the target. With fromPeers naming A, a frame from A to B is dropped and a frame from B to A, though its target is also named, is not touched: one ordered pair shaped and no other',
    r.length === 1 && r[0].action === 'drop' && r[0].from === S.aHex.slice(0, 10) && r[0].to === S.bHex.slice(0, 10), JSON.stringify(r));
  await S.drain(20);
}
{ // 8. the log file
  const lines = readFileSync(logFile, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  const c = sw.counts();
  check('8 every row is also in the JSONL log, numbered without a gap; every delayed frame ends in exactly one release or one discard; and carries no full node id (10 hex of the target, 8 of the round id): counts by action add up to the rows written. Every frame the switch decided to hand to the route has exactly one outcome row of its own emission',
    lines.length === c.pass + c.drop + c.delay + c.discard + c.release + c.outcome && lines.filter((l) => l.action === 'delay').length === lines.filter((l) => l.action === 'release' || l.action === 'discard').length && lines.every((l, i) => l.n === i + 1 && !JSON.stringify(l).match(/[0-9a-f]{40,}/)) && lines.filter((l) => l.action !== 'outcome').every((l) => l.to.length === 10 && (l.from === null || l.from.length === 10) && l.corr.length <= 8 && (Number.isInteger(l.eid) || l.why === 'sync-trace'))
    // revision 7: every frame handed to the route (a pass or a release) has exactly ONE outcome row of the same emission, and nothing else has one. A traced sync frame is not a decision and has neither an emission id nor an outcome
    && (() => { const handed = lines.filter((l) => (l.action === 'pass' || l.action === 'release') && l.why !== 'sync-trace').map((l) => l.eid).sort((a, b) => a - b), outs = lines.filter((l) => l.action === 'outcome').map((l) => l.eid).sort((a, b) => a - b); return outs.length >= 1 && new Set(outs).size === outs.length && JSON.stringify(handed) === JSON.stringify(outs); })(), JSON.stringify({ lines: lines.length, c }));
}
sw.stop();
rmSync(dir, { recursive: true, force: true });
console.log(`\ntest-fault-switch: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
