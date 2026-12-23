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
{ // 3. queued delay keeps order
  const S = await scene('fs-delay');
  setControl({ enabled: true, seed: 1, peers: [S.bHex, S.aHex], types: ['pubsub:replayup', 'pubsub:pullup'], dropPct: 0, delayMs: 60 });
  const n0 = sw.rows().length, t0 = Date.now();
  await S.offer(); await S.drain(1500);
  const rows = sw.rows().slice(n0), ms = Date.now() - t0;
  const frames = S.rows(S.Ln, 'merge-frame-applied').map((l) => l.ctx.n);
  check('3 a QUEUED DELAY of 60 ms on pulls and frames, both directions: every one is delayed and none dropped; the winner applies the frames in order 1, 2, 3, ...; the hand-over completes with every body; and it took at least frames x 60 ms of real time',
    rows.length >= 4 && rows.every((r) => r.action === 'delay' && r.delayMs === 60) && frames.length >= 3 && frames.every((n2, i) => n2 === i + 1) && S.b().isRoot === true && S.ids.every((id) => S.b().cacheIds.has(id)) && ms >= frames.length * 60,
    JSON.stringify({ rows: rows.length, frames, ms }));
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
{ // 8. the log file
  const lines = readFileSync(logFile, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  const c = sw.counts();
  check('8 every row is also in the JSONL log, numbered without a gap, and carries no full node id (10 hex of the target, 8 of the round id): counts by action add up to the rows written',
    lines.length === c.pass + c.drop + c.delay + c.discard && lines.every((l, i) => l.n === i + 1 && l.to.length === 10 && l.corr.length <= 8 && !JSON.stringify(l).match(/[0-9a-f]{40,}/)), JSON.stringify({ lines: lines.length, c }));
}
sw.stop();
rmSync(dir, { recursive: true, force: true });
console.log(`\ntest-fault-switch: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
