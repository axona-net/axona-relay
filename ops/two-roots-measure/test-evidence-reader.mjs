// two-roots-measure / test-evidence-reader.mjs
// run-files.mjs readEvidence on a REAL temp directory: the manifest and six slots' three logs each, written as the relay
// side writes them. Observation rows come from the real installObservationLog on a stand-in class; link rows from the real
// createLinkCutControl; frame rows are written in the shape fault-switch.mjs documents (its own suite drives the switch).
import { mkdtempSync, rmSync, writeFileSync, appendFileSync, readFileSync, existsSync, unlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { layout, writeManifest, readEvidence } from './run-files.mjs';
import { installObservationLog } from './fault-switch.mjs';
import { createLinkCutControl } from './link-cut-control.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify, RID = 'r'.repeat(24), OLD = 'o'.repeat(24), SLOTS = ['b1-1', 'b1-2', 'b1-3', 'b2-1', 'b2-2', 'b2-3'], TOPIC = 'aaaaaaaaaaaa';
const F1 = 'c1c1c1c1' + 'af'.repeat(12), F2 = 'd2d2d2d2' + 'be'.repeat(12) + '-kx3f9a2b';
const io = { read: (p) => readFileSync(p, 'utf8'), write: (p, t) => writeFileSync(p, t), exists: existsSync, now: () => 0, sleep: async () => {} };
const jl = (rows) => rows.map((r) => J(r)).join('\n') + '\n';
const T0 = 1_800_000_000_000;
// one clean run directory; `mut(L)` then spoils it
const world = (mut = () => {}) => {
  const dir = mkdtempSync(join(tmpdir(), 'evidence-')), L = layout(dir, SLOTS);
  writeManifest(L, io, { runId: RID, build: 'abc', slots: Object.fromEntries(SLOTS.map((n, i) => [n, { pid: 100 + i, start: 'S' + i, side: n.startsWith('b1') ? 'A' : 'B' }])) });
  SLOTS.forEach((s, i) => {
    writeFileSync(L.obsLog(s), jl([{ obsAt: T0 + 100 + i, ev: 'pubsub:merge-offer', ctx: { topic: TOPIC, corr: 'c1c1c1c1' }, runId: RID, relay: s }, { obsAt: T0 + 300 + i, ev: 'merge-complete', ctx: { topic: TOPIC, corr: 'c1c1c1c1' }, runId: RID, relay: s }]));
    writeFileSync(L.faultLog(s), jl([{ at: T0 + 150 + i, action: 'pass', eid: 1, runId: RID, relay: s, type: 'pubsub:replayup', from: 'aaaa', to: 'bbbb', corr: 'c1c1c1c1', corrFull: F1, topic: TOPIC }, { at: T0 + 155 + i, action: 'outcome', eid: 1, runId: RID, relay: s, type: 'pubsub:replayup', topic: TOPIC, result: 'consumed' },
      ...(i === 3 ? [{ at: T0 + 200, action: 'pass', eid: 2, runId: RID, relay: s, type: 'pubsub:replayack', from: 'bbbb', to: 'aaaa', corr: 'd2d2d2d2', corrFull: F2, topic: TOPIC }, { at: T0 + 210, action: 'pass', eid: 3, runId: RID, relay: s, type: 'pubsub:replayup', from: 'bbbb', to: 'aaaa', corr: 'e3e3e3e3', corrFull: 'e3e3e3e3' + '00'.repeat(12), topic: 'ffffffffffff' }] : [])]));
    writeFileSync(L.linkLog(s), jl([{ at: T0 + 50 + i, runId: RID, relay: s, action: 'control', read: 'valid' }]));
  });
  mut(L);
  const ev = readEvidence(L, io, { runId: RID, topicPrefix: TOPIC });
  rmSync(dir, { recursive: true, force: true });
  return ev;
};
const has = (ev, ...words) => ev.problems.some((p) => words.every((w) => p.includes(w)));
console.log('test-evidence-reader: the six relays\' files into the controller\'s evidence (a temp directory)');

{ // 1 a clean run
  const ev = world();
  check('1 A CLEAN RUN READS COMPLETE: no problem, twelve kernel rows in time order with the event\'s prefix removed, every one of the six sources is the observation log, and the two full round ids of this topic are returned (the round of another topic is left out)',
    ev.complete === true && ev.problems.length === 0 && ev.rows.length === 12 && ev.rows.every((r, i) => i === 0 || ev.rows[i - 1].t <= r.t) && ev.rows.every((r) => r.ev === 'merge-offer' || r.ev === 'merge-complete') && J(Object.keys(ev.sources).sort()) === J([...SLOTS].sort()) && Object.values(ev.sources).every((x) => x === 'obs') && J([...ev.fullRounds].sort()) === J([F1, F2].sort()) && ev.faultRows.length === 14 && ev.linkRows.length === 6, J(ev.problems));
  // what controller.mjs binds a row on: its own run id, and a relay that is one of the six
  check('2 EVERY ROW OF ALL THREE STREAMS carries this run\'s id and the slot of the file it was read from',
    [...ev.rows, ...ev.faultRows, ...ev.linkRows].every((r) => r.runId === RID && SLOTS.includes(r.relay)) && SLOTS.every((s) => ev.rows.filter((r) => r.relay === s).length === 2));
}
{ // 3 the relay is the FILE's slot
  const ev = world((L) => { appendFileSync(L.faultLog('b1-1'), jl([{ at: T0 + 400, action: 'pass', eid: 9, runId: RID, relay: 'b2-1', type: 'pubsub:replayack', from: 'bbbb', to: 'aaaa', corr: 'c1c1c1c1', topic: TOPIC }]));
    appendFileSync(L.faultLog('b1-2'), jl([{ at: T0 + 401, action: 'pass', eid: 8, runId: RID, type: 'pubsub:replayup', from: 'aaaa', to: 'bbbb', corr: 'c1c1c1c1', topic: TOPIC }])); });
  check('3 WHO A ROW IS FROM IS ITS FILE: a row in b1-1\'s frame log that says it is from b2-1 is NOT read and is a named problem (it is filed under neither relay); a row that names no relay takes its file\'s slot',
    ev.complete === false && has(ev, 'b1-1', 'another slot') && !ev.faultRows.some((r) => r.eid === 9) && ev.faultRows.some((r) => r.eid === 8 && r.relay === 'b1-2'), J(ev.problems));
}
{ // 4 a row of another run
  const ev = world((L) => { appendFileSync(L.obsLog('b1-3'), jl([{ obsAt: T0 + 120, ev: 'merge-offer', ctx: { topic: TOPIC, corr: '99999999' }, runId: OLD, relay: 'b1-3' }])); writeFileSync(L.obsLog('b2-2'), jl([{ obsAt: T0 + 120, ev: 'merge-offer', ctx: { topic: TOPIC, corr: '99999999' }, runId: OLD, relay: 'b2-2' }])); });
  check('4 A ROW LEFT BY AN EARLIER RUN is not read and is a named problem; a slot whose observation log holds ONLY such rows has source "none" and is a second named problem',
    ev.complete === false && has(ev, 'b1-3', 'another run') && !ev.rows.some((r) => r.ctx.corr === '99999999') && ev.sources['b1-3'] === 'obs' && ev.sources['b2-2'] === 'none' && has(ev, 'b2-2', 'no observation rows'), J(ev.problems) + J(ev.sources));
}
{ // 5 a row that names no run
  const ev = world((L) => { for (const p of [L.obsLog('b1-1'), L.faultLog('b2-3'), L.linkLog('b2-1')]) writeFileSync(p, readFileSync(p, 'utf8').split('\n').filter(Boolean).map((l) => { const r = JSON.parse(l); delete r.runId; return J(r); }).join('\n') + '\n'); });
  check('5 THE READER LENDS NO ROW A RUN: rows that name no run are not read from any of the three logs, each file is a named problem, and the slot whose observation rows all lack a run has source "none"',
    ev.complete === false && has(ev, 'b1-1', 'observation log', 'no run') && has(ev, 'b2-3', 'frame log', 'no run') && has(ev, 'b2-1', 'link log', 'no run') && ev.sources['b1-1'] === 'none' && !ev.rows.some((r) => r.relay === 'b1-1') && !ev.faultRows.some((r) => r.relay === 'b2-3') && !ev.linkRows.some((r) => r.relay === 'b2-1') && [...ev.rows, ...ev.faultRows, ...ev.linkRows].every((r) => r.runId === RID), J(ev.problems));
}
{ // 6 files and lines
  const ev = world((L) => { unlinkSync(L.linkLog('b1-2')); unlinkSync(L.faultLog('b2-2')); appendFileSync(L.obsLog('b2-1'), 'not json\n[1,2]\n'); appendFileSync(L.faultLog('b1-3'), J({ runId: RID, relay: 'b1-3', action: 'pass' }) + '\n'); });
  check('6 A MISSING FILE, A LINE THAT DOES NOT PARSE AND A ROW THAT IS NOT A ROW are each a named problem, and the run does not read complete',
    ev.complete === false && has(ev, 'b1-2', 'link log', 'not readable') && has(ev, 'b2-2', 'frame log', 'not readable') && has(ev, 'b2-1', 'observation log', 'did not parse') && has(ev, 'b2-1', 'observation log', 'not rows') && has(ev, 'b1-3', 'frame log', 'not rows'), J(ev.problems));
}
{ // 7 a malformed full id
  const ev = world((L) => appendFileSync(L.faultLog('b2-3'), jl([{ at: T0 + 500, action: 'pass', eid: 4, runId: RID, relay: 'b2-3', type: 'pubsub:replayup', from: 'bbbb', to: 'aaaa', corr: 'c1c1c1c1', corrFull: 'c1c1c1c1' + 'af'.repeat(11), topic: TOPIC }])));
  check('7 ONE MALFORMED FULL ROUND ID and the list is returned EMPTY with a named problem: the two good ids are not handed on beside it',
    ev.complete === false && ev.fullRounds.length === 0 && has(ev, 'malformed'), J(ev.fullRounds) + J(ev.problems));
}
{ // 8 the manifest
  const other = world((L) => writeFileSync(L.manifest, J({ ...JSON.parse(readFileSync(L.manifest, 'utf8')), runId: OLD })));
  const none = world((L) => unlinkSync(L.manifest));
  const fewer = world((L) => { const m = JSON.parse(readFileSync(L.manifest, 'utf8')); delete m.slots['b2-3']; writeFileSync(L.manifest, J(m)); });
  const renamed = world((L) => { const m = JSON.parse(readFileSync(L.manifest, 'utf8')); m.slots['b3-1'] = m.slots['b2-3']; delete m.slots['b2-3']; writeFileSync(L.manifest, J(m)); });
  check('8 THE DIRECTORY MUST BE THIS RUN\'S: a manifest of another run, no manifest, a manifest of five slots, and a manifest of six slots one of which is not the layout\'s are each a named problem',
    renamed.complete === false && has(renamed, 'manifest', 'slots') && other.complete === false && has(other, 'manifest', 'another run') && none.complete === false && has(none, 'manifest', 'missing') && fewer.complete === false && has(fewer, 'manifest', 'slots'), J([other.problems, none.problems, fewer.problems]));
}
{ // 9 no run id, and a window
  const dir = mkdtempSync(join(tmpdir(), 'evidence-')), L = layout(dir, SLOTS);
  const noId = readEvidence(L, io, { runId: null, topicPrefix: TOPIC });
  rmSync(dir, { recursive: true, force: true });
  check('9 WITHOUT A RUN ID nothing is read: no rows, not complete, and the reason is said', noId.complete === false && noId.rows.length === 0 && noId.problems.some((p) => p.includes('no run id')), J(noId.problems));
}
{ // 10 the real writers
  const dir = mkdtempSync(join(tmpdir(), 'evidence-')), L = layout(dir, SLOTS); let clock = T0;
  writeManifest(L, io, { runId: RID, build: 'abc', slots: Object.fromEntries(SLOTS.map((n, i) => [n, { pid: 100 + i, start: 'S' + i, side: n.startsWith('b1') ? 'A' : 'B' }])) });
  for (const s of SLOTS) {
    class M { _log() {} } const off = installObservationLog(M, { path: L.obsLog(s), now: () => ++clock, runId: RID, slot: s });
    new M()._log('info', 'merge-offer', { topic: TOPIC, corr: 'c1c1c1c1' }); new M()._log('info', 'not-an-observed-event', {}); off();
    writeFileSync(L.linkControl('A'), J({ enabled: false, runId: RID }));
    const ctl = createLinkCutControl({ controlPath: L.linkControl('A'), logPath: L.linkLog(s), now: () => ++clock, runId: RID, slot: s }); ctl.refresh(); ctl.stop();
    if (!existsSync(L.linkLog(s))) writeFileSync(L.linkLog(s), '');
    writeFileSync(L.faultLog(s), '');
  }
  // what the writers themselves put in the files: each row says its run AND its slot (the reader's guard against a row filed in the wrong place needs the second)
  const raw = (p) => readFileSync(p, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l)), selfNamed = SLOTS.every((s) => raw(L.obsLog(s)).length === 1 && raw(L.obsLog(s)).every((r) => r.runId === RID && r.relay === s) && raw(L.linkLog(s)).length > 0 && raw(L.linkLog(s)).every((r) => r.runId === RID && r.relay === s));
  const ev = readEvidence(L, io, { runId: RID, topicPrefix: TOPIC }), early = readEvidence(L, io, { runId: RID, topicPrefix: TOPIC, to: T0 + 1 });
  rmSync(dir, { recursive: true, force: true });
  check('10 ROWS WRITTEN BY THE REAL OBSERVATION LOG AND THE REAL LINK CONTROL, started with a run id and a slot, are read with no problem: one kernel row per slot, each bound to its run and its file\'s slot; and a window that ends before five of them leaves those five slots with source "none"',
    selfNamed && ev.linkRows.length >= 6 && ev.complete === true && ev.rows.length === 6 && ev.rows.every((r) => r.runId === RID && r.ev === 'merge-offer') && J(ev.rows.map((r) => r.relay).sort()) === J([...SLOTS].sort()) && ev.linkRows.every((r) => r.runId === RID && SLOTS.includes(r.relay)) && early.rows.length === 1 && Object.values(early.sources).filter((x) => x === 'none').length === 5 && early.complete === false, J(ev.problems) + ' rows ' + ev.rows.length + ' early ' + early.rows.length);
}
console.log(`\ntest-evidence-reader: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
