// two-roots-measure / test-run-files.mjs
// run-files.mjs on a REAL temp directory, with six real link-cut control readers (createLinkCutControl) standing in for
// six relays: no kernel, no transport, no process. Each reader writes its status file as the relay preload does.
import { mkdtempSync, rmSync, readFileSync, writeFileSync, existsSync, utimesSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { layout, relayEnv, writeManifest, readJson, makeDrivers, readFullRounds, sha } from './run-files.mjs';
import { createFaultSwitch } from './fault-switch.mjs';
import { createLinkCutControl } from './link-cut-control.mjs';
import { preflight } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify;
const dir = mkdtempSync(join(tmpdir(), 'run-files-')), RID = 'r'.repeat(24), SLOTS = ['b1-1', 'b1-2', 'b1-3', 'b2-1', 'b2-2', 'b2-3'];
const roster = SLOTS.map((name, i) => ({ name, id: (name.startsWith('b1') ? 'a' : 'b') + String(i + 1) + 'c'.repeat(64), side: name.startsWith('b1') ? 'A' : 'B' }));
const L = layout(dir, SLOTS); let clock = 1_800_000_000_000, mt = 1_800_000_000;
// file writes get a fresh mtime each time: the readers detect a change by it
const io = { read: (p) => readFileSync(p, 'utf8'), write: (p, t) => { writeFileSync(p, t); mt += 2; utimesSync(p, mt, mt); }, exists: existsSync, now: () => clock, sleep: async (ms) => { clock += ms; for (const r of readers) if (!r.deaf) { r.ctl.refresh(); r.sw.refresh(); } } };
// SIX READERS. Each is the relay side: it reads ITS side's control file and rewrites its status file at every read.
const readers = SLOTS.map((slot) => { const side = roster.find((r) => r.name === slot).side, env = relayEnv(L, slot, { runId: RID, build: 'abc', side });
  const r = { slot, side, env, deaf: false }; r.ctl = createLinkCutControl({ controlPath: env.TWO_ROOTS_LINK_CONTROL, logPath: null, now: () => clock, onControl: (a) => writeFileSync(env.TWO_ROOTS_LINK_STATUS, JSON.stringify({ installed: true, slot, runId: RID, build: 'abc', pid: 100 + SLOTS.indexOf(slot), startedAt: 'S' + (100 + SLOTS.indexOf(slot)), controlAck: true, ...a })) });
  // and the relay's frame switch, reading the ONE frame control and rewriting its own status file at every change
  r.sw = createFaultSwitch({ controlPath: env.TWO_ROOTS_FAULT_CONTROL, logPath: env.TWO_ROOTS_FAULT_LOG, now: () => clock, onControl: (a) => writeFileSync(env.TWO_ROOTS_FAULT_STATUS, JSON.stringify({ installed: true, slot, runId: RID, build: 'abc', controlAck: true, ...a })) }); return r; });
console.log('test-run-files: the run\'s files and the link drivers over them (a temp directory, six real control readers)');

{ // 1 manifest
  const slots = Object.fromEntries(SLOTS.map((n, i) => [n, { pid: 100 + i, start: 'S' + (100 + i), side: roster[i].side }]));
  const ok = writeManifest(L, io, { runId: RID, build: 'abc', slots }), m = readJson(io, L.manifest);
  const bad = (mut, word) => { const s = structuredClone(slots); mut(s); const r = writeManifest(L, io, { runId: RID, build: 'abc', slots: s }); return r.ok === false && r.problems.some((p) => p.includes(word)); };
  check('1 THE MANIFEST: six slots, each a pid, a start time and a side, three and three. Refused: a node id in a slot, a slot with no start, no side, four on one side, two slots naming one process. No node id is in the file written',
    ok.ok === true && m.runId === RID && Object.keys(m.slots).length === 6 && !JSON.stringify(m).includes('c'.repeat(20)) && bad((s) => { s['b1-1'].nodeId = roster[0].id; }, 'does not belong') && bad((s) => { delete s['b1-2'].start; }, 'no start') && bad((s) => { delete s['b2-1'].side; }, 'no side') && bad((s) => { s['b2-1'].side = 'A'; }, 'half') && bad((s) => { s['b2-2'].pid = 100; s['b2-2'].start = 'S100'; }, 'one process'), J([ok, m]));
}
const d = makeDrivers(L, io, { runId: RID, roster, ackMs: 3000, pollMs: 250 });
{ // 2 the preflight challenge, through the controller's own preflight
  const ch = await d.challenge('ch-42'); const st = (s) => readJson(io, L.linkStatus(s));
  const pf = (linkControlFor) => preflight({ relays: SLOTS, record: { runId: RID, relays: SLOTS.map((n) => ({ name: n })), verify: { urls: ['u'], commands: ['c'] } }, manifest: readJson(io, L.manifest), nodeIdOf: (n) => roster.find((r) => r.name === n).id, linkControl: linkControlFor,
    watchdog: { runId: RID, pid: 7 }, alive: (p) => p === 7, startOf: (p) => (p >= 100 ? 'S' + p : null), statusOf: (n) => ({ installed: true, observationLog: true, pid: 100 + SLOTS.indexOf(n), startedAt: 'S' + (100 + SLOTS.indexOf(n)), build: 'abc', slot: n, runId: RID }), linkStatusOf: (n) => ({ ...st(n), meshes: 1 }), health: [{ name: 'b1', code: 200 }], requireHealth: ['b1'], expectBuild: 'abc', now: () => clock, idHex: 66 });
  const good = pf(ch.forSlot), stale = pf((s) => ({ ...ch.forSlot(s), challenge: 'ch-41' }));
  check('2 THE PREFLIGHT CHALLENGE: a disabled control per side, of this run, with a fresh challenge, is written and all six readers report reading it. The controller\'s own preflight passes on those six status files, with the path and digest of each relay\'s OWN side, and refuses when told an older challenge',
    ch.acknowledged === true && SLOTS.every((s) => st(s).control.challenge === 'ch-42' && st(s).control.enabled === false && st(s).control.path === L.linkControl(roster.find((r) => r.name === s).side)) && good.ok === true && good.roster.length === 6 && stale.ok === false && stale.problems.some((p) => p.includes('challenge')), J([ch.acknowledged, good.problems, stale.problems.slice(0, 1)]));
}
{ // 3 the cut
  const a = await d.linkCut({}, { live: () => true }); const A = readJson(io, L.linkControl('A')), B = readJson(io, L.linkControl('B'));
  const ids = (side) => roster.filter((r) => r.side === side).map((r) => r.id).sort();
  check('3 THE CUT IS ACROSS, AND ACKNOWLEDGED BY SIX: side A\'s file names the three node ids of side B and no id of its own side, and the reverse. Each of the six readers wants exactly three nodes cut. The driver answers acknowledged only then',
    a.acknowledged === true && J([...A.cutNodes].sort()) === J(ids('B')) && J([...B.cutNodes].sort()) === J(ids('A')) && readers.every((r) => r.ctl.status().cutNodes === 3 && r.ctl.status().control.enabled === true) && (await d.controlCheck()).ok === true, J([a, A.cutNodes.length, readers.map((r) => r.ctl.status().cutNodes)]));
}
{ // 4 the hold: a control that is changed, or missing, or a reader that reads another file
  const text = io.read(L.linkControl('A')); io.write(L.linkControl('A'), JSON.stringify({ enabled: true, cutNodes: [] })); const changed = await d.controlCheck();
  io.write(L.linkControl('A'), text); for (const r of readers) r.ctl.refresh(); const back = await d.controlCheck();
  rmSync(L.linkControl('B')); const missing = await d.controlCheck(); io.write(L.linkControl('B'), JSON.stringify({ enabled: true, cutNodes: roster.filter((r) => r.side === 'A').map((r) => r.id), runId: RID })); for (const r of readers) r.ctl.refresh();
  check('4 THE HOLD SEES A CONTROL THAT IS NOT THE ONE WRITTEN: side A\'s file rewritten by something else is "changed"; restored byte for byte it is ok again; side B\'s file removed is "missing"',
    changed.ok === false && changed.problem.includes('changed') && back.ok === true && missing.ok === false && missing.problem.includes('missing'), J([changed, back, missing]));
}
{ // 5 the release, and a relay that does not answer
  const rel = await d.linkRelease(); const allFree = readers.every((r) => r.ctl.status().cutNodes === 0);
  readers[4].deaf = true; const t0 = clock; const cut2 = await d.linkCut({}, { live: () => true }); const waited = clock - t0;
  readers[4].deaf = false; const rel2 = await d.linkRelease();
  check('5 A RELEASE IS ACKNOWLEDGED BY SIX, AND FIVE IS NOT SIX: after the release every reader wants zero nodes cut and the driver says unassisted. With one reader not reading, a cut is NOT acknowledged after its 3 s, and the answer names that relay. The release that follows is acknowledged once it reads again',
    rel.acknowledged === true && rel.assisted === false && allFree && cut2.acknowledged === false && cut2.problem.includes('b2-2') && waited >= 3000 && waited < 4000 && rel2.acknowledged === true && readers.every((r) => r.ctl.status().cutNodes === 0), J([rel, cut2, waited, rel2]));
}
{ // 6 the token, at the moment of the write
  const before = [io.read(L.linkControl('A')), io.read(L.linkControl('B'))]; const dead = await d.linkCut({}, { live: () => false });
  check('6 A CUT ASKED AFTER THE CLEAN-UP BEGAN WRITES NOTHING: with a token that is no longer live the driver answers not acknowledged and both files are byte for byte what they were', dead.acknowledged === false && io.read(L.linkControl('A')) === before[0] && io.read(L.linkControl('B')) === before[1], J(dead));
}
{ // 7 the frame control: written, acknowledged by six, checked, removed by a disabled write
  const set = await d.setControl({ dropPct: 0, delayMs: 0, topics: ['aaaaaaaaaaaa'], syncTrace: true }, { live: () => true });
  const on = readers.every((r) => r.sw.status().control?.read === 'valid' && r.sw.status().control.enabled === true && r.sw.state.ctl !== null), okCheck = await d.controlCheck();
  const text = io.read(L.faultControl); io.write(L.faultControl, JSON.stringify({ enabled: true, dropPct: 100, peers: roster.map((r) => r.id) })); const changed = await d.controlCheck(); io.write(L.faultControl, text); for (const r of readers) r.sw.refresh();
  let dead = null; try { await d.setControl({ dropPct: 15 }, { live: () => false }); } catch (e) { dead = String(e.message); }
  readers[1].deaf = true; let five = null; try { await d.setControl({ dropPct: 0, delayMs: 0, topics: ['aaaaaaaaaaaa'] }, { live: () => true }); } catch (e) { five = String(e.message); } readers[1].deaf = false;
  const clr = await d.clearControl(); const off = readers.every((r) => r.sw.status().control?.read === 'valid' && r.sw.status().control.enabled === false && r.sw.state.ctl === null);
  check('7 THE FRAME CONTROL IS ACKNOWLEDGED BY SIX, BOTH WAYS: the enabled control is written once and all six switches report reading that text and are shaping. Rewritten by something else it is "changed" to the hold check. A write asked after the clean-up began throws and writes nothing. With one switch not reading, the write throws naming that relay. The removal is a DISABLED write that all six report reading, and none is shaping after it',
    set.acknowledged === true && on && okCheck.ok === true && changed.ok === false && changed.problem.includes('frame control was changed') && dead !== null && dead.includes('clean-up had begun') && five !== null && five.includes('b1-2') && clr.acknowledged === true && off, J([set, on, okCheck, changed, dead, five, clr, off]));
}
{ // 8 the full round ids, from the frame switch's own log rows
  const F = 'c1c1c1c1' + 'af'.repeat(12), F2 = 'd2d2d2d2' + 'be'.repeat(12);
  writeFileSync(L.faultLog('b1-1'), [{ at: 1, action: 'pass', corr: 'c1c1c1c1', corrFull: F, topic: 'aaaaaaaaaaaa' }, { at: 2, action: 'pass', corr: 'c1c1c1c1', corrFull: F, topic: 'aaaaaaaaaaaa' }, { at: 3, action: 'pass', corr: 'eeeeeeee', corrFull: 'e'.repeat(32), topic: 'bbbbbbbbbbbb' }].map((r) => JSON.stringify(r)).join('\n') + '\n');
  writeFileSync(L.faultLog('b2-1'), JSON.stringify({ at: 4, action: 'pass', corr: 'd2d2d2d2', corrFull: F2, topic: 'aaaaaaaaaaaa' }) + '\nnot json\n');
  for (const s2 of ['b1-2', 'b1-3', 'b2-2']) writeFileSync(L.faultLog(s2), '');
  const got = readFullRounds(L, io, { topicPrefix: 'aaaaaaaaaaaa' });
  check('8 THE FULL ROUND IDS COME FROM THE FRAME SWITCH\'S OWN ROWS: the two 32-hex ids of this topic are returned once each, a round of another topic is left out, a line that does not parse is a named problem, and so is a relay whose fault log is not there',
    J([...got.fullRounds].sort()) === J([F, F2].sort()) && got.problems.some((p) => p.includes('b2-1') && p.includes('does not parse')) && got.problems.some((p) => p.includes('b2-3') && p.includes('not readable')), J(got));
}
for (const r of readers) { r.ctl.stop(); r.sw.stop(); } rmSync(dir, { recursive: true, force: true });
console.log(`\ntest-run-files: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
