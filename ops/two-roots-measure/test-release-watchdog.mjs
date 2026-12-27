// two-roots-measure / test-release-watchdog.mjs
// release-watchdog.mjs on a REAL temp directory, with six real link-cut control readers and six real frame switches standing in
// for six relays (as test-run-files.mjs does), a manual clock, and the run's own link and frame drivers to put a cut ON first.
import { mkdtempSync, rmSync, readFileSync, writeFileSync, existsSync, utimesSync, unlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { layout, relayEnv, writeManifest, makeDrivers } from './run-files.mjs';
import { createFaultSwitch } from './fault-switch.mjs';
import { createLinkCutControl } from './link-cut-control.mjs';
import { runWatchdog, decide, releaseAll, controlsDisabled, watchdogFiles } from './release-watchdog.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify, RID = 'r'.repeat(24), OLD = 'o'.repeat(24), SLOTS = ['b1-1', 'b1-2', 'b1-3', 'b2-1', 'b2-2', 'b2-3'];
const roster = SLOTS.map((name, i) => ({ name, id: (name.startsWith('b1') ? 'a' : 'b') + String(i + 1) + 'c'.repeat(64), side: name.startsWith('b1') ? 'A' : 'B' }));
const tok = { live: () => true };
// a world: a fresh run directory, six readers, a cut and a frame control ON and acknowledged. `beat(ms)` is the controller's heartbeat.
const world = async ({ cut = true, manifest = 'ok' } = {}) => {
  const dir = mkdtempSync(join(tmpdir(), 'release-wd-')), L = layout(dir, SLOTS), F = watchdogFiles(L), w = { dir, L, F, clock: 1_800_000_000_000, mt: 1_800_000_000, writes: [], beatEvery: null, lastBeat: null };
  w.io = { read: (p) => readFileSync(p, 'utf8'), write: (p, t) => { w.writes.push(p.slice(dir.length + 1)); writeFileSync(p, t); w.mt += 2; utimesSync(p, w.mt, w.mt); }, exists: existsSync, now: () => w.clock,
    sleep: async (ms) => { w.clock += ms; for (const r of w.readers) if (!r.deaf) { r.ctl.refresh(); r.sw.refresh(); } if (w.beatEvery !== null && w.clock - (w.lastBeat ?? -Infinity) >= w.beatEvery) w.beat(); } };
  w.beat = (runId = RID) => { w.lastBeat = w.clock; writeFileSync(F.heartbeat, J({ runId, at: w.clock })); };
  w.readers = SLOTS.map((slot) => { const side = roster.find((r) => r.name === slot).side, env = relayEnv(L, slot, { runId: RID, build: 'abc', side }), r = { slot, side, deaf: false };
    r.ctl = createLinkCutControl({ controlPath: env.TWO_ROOTS_LINK_CONTROL, logPath: null, now: () => w.clock, onControl: (a) => writeFileSync(env.TWO_ROOTS_LINK_STATUS, J({ installed: true, slot, runId: RID, build: 'abc', controlAck: true, ...a })) });
    r.sw = createFaultSwitch({ controlPath: env.TWO_ROOTS_FAULT_CONTROL, logPath: env.TWO_ROOTS_FAULT_LOG, now: () => w.clock, onControl: (a) => writeFileSync(env.TWO_ROOTS_FAULT_STATUS, J({ installed: true, slot, runId: RID, build: 'abc', controlAck: true, ...a })) }); return r; });
  if (manifest !== 'none') writeManifest(L, w.io, { runId: manifest === 'other' ? OLD : RID, build: 'abc', slots: Object.fromEntries(SLOTS.map((n, i) => [n, { pid: 100 + i, start: 'S' + i, side: roster[i].side }])) });
  const d = makeDrivers(L, w.io, { runId: RID, roster });
  w.cutOn = () => w.readers.every((r) => r.ctl.status().control.enabled === true && r.ctl.status().control.cutNodes === 3);
  w.cutOff = () => w.readers.every((r) => r.ctl.status().control.read === 'valid' && r.ctl.status().control.enabled === false && r.ctl.status().control.cutNodes === 0);
  w.frameOff = () => w.readers.every((r) => r.sw.status().control.read === 'valid' && r.sw.status().control.enabled === false);
  if (cut) { const a = await d.linkCut({}, tok); await d.setControl({ dropPct: 0, delayMs: 0, topics: ['aaaaaaaaaaaa'] }, tok); w.setup = a.acknowledged === true && w.cutOn(); } else { await d.linkRelease(); await d.clearControl(); w.setup = w.cutOff() && w.frameOff(); }
  w.writes.length = 0;
  w.end = () => { for (const r of w.readers) { r.ctl.stop(); r.sw.stop(); } rmSync(dir, { recursive: true, force: true }); };
  return w;
};
const N = { heartbeatMaxMs: 150_000, giveUpMs: 20_000 };
console.log('test-release-watchdog: the watchdog that releases a cut inside running relays (a temp directory, six real control readers)');

{ // 1 a living controller is left alone; a dead one is released
  const w = await world(); w.beatEvery = 60_000; w.beat();
  // ten minutes of a living controller, one look a second, as the loop takes them
  const armedAt = w.clock, deadlineAt = w.clock + 1_800_000; let waits = 0, other = 0;
  for (let i = 0; i < 600; i++) { await w.io.sleep(1000); const d = decide(w.L, w.io, { runId: RID, armedAt, deadlineAt, heartbeatMaxMs: N.heartbeatMaxMs }); if (d.act === 'wait') waits++; else other++; }
  const quiet = { settled: other > 0, writes: w.writes.length, cutOn: w.cutOn(), waits };
  w.beatEvery = null; const died = w.lastBeat;                                         // the controller dies: this was its last heartbeat
  const p = runWatchdog(w.L, w.io, { runId: RID, deadlineAt, ...N });
  const out = await p, rep = out.report;
  check('1 A LIVING CONTROLLER IS LEFT ALONE, A DEAD ONE IS RELEASED: with a heartbeat every 60 s the watchdog writes nothing for ten minutes and the cut stays on. The heartbeat stops. Once it is more than 150 s old the watchdog writes the two link controls and the frame control DISABLED; all six relays release their cut and their frame control and say so; the report is ok, six of six on both',
    w.setup && quiet.settled === false && quiet.writes === 0 && quiet.cutOn === true && out.ended === 'released' && rep.why.includes('heartbeat') && quiet.waits === 600 && rep.at - died > 150_000 && rep.at - died <= 151_000 && w.cutOff() && w.frameOff() && controlsDisabled(w.L, w.io) && rep.ok === true && rep.acknowledged.link === 6 && rep.acknowledged.frame === 6 && J(w.writes.filter((x) => x.includes('control')).sort()) === J(['fault-control.json', 'link-control-A.json', 'link-control-B.json']) && JSON.parse(readFileSync(w.F.report, 'utf8')).ok === true,
    J([w.setup, quiet, out.ended, rep && [rep.why, rep.at - died, rep.acknowledged, rep.problems], w.writes]));
  w.end();
}
{ // 2 the deadline, and a heartbeat that never came
  const a = await world(); a.beatEvery = 30_000; a.beat(); const t0 = a.clock;
  const oa = await runWatchdog(a.L, a.io, { runId: RID, deadlineAt: t0 + 300_000, ...N });
  const b = await world(); const tb = b.clock; const ob = await runWatchdog(b.L, b.io, { runId: RID, deadlineAt: tb + 1_800_000, ...N });
  const c = await world(); c.beatEvery = 30_000; c.beat(OLD); const origBeat = c.beat; c.beat = () => origBeat(OLD); const tc = c.clock; const oc = await runWatchdog(c.L, c.io, { runId: RID, deadlineAt: tc + 1_800_000, ...N });
  check('2 THE DEADLINE IS THE DEADLINE, AND A HEARTBEAT THAT NEVER CAME IS A DEAD CONTROLLER: with a heartbeat still fresh the watchdog releases when the deadline passes, not before. With no heartbeat ever written it releases once it has been armed for longer than the heartbeat limit. A heartbeat of ANOTHER run does not count as this run\'s',
    oa.ended === 'released' && oa.report.why.includes('deadline') && oa.report.at >= t0 + 300_000 && oa.report.at < t0 + 302_000 && a.cutOff() && ob.report.why.includes('no heartbeat') && ob.report.at - tb > 150_000 && ob.report.at - tb < 153_000 && b.cutOff() && oc.report.why.includes('no heartbeat') && c.cutOff(),
    J([[oa.report.why, oa.report.at - t0], [ob.report.why, ob.report.at - tb], oc.report.why]));
  a.end(); b.end(); c.end();
}
{ // 3 disarm
  const on = await world(); on.beatEvery = 30_000; on.beat(); writeFileSync(on.F.disarm, J({ runId: RID })); const t0 = on.clock;
  const o1 = await runWatchdog(on.L, on.io, { runId: RID, deadlineAt: t0 + 200_000, ...N });
  const off = await world({ cut: false }); off.beatEvery = 30_000; off.beat(); writeFileSync(off.F.disarm, J({ runId: RID }));
  const o2 = await runWatchdog(off.L, off.io, { runId: RID, deadlineAt: off.clock + 200_000, ...N });
  const other = await world({ cut: false }); other.beatEvery = 30_000; other.beat(); writeFileSync(other.F.disarm, J({ runId: OLD })); const t3 = other.clock;
  const o3 = await runWatchdog(other.L, other.io, { runId: RID, deadlineAt: t3 + 200_000, ...N });
  check('3 A WATCHDOG IS NOT TALKED OUT OF RELEASING A CUT THAT IS STILL ON: a disarm file written while the cut is on is not obeyed, and the cut is released at the deadline. With every control already disabled the same file disarms it, and it writes nothing. A disarm file of another run is not this run\'s: the watchdog runs to its deadline',
    on.setup && o1.ended === 'released' && o1.report.at >= t0 + 200_000 && on.cutOff() && off.setup && o2.ended === 'disarmed' && off.writes.length === 0 && o3.ended === 'released' && o3.report.at >= t3 + 200_000, J([o1.ended, o1.report?.why, o2, off.writes, o3.ended]));
  on.end(); off.end(); other.end();
}
{ // 4 a relay that does not answer
  const w = await world(); w.readers[4].deaf = true; const t0 = w.clock;
  const o = await runWatchdog(w.L, w.io, { runId: RID, deadlineAt: t0 + 1000, ...N });
  const five = w.readers.filter((r) => !r.deaf).every((r) => r.ctl.status().control.enabled === false && r.sw.status().control.enabled === false);
  check('4 FIVE OF SIX IS SAID AS FIVE OF SIX: one relay never reads its control again. The three controls are still written disabled and the other five release. The watchdog asks for its whole give-up time, then reports NOT ok, five of six on each control, and names b2-2 for both',
    o.ended === 'released' && o.report.ok === false && o.report.acknowledged.link === 5 && o.report.acknowledged.frame === 5 && o.report.problems.filter((p) => p.includes('b2-2')).length === 2 && o.report.endedAt - o.report.at >= 20_000 && o.report.endedAt - o.report.at < 21_000 && five && controlsDisabled(w.L, w.io), J([o.report.ok, o.report.acknowledged, o.report.problems, o.report.endedAt - o.report.at]));
  w.end();
  // the same with every control ALREADY disabled: the deaf relay's status says "disabled", of an older text
  const v = await world({ cut: false }); v.readers[1].deaf = true;
  const o2 = await runWatchdog(v.L, v.io, { runId: RID, deadlineAt: v.clock + 1000, ...N });
  check('4b AN OLDER "DISABLED" IS NOT AN ACKNOWLEDGEMENT OF THIS WRITE: every control was already disabled and one relay has stopped reading. Its status still says disabled, of the earlier text. The watchdog counts five of six and names b1-2: an acknowledgement is of the text THIS watchdog wrote',
    v.setup && o2.report.ok === false && o2.report.acknowledged.link === 5 && o2.report.acknowledged.frame === 5 && o2.report.problems.filter((p) => p.includes('b1-2')).length === 2, J([o2.report.acknowledged, o2.report.problems]));
  v.end();
}
{ // 5 the manifest
  const none = await world({ manifest: 'none' }), o1 = await runWatchdog(none.L, none.io, { runId: RID, deadlineAt: none.clock + 1000, ...N });
  const other = await world({ manifest: 'other' }), o2 = await runWatchdog(other.L, other.io, { runId: RID, deadlineAt: other.clock + 1000, ...N });
  check('5 IT RELEASES WHATEVER IT FINDS: with no manifest, and with a manifest of another run, the three controls are still written disabled and all six relays release. The report says what was wrong with the manifest and is not ok for that reason alone; six of six still acknowledged',
    none.cutOff() && none.frameOff() && o1.report.ok === false && o1.report.problems.length === 1 && o1.report.problems[0].includes('manifest is missing') && o1.report.acknowledged.link === 6 && other.cutOff() && o2.report.ok === false && o2.report.problems.length === 1 && o2.report.problems[0].includes('another run') && o2.report.acknowledged.frame === 6, J([o1.report.problems, o1.report.acknowledged, o2.report.problems, o2.report.acknowledged]));
  none.end(); other.end();
}
{ // 6 what "disabled" means, and the numbers
  const w = await world({ cut: false });
  const all = controlsDisabled(w.L, w.io); unlinkSync(w.L.faultControl); const gone = controlsDisabled(w.L, w.io); writeFileSync(w.L.faultControl, 'not json'); const junk = controlsDisabled(w.L, w.io);
  writeFileSync(w.L.faultControl, J({ enabled: false })); writeFileSync(w.L.linkControl('B'), J({ enabled: true, cutNodes: [] })); const oneOn = controlsDisabled(w.L, w.io);
  const need = async (o) => { try { await runWatchdog(w.L, w.io, { runId: RID, deadlineAt: w.clock + 1000, ...N, ...o }); return false; } catch (e) { return String(e.message).includes('not stated') || String(e.message).includes('no run id'); } };
  const refused = [await need({ deadlineAt: undefined }), await need({ heartbeatMaxMs: undefined }), await need({ giveUpMs: 0 }), await need({ runId: '' })];
  check('6 "DISABLED" IS READ, NOT ASSUMED, AND NO NUMBER IS GUESSED: three controls that read disabled are disabled. A frame control that is gone, one that does not parse, and one side\'s link control reading enabled are each NOT disabled, so none of them lets a disarm through. A watchdog with no deadline, no heartbeat limit, no give-up time or no run id is not started, and writes nothing',
    w.setup && all === true && gone === false && junk === false && oneOn === false && refused.every((x) => x === true) && w.writes.length === 0, J([all, gone, junk, oneOn, refused, w.writes]));
  w.end();
}
console.log(`\ntest-release-watchdog: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
