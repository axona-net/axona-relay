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
    // afterRefresh runs once, only after the watchdog itself has written and the relays have read it
    sleep: async (ms) => { w.clock += ms; for (const r of w.readers) if (!r.deaf) { r.ctl.refresh(); r.sw.refresh(); } if (w.afterRefresh && w.writes.includes('fault-control.json')) { const f = w.afterRefresh; w.afterRefresh = null; f(); } if (w.beatEvery !== null && w.clock - (w.lastBeat ?? -Infinity) >= w.beatEvery) w.beat(); } };
  w.beat = (runId = RID) => { w.lastBeat = w.clock; writeFileSync(F.heartbeat, J({ runId, at: w.clock })); };
  w.readers = SLOTS.map((slot) => { const side = roster.find((r) => r.name === slot).side, env = relayEnv(L, slot, { runId: RID, build: 'abc', side }), r = { slot, side, deaf: false };
    r.ctl = createLinkCutControl({ controlPath: env.TWO_ROOTS_LINK_CONTROL, logPath: null, now: () => w.clock, onControl: (a) => writeFileSync(env.TWO_ROOTS_LINK_STATUS, J({ installed: true, slot, runId: RID, build: 'abc', pid: 100 + SLOTS.indexOf(slot), startedAt: 'S' + SLOTS.indexOf(slot), controlAck: true, ...a })) });
    r.sw = createFaultSwitch({ controlPath: env.TWO_ROOTS_FAULT_CONTROL, logPath: env.TWO_ROOTS_FAULT_LOG, now: () => w.clock, onControl: (a) => writeFileSync(env.TWO_ROOTS_FAULT_STATUS, J({ installed: true, slot, runId: RID, build: 'abc', pid: 100 + SLOTS.indexOf(slot), startedAt: 'S' + SLOTS.indexOf(slot), controlAck: true, ...a })) }); return r; });
  if (manifest !== 'none') writeManifest(L, w.io, { runId: manifest === 'other' ? OLD : RID, build: 'abc', slots: Object.fromEntries(SLOTS.map((n, i) => [n, { pid: 100 + i, start: 'S' + i, side: roster[i].side }])) });
  const d = makeDrivers(L, w.io, { runId: RID, roster }); w.d = d;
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
  const armedAt = w.clock, deadlineAt = w.clock + 1_800_000, beat = { key: null, seenAt: armedAt }; let waits = 0, other = 0;
  for (let i = 0; i < 600; i++) { await w.io.sleep(1000); const d = decide(w.L, w.io, { runId: RID, armedAt, deadlineAt, heartbeatMaxMs: N.heartbeatMaxMs, beat }); if (d.act === 'wait') waits++; else other++; }
  const quiet = { settled: other > 0, writes: w.writes.length, cutOn: w.cutOn(), waits };
  w.beatEvery = null; const died = w.lastBeat;                                         // the controller dies: this was its last heartbeat
  const p = runWatchdog(w.L, w.io, { runId: RID, deadlineAt, ...N });
  const out = await p, rep = out.report;
  check('1 A LIVING CONTROLLER IS LEFT ALONE, A DEAD ONE IS RELEASED: with a heartbeat every 60 s the watchdog writes nothing for ten minutes and the cut stays on. The heartbeat stops. Once it is more than 150 s old the watchdog writes the two link controls and the frame control DISABLED; all six relays release their cut and their frame control and say so; the report is ok, six of six on both',
    w.setup && quiet.settled === false && quiet.writes === 0 && quiet.cutOn === true && out.ended === 'released' && rep.why.includes('heartbeat') && quiet.waits === 600 && rep.at - died >= 150_000 && rep.at - died <= 152_000 && w.cutOff() && w.frameOff() && controlsDisabled(w.L, w.io) && rep.ok === true && rep.acknowledged.link === 6 && rep.acknowledged.frame === 6 && J(w.writes.filter((x) => x.includes('control')).sort()) === J(['fault-control.json', 'link-control-A.json', 'link-control-B.json']) && JSON.parse(readFileSync(w.F.report, 'utf8')).ok === true,
    J([w.setup, quiet, out.ended, rep && [rep.why, rep.at - died, rep.acknowledged, rep.problems], w.writes]));
  w.end();
}
{ // 2 the deadline, and a heartbeat that never came
  const a = await world(); a.beatEvery = 30_000; a.beat(); const t0 = a.clock;
  const oa = await runWatchdog(a.L, a.io, { runId: RID, deadlineAt: t0 + 300_000, ...N });
  const b = await world(); const tb = b.clock; const ob = await runWatchdog(b.L, b.io, { runId: RID, deadlineAt: tb + 1_800_000, ...N });
  const c = await world(); c.beatEvery = 30_000; c.beat(OLD); const origBeat = c.beat; c.beat = () => origBeat(OLD); const tc = c.clock; const oc = await runWatchdog(c.L, c.io, { runId: RID, deadlineAt: tc + 1_800_000, ...N });
  check('2 THE DEADLINE IS THE DEADLINE, AND A HEARTBEAT THAT NEVER CAME IS A DEAD CONTROLLER: with a heartbeat still fresh the watchdog releases when the deadline passes, not before. With no heartbeat ever written it releases once it has been armed for the heartbeat limit. A heartbeat of ANOTHER run does not count as this run\'s',
    oa.ended === 'released' && oa.report.why.includes('deadline') && oa.report.at >= t0 + 300_000 && oa.report.at < t0 + 302_000 && a.cutOff() && ob.report.why.includes('no heartbeat') && ob.report.at - tb >= 150_000 && ob.report.at - tb < 153_000 && b.cutOff() && oc.report.why.includes('no heartbeat') && c.cutOff(),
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
  check('5 IT RELEASES WHATEVER IT FINDS, AND COUNTS ONLY WHAT IT CAN BIND: with no manifest, and with a manifest of another run, the three controls are still written disabled and all six relays DO release. But with no roster of this run no acknowledgement can be bound to a slot: the report counts none of six, says what was wrong with the manifest, and is not ok',
    none.cutOff() && none.frameOff() && controlsDisabled(none.L, none.io) && o1.report.ok === false && o1.report.problems.some((p) => p.includes('manifest is missing')) && o1.report.problems.some((p) => p.includes('none is counted')) && o1.report.acknowledged.link === 0 && o1.report.acknowledged.frame === 0
    && other.cutOff() && other.frameOff() && o2.report.ok === false && o2.report.problems.some((p) => p.includes('another run')) && o2.report.acknowledged.link === 0, J([o1.report.problems, o1.report.acknowledged, o2.report.problems, o2.report.acknowledged]));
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
{ // 7 a disarm needs the relays' word, not the files' (Aster ea170ced, 1)
  const w = await world();                                                  // the cut and the frame control are ON at six relays
  for (const p of [w.L.linkControl('A'), w.L.linkControl('B')]) writeFileSync(p, J({ enabled: false, cutNodes: [], runId: RID }));
  writeFileSync(w.L.faultControl, J({ enabled: false, runId: RID })); writeFileSync(w.F.disarm, J({ runId: RID }));
  const stillOn = w.cutOn();                                                // no relay has read anything: all six still report the cut
  const d = decide(w.L, w.io, { runId: RID, armedAt: w.clock, deadlineAt: w.clock + 600_000, heartbeatMaxMs: N.heartbeatMaxMs, beat: { key: null, seenAt: w.clock } });
  check('7 THREE FILES THAT SAY DISABLED ARE NOT A RELEASE: the cut and the frame control are on at six relays. The three control files are rewritten disabled, with a disarm file, and no relay has read them yet: all six still report the cut. The watchdog is NOT disarmed',
    w.setup && stillOn === true && d.act !== 'disarmed', J([stillOn, d]));
  w.end();
}
{ // 8 a late write from the controller, after the acknowledgements (finding 2)
  const w = await world(); const t0 = w.clock;
  w.afterRefresh = () => { w.io.write(w.L.linkControl('A'), J({ enabled: true, cutNodes: roster.filter((r) => r.side === 'B').map((r) => r.id), runId: RID })); };   // side A is cut again on disk, after all six acknowledged
  const o = await runWatchdog(w.L, w.io, { runId: RID, deadlineAt: t0 + 1000, ...N });
  await w.io.sleep(1000);                                                   // the relays' next look at their files
  check('8 A WRITE THAT LANDS AFTER THE ACKNOWLEDGEMENTS DOES NOT LEAVE A CUT BEHIND A GOOD REPORT: all six relays acknowledge the disabled controls, and then the old writer puts an ENABLED control for side A on disk. The watchdog does not report ok over it: when it ends, the three files on disk read disabled, and so do the relays at their next look',
    o.ended === 'released' && (o.report.ok === false || (controlsDisabled(w.L, w.io) && w.cutOff())), J([o.report.ok, o.report.acknowledged, controlsDisabled(w.L, w.io), w.cutOff()]));
  // and the writer itself: once the watchdog has released, the run's own drivers write no enabled control
  const before = await (await world({ cut: false })).d.released(), latched = await w.d.released();
  const cutAgain = await w.d.linkCut({}, tok); let frameAgain = 'wrote'; try { await w.d.setControl({ dropPct: 0, delayMs: 0, topics: ['aaaaaaaaaaaa'] }, tok); } catch (e) { frameAgain = String(e.message); }
  await w.io.sleep(1000);
  check('8b AFTER A RELEASE THE RUN\'S OWN DRIVERS CUT NOTHING, AND SAY WHY: the latch driver reads false on a run no watchdog has released, and the watchdog\'s own reason once it has. A link cut asked after the watchdog released is refused and writes nothing; so is a frame control. The relays still read disabled',
    before === false && /deadline/.test(String(latched?.why)) && cutAgain.acknowledged === false && /watchdog/.test(String(cutAgain.problem)) && /watchdog/.test(frameAgain) && controlsDisabled(w.L, w.io) && w.cutOff() && w.frameOff(), J([cutAgain, frameAgain, controlsDisabled(w.L, w.io)]));
  w.end();
}
{ // 9 who acknowledged (finding 2, the controls)
  const w = await world(); w.readers[5].deaf = true;
  const five = layout(w.dir, SLOTS.slice(0, 5));                            // a watchdog told of five slots, the sixth relay deaf
  const o5 = await runWatchdog(five, w.io, { runId: RID, deadlineAt: w.clock + 1000, ...N });
  const v = await world(); v.readers[4].deaf = true;                        // b2-2 never reads again; a status of ANOTHER slot and run, carrying the right digest, is put in its place
  const forge = () => { for (const [st, own] of [[v.L.linkStatus('b2-2'), v.L.linkStatus('b2-1')], [v.L.faultStatus('b2-2'), v.L.faultStatus('b2-1')]]) { const good = JSON.parse(readFileSync(own, 'utf8')); writeFileSync(st, J({ ...good, slot: 'b2-1', runId: OLD })); } };
  v.afterRefresh = forge;
  const of = await runWatchdog(v.L, v.io, { runId: RID, deadlineAt: v.clock + 1000, ...N });
  check('9 SIX ROSTER SLOTS, EACH ITS OWN: a watchdog handed five slots while the manifest names six does not report ok five of five: it still writes every disable, and it reports the slot it was not told of. A status file that names another slot and another run does not count for b2-2 though it carries the right digest: five of six, b2-2 named',
    o5.report.ok === false && o5.report.problems.some((p) => p.includes('handed 5') && p.includes('b2-3')) && o5.report.acknowledged.of === 6 && o5.report.acknowledged.link === 5 && controlsDisabled(w.L, w.io) && of.report.ok === false && of.report.acknowledged.link === 5 && of.report.acknowledged.frame === 5 && of.report.problems.some((p) => p.includes('b2-2')),
    J([[o5.report.ok, o5.report.acknowledged, o5.report.problems], [of.report.ok, of.report.acknowledged, of.report.problems]]));
  w.end(); v.end();
}
{ // 10 the heartbeat is fresh while it CHANGES, on the watchdog's own clock
  const fut = await world(); fut.beat = () => { fut.lastBeat = fut.clock; writeFileSync(fut.F.heartbeat, J({ runId: RID, at: fut.clock + 3_600_000 })); }; fut.beatEvery = 10_000; fut.beat(); const tf = fut.clock;
  const of = await runWatchdog(fut.L, fut.io, { runId: RID, deadlineAt: tf + 1_800_000, ...N });
  const same = await world(); writeFileSync(same.F.heartbeat, J({ runId: RID, at: same.clock, n: 1 })); const ts = same.clock;
  same.beat = () => { same.lastBeat = same.clock; writeFileSync(same.F.heartbeat, J({ runId: RID, at: ts, n: 1 })); }; same.beatEvery = 10_000;   // rewritten every 10 s with the SAME content
  const os = await runWatchdog(same.L, same.io, { runId: RID, deadlineAt: ts + 1_800_000, ...N });
  const slow = await world(); let threw = false; try { await runWatchdog(slow.L, slow.io, { runId: RID, deadlineAt: slow.clock + 1000, ...N, pollMs: 5000 }); } catch (e) { threw = String(e.message).includes('once a second'); }
  check('10 A HEARTBEAT IS FRESH WHILE IT CHANGES: a heartbeat stamped an hour in the future, rewritten every 10 s, is not a heartbeat: the watchdog releases at the heartbeat limit and says why. A heartbeat file rewritten every 10 s with the SAME content is a controller that has stopped: released at the limit. A watchdog told to look less often than once a second is not started. Every release says it closes the measurement',
    of.ended === 'released' && of.report.why.includes('future') && of.report.at - tf >= 150_000 && of.report.at - tf < 153_000 && fut.cutOff() && os.ended === 'released' && os.report.why.includes('not changed') && os.report.at - ts >= 150_000 && os.report.at - ts < 153_000 && threw && of.report.closesMeasurement === true && os.report.closesMeasurement === true,
    J([[of.report.why, of.report.at - tf], [os.report.why, os.report.at - ts], threw]));
  fut.end(); same.end(); slow.end();
}
{ // 11 what binds an acknowledgement, one thing at a time
  // b2-2 never reads again. After the watchdog has written and the other five have read, a status is put in b2-2's place:
  // built from b2-1's (the same side, so the same digest) and made b2-2's own, then spoiled in ONE respect.
  const forged = async (spoil) => { const v = await world(); v.readers[4].deaf = true;
    v.afterRefresh = () => { for (const [mine, donor] of [[v.L.linkStatus('b2-2'), v.L.linkStatus('b2-1')], [v.L.faultStatus('b2-2'), v.L.faultStatus('b2-1')]]) { const g = JSON.parse(readFileSync(donor, 'utf8')); const st = { ...g, slot: 'b2-2', pid: 104, startedAt: 'S4' }; spoil(st); writeFileSync(mine, J(st)); } };
    const o = await runWatchdog(v.L, v.io, { runId: RID, deadlineAt: v.clock + 1000, ...N }); v.end(); return o.report; };
  const own = await forged(() => {});
  const spoils = { 'another slot': (st) => { st.slot = 'b2-1'; }, 'another run': (st) => { st.runId = OLD; }, 'another build': (st) => { st.build = 'zzz'; }, 'another pid': (st) => { st.pid = 999; }, 'another start': (st) => { st.startedAt = 'S9'; },
    'read before the write': (st) => { st.ackAt = st.ackAt - 3_600_000; }, 'another digest': (st) => { st.control = { ...st.control, digest: 'f'.repeat(64) }; }, 'read as enabled': (st) => { st.control = { ...st.control, enabled: true }; }, 'read as invalid': (st) => { st.control = { ...st.control, read: 'invalid' }; } };
  const res = {}; for (const [name, f] of Object.entries(spoils)) res[name] = await forged(f);
  check('11 AN ACKNOWLEDGEMENT IS BOUND IN EVERY RESPECT: a status in b2-2\'s place that is b2-2\'s own in every respect counts, six of six. The same status spoiled in ONE respect does not: naming another slot, another run, another build, another pid, another start time; read an hour before the write; of another digest; read as enabled; read as invalid. Each is five of six with b2-2 named',
    own.ok === true && own.acknowledged.link === 6 && Object.values(res).every((r) => r.ok === false && r.acknowledged.link === 5 && r.acknowledged.frame === 5 && r.problems.filter((p) => p.includes('b2-2')).length === 2), J([own.acknowledged, Object.fromEntries(Object.entries(res).map(([k, r]) => [k, [r.ok, r.acknowledged.link, r.acknowledged.frame]]))]));
}
{ // 12 a disarm needs the files AND both kinds of acknowledgement
  const beat = (w) => ({ runId: RID, armedAt: w.clock, deadlineAt: w.clock + 600_000, heartbeatMaxMs: N.heartbeatMaxMs, beat: { key: null, seenAt: w.clock } });
  const a = await world({ cut: false }); writeFileSync(a.F.disarm, J({ runId: RID }));
  const ok = decide(a.L, a.io, beat(a)).act;
  writeFileSync(a.L.linkControl('B'), J({ enabled: true, cutNodes: roster.filter((r) => r.side === 'A').map((r) => r.id), runId: RID }));   // on disk, not yet read by any relay
  const fileOn = decide(a.L, a.io, beat(a)).act;
  const b = await world({ cut: false }); writeFileSync(b.F.disarm, J({ runId: RID }));
  await b.d.setControl({ dropPct: 0, delayMs: 0, topics: ['aaaaaaaaaaaa'] }, tok);                                       // the frame control ON and acknowledged; the link controls disabled and acknowledged
  const frameOn = decide(b.L, b.io, beat(b)).act;
  writeFileSync(b.L.faultControl, J({ enabled: false, runId: RID }));                                                       // the frame file says disabled; the six relays still report the enabled one
  const frameFileOnly = decide(b.L, b.io, beat(b)).act;
  check('12 A DISARM NEEDS THE THREE FILES AND BOTH KINDS OF ACKNOWLEDGEMENT: with everything disabled and acknowledged the disarm is obeyed. It is refused when one link control on disk reads enabled though no relay has read it yet; when the frame control is on; and when the frame FILE says disabled while the six relays still report the enabled one',
    a.setup && ok === 'disarmed' && fileOn !== 'disarmed' && frameOn !== 'disarmed' && frameFileOnly !== 'disarmed', J([ok, fileOn, frameOn, frameFileOnly]));
  a.end(); b.end();
}
console.log(`\ntest-release-watchdog: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
