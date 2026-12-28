// two-roots-measure / test-gateway-wiring.mjs
// The gateway monitor wired to its two readers: the release watchdog and the drivers' enable gate. A REAL temp directory, six real
// control readers, a manual clock; the monitor's bursts are fakes. It also MEASURES, on that clock, how long a cut stays up after
// a lost ping under each of the two designs the reviewers answered differently (Aster 6e667caa, Orion 8cbb8a12).
import { mkdtempSync, rmSync, readFileSync, writeFileSync, existsSync, utimesSync, unlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { layout, relayEnv, writeManifest, makeDrivers } from './run-files.mjs';
import { createFaultSwitch } from './fault-switch.mjs';
import { createLinkCutControl } from './link-cut-control.mjs';
import { runWatchdog, decide, releaseVerified, watchdogFiles } from './release-watchdog.mjs';
import { makeGatewayMonitor, gatewayStatus, gatewayStop } from './gateway-monitor.mjs';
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
const N = { heartbeatMaxMs: 90_000, giveUpMs: 30_000 }, MAX = 30_000;
// a world with a controller that beats every 10 s and a gateway monitor that completes one 3 s burst every 8 s; `lossAt` (ms after start) makes the first burst finishing at or after it lose a ping
const gworld = async ({ lossAt = Infinity, stallAt = Infinity, monitor = true } = {}) => { const w = await world(); w.t0 = w.clock; w.beatEvery = 10_000; w.beat();
  w.lossPublishedAt = null; let nextBurst = w.clock, busyUntil = null;
  w.mon = makeGatewayMonitor({ L: w.L, runId: RID, io: { read: (p) => readFileSync(p, 'utf8'), writeAtomic: (p, t) => { writeFileSync(p + '.tmp', t); writeFileSync(p, t); }, now: () => w.clock }, ping: async (n) => ({ sent: n, received: w.clock - w.t0 >= lossAt ? n - 1 : n }) });
  const base = w.io.sleep;
  w.io.sleep = async (ms) => { await base(ms); if (!monitor || w.clock - w.t0 >= stallAt || w.mon.stopped()) return; if (busyUntil === null && w.clock >= nextBurst) busyUntil = w.clock + 3000;
    if (busyUntil !== null && w.clock >= busyUntil) { busyUntil = null; nextBurst = w.clock + 5000; const s = await w.mon.observe(); if (s && !s.ok && w.lossPublishedAt === null) w.lossPublishedAt = w.clock; } };
  if (monitor) { await w.mon.observe(); nextBurst = w.clock + 5000; }
  return w; };
console.log('test-gateway-wiring: the gateway check, the watchdog and the enable gate (a temp directory, six real control readers, fakes for the pings)');

let delayActing = null, delayStopOnly = null;
{ // 1 the watchdog acts on a lost ping while the controller's heartbeat is fresh
  const quiet = await gworld(); const pq = runWatchdog(quiet.L, quiet.io, { runId: RID, deadlineAt: quiet.clock + 120_000, ...N, gatewayMaxAgeMs: MAX }); const oq = await pq;
  const w = await gworld({ lossAt: 40_000 }); const o = await runWatchdog(w.L, w.io, { runId: RID, deadlineAt: w.clock + 1_140_000, ...N, gatewayMaxAgeMs: MAX });
  delayActing = o.report ? o.report.endedAt - w.lossPublishedAt : null;
  // a loss 12 s in, well inside the 30 s a FIRST observation is allowed: one good burst had been seen, so this is a failure and not "nothing yet"
  const early = await gworld({ lossAt: 12_000 }); const oe = await runWatchdog(early.L, early.io, { runId: RID, deadlineAt: early.clock + 1_140_000, ...N, gatewayMaxAgeMs: MAX }); const earlyAt = oe.report.at - early.t0;
  check('1 A LOST PING RELEASES THE CUT THOUGH THE CONTROLLER IS ALIVE: with ten of ten at every burst the watchdog releases nothing until its deadline, 120 s in. With one ping lost in a burst 40 s in, and the heartbeat still fresh, the watchdog latches and releases, says the gateway check is why, and the release is verified by all six relays. Measured on the fake clock from the publication of the failed burst to the verified release: at most 3 s. A loss 12 s in, after one good burst, is acted on at once and does not wait out the 30 s a first observation is allowed',
    oq.ended === 'released' && /deadline/.test(oq.report.why) && oq.report.at - quiet.t0 >= 120_000 && o.ended === 'released' && /gateway/.test(o.report.why) && o.report.ok === true && w.cutOff() && w.frameOff() && w.lossPublishedAt !== null && delayActing >= 0 && delayActing <= 3000 && existsSync(watchdogFiles(w.L).released) && /gateway/.test(oe.report.why) && earlyAt < 30_000,
    J([oq.ended, oq.report?.why, o.ended, o.report?.why, o.report?.ok, delayActing, oe.report?.why, earlyAt]));
  quiet.end(); w.end(); early.end();
}
{ // 2 the other design: the watchdog does not read the gateway; only the controller's stop check does, and the controller is inside a 60 s call
  const w = await gworld({ lossAt: 40_000 }); let ended = null; const p = runWatchdog(w.L, w.io, { runId: RID, deadlineAt: w.clock + 1_140_000, ...N }).then((o) => { ended = o; });
  const stop = gatewayStop(w.L, w.io, { runId: RID, maxAgeMs: MAX });
  // the controller entered a call 1 s before the loss was published and is blocked for its full 60 s; it asks its stop check when the call returns, then cleans up
  while (w.lossPublishedAt === null) await w.io.sleep(1000);
  const lossAt = w.lossPublishedAt, callReturnsAt = lossAt - 1000 + 60_000; let cutUpAtReturn = null, stopSaid = null;
  while (w.clock < callReturnsAt) await w.io.sleep(1000);
  cutUpAtReturn = w.cutOn(); stopSaid = stop();
  const r1 = await w.d.linkRelease(), r2 = await w.d.clearControl(); const releasedAt = w.clock; delayStopOnly = releasedAt - lossAt;
  writeFileSync(watchdogFiles(w.L).disarm, J({ runId: RID })); while (ended === null) await w.io.sleep(1000); await p;
  check('2 WITH ONLY THE STOP CHECK ACTING, A BLOCKED CONTROLLER LEAVES THE CUT UP FOR THE REST OF ITS CALL: the same lost ping, a watchdog that reads heartbeat and deadline only, and a controller that entered a 60 s call one second before the loss was published. The watchdog does nothing: the heartbeat is fresh. The cut is still on when the call returns 59 s later; the stop check then says stop, naming the gateway, and the clean-up releases. Measured from the publication of the failed burst to the release: at least 59 s',
    cutUpAtReturn === true && typeof stopSaid === 'string' && /gateway/.test(stopSaid) && r1.acknowledged === true && r2.acknowledged === true && delayStopOnly >= 59_000 && ended?.ended === 'disarmed' && !existsSync(watchdogFiles(w.L).released),
    J([cutUpAtReturn, stopSaid, delayStopOnly, ended?.ended]));
  w.end();
}
{ // 3 a stalled monitor, and no monitor at all
  const stalled = await gworld({ stallAt: 20_000 }); const os = await runWatchdog(stalled.L, stalled.io, { runId: RID, deadlineAt: stalled.clock + 1_140_000, ...N, gatewayMaxAgeMs: MAX });
  const none = await gworld({ monitor: false }); const on = await runWatchdog(none.L, none.io, { runId: RID, deadlineAt: none.clock + 1_140_000, ...N, gatewayMaxAgeMs: MAX });
  const sAt = os.report.at - stalled.t0, nAt = on.report.at - none.t0;
  check('3 UNKNOWN IS A RELEASE TOO, AFTER THE AGE LIMIT AND NOT BEFORE: a monitor that stops publishing 20 s in is released on when its last completed burst is more than 30 s old, and not sooner. With NO gateway status ever written, the watchdog waits the 30 s a first observation may take and then releases, saying none was written',
    os.ended === 'released' && /gateway/.test(os.report.why) && /old/.test(os.report.why) && sAt > 30_000 && sAt <= 60_000 && stalled.cutOff() && on.ended === 'released' && /no gateway status/.test(on.report.why) && nAt >= 30_000 && nAt <= 32_000,
    J([os.report?.why, sAt, on.report?.why, nAt]));
  stalled.end(); none.end();
}
{ // 4 the enable gate
  const w = await world({ cut: false }); const mk = (opt) => makeDrivers(w.L, w.io, { runId: RID, roster, ...opt });
  const mon = makeGatewayMonitor({ L: w.L, runId: RID, io: { read: (p) => readFileSync(p, 'utf8'), writeAtomic: (p, t) => writeFileSync(p, t), now: () => w.clock }, ping: async (n) => ({ sent: n, received: w.loss ? n - 1 : n }) });
  const gated = mk({ gatewayMaxAgeMs: MAX }), before = await gated.linkCut({}, tok); let setBefore = null; try { await gated.setControl({ dropPct: 0 }, tok); setBefore = 'wrote'; } catch (e) { setBefore = String(e.message); }
  await mon.observe(); decide(w.L, w.io, { runId: RID, armedAt: w.clock, deadlineAt: w.clock + 1_000_000, heartbeatMaxMs: 90_000, beat: { key: null, seenAt: w.clock }, gateway: { maxAgeMs: MAX, mem: { seq: null, finishedAt: null }, seenOk: false } });   // a watchdog looks once and says it saw a good check
  const fresh = await gated.linkCut({}, tok); const onNow = w.cutOn(); await gated.linkRelease();
  w.clock += 31_000; const stale = await gated.linkCut({}, tok);
  await mon.observe(); w.loss = true; await mon.observe(); w.loss = false; await mon.observe(); const afterLoss = await gated.linkCut({}, tok), rel = await gated.linkRelease();
  const ungated = await mk({}).linkCut({}, tok); await mk({}).linkRelease();
  check('4 NO ENABLE WITHOUT A FRESH TEN OF TEN OF THIS RUN: drivers told the gateway\'s age limit refuse the cut and the frame control while no status exists. After one good burst the cut is written and six relays apply it. 31 s later, with no new burst, a cut is refused as too old. After a lossy burst followed by a good one it is still refused: the first failure stays. The release is written and acknowledged all the same. Drivers NOT told a limit are unchanged',
    before.acknowledged === false && /gateway/.test(String(before.problem)) && /gateway/.test(setBefore) && fresh.acknowledged === true && onNow === true && stale.acknowledged === false && /old/.test(String(stale.problem)) && afterLoss.acknowledged === false && /burst 3/.test(String(afterLoss.problem)) && rel.acknowledged === true && ungated.acknowledged === true,
    J([before, setBefore, fresh.acknowledged, stale, afterLoss, rel.acknowledged, ungated.acknowledged]));
  w.end();
}
{ // 5 shutdown: the monitor outlives the cut
  const w = await gworld(); const early = w.mon.stop(() => releaseVerified(w.L, w.io, RID)); await w.d.linkRelease(); await w.d.clearControl(); const late = w.mon.stop(() => releaseVerified(w.L, w.io, RID));
  check('5 THE MONITOR IS NOT STOPPED WHILE THE CUT IS UP: asked to stop with the cut on, it refuses and goes on. After both controls are written disabled and all six relays have said so, it stops', early.stopped === false && late.stopped === true && w.mon.stopped() === true, J([early, late]));
  w.end();
}
{ // 6 no enable until the WATCHDOG has seen a good observation (revision 26; Aster f757cd2f)
  const w = await world({ cut: false }); const gated = makeDrivers(w.L, w.io, { runId: RID, roster, gatewayMaxAgeMs: MAX });
  const mon = makeGatewayMonitor({ L: w.L, runId: RID, io: { read: (p) => readFileSync(p, 'utf8'), writeAtomic: (p, t) => writeFileSync(p, t), now: () => w.clock }, ping: async (n) => ({ sent: n, received: n }) });
  await mon.observe(); const unseen = await gated.linkCut({}, tok);                    // a fresh ten of ten exists, and no watchdog has looked at it
  const gw = { maxAgeMs: MAX, mem: { seq: null, finishedAt: null }, seenOk: false }, beat = { key: null, seenAt: w.clock };
  decide(w.L, w.io, { runId: RID, armedAt: w.clock, deadlineAt: w.clock + 1_000_000, heartbeatMaxMs: 90_000, beat, gateway: gw });
  const seen = await gated.linkCut({}, tok); const on = w.cutOn(); await gated.linkRelease();
  // the marker of ANOTHER run's watchdog does not count
  writeFileSync(watchdogFiles(w.L).gatewaySeen, J({ runId: OLD, seq: 1, at: w.clock })); const otherRun = await gated.linkCut({}, tok);
  // a marker of THIS run with a sequence number no watchdog can have seen (revision 27; Aster 51e48155): 0, -1, and one ahead of the observation
  const bad = {}; for (const q of [0, -1, 2, 1.5]) { writeFileSync(watchdogFiles(w.L).gatewaySeen, J({ runId: RID, seq: q, at: w.clock })); bad[q] = await gated.linkCut({}, tok); }
  writeFileSync(watchdogFiles(w.L).gatewaySeen, J({ runId: RID, seq: 1, at: w.clock })); const good = await gated.linkCut({}, tok), relAfter = await gated.linkRelease();
  await mon.observe(); writeFileSync(watchdogFiles(w.L).gatewaySeen, J({ runId: RID, seq: 1.5, at: w.clock })); const half = await gated.linkCut({}, tok);   // observation 2 on disk: 1.5 lies between 1 and 2 and is no sequence number
  check('6 THE WATCHDOG MUST HAVE SEEN A GOOD CHECK BEFORE ANYTHING IS ENABLED: with a fresh ten of ten on disk and no watchdog having read it, the cut is refused, saying the watchdog has not seen one. After one look by a watchdog that reads the gateway, the same cut is written and applied by six relays. A marker left by another run\'s watchdog does not count, nor one of this run whose sequence number is 0, negative, not whole, or ahead of the observation on disk; the same marker at 1 lets the cut through, and the release is written whatever the marker says. So the allowance the watchdog gives a first observation is over before any cut can be live',
    unseen.acknowledged === false && /watchdog has not/.test(String(unseen.problem)) && gw.seenOk === true && seen.acknowledged === true && on === true && otherRun.acknowledged === false && /watchdog has not/.test(String(otherRun.problem)) && [0, -1, 2, 1.5].every((q) => bad[q].acknowledged === false && /watchdog has not/.test(String(bad[q].problem))) && good.acknowledged === true && relAfter.acknowledged === true && half.acknowledged === false, J([unseen, gw.seenOk, seen.acknowledged, on, otherRun, bad, good.acknowledged, relAfter.acknowledged]));
  w.end();
}
console.log(`\n    measured on the fake clock, from the publication of a failed burst to the release: watchdog acting ${delayActing} ms; stop check only, controller 1 s into a 60 s call ${delayStopOnly} ms`);
console.log(`\ntest-gateway-wiring: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
