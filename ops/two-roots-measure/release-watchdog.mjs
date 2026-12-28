#!/usr/bin/env node
// two-roots-measure / release-watchdog.mjs
// =====================================================================
// THE RELEASE WATCHDOG. Its own process, started before a run, that puts
// both controls back to DISABLED when the controller no longer can:
//   - the run's DEADLINE has passed, or
//   - the controller's HEARTBEAT file has not been rewritten for longer than
//     the limit it was given, or was never written by then.
// It does not restart a relay and does not signal one. It writes three files:
// the link control of side A, of side B, and the frame control, each DISABLED.
// A running relay reads its control file and releases its own cut; that is
// the whole mechanism (link-cut-control.mjs, fault-switch.mjs).
//
// REVISION 2 (Aster ea170ced):
//   - THE LATCH. Before any control it writes `watchdog-released.json`. From
//     then on the run's own drivers refuse to write an enabled control
//     (run-files.mjs). A write that still lands is found: the final check reads
//     the three files AND the six acknowledgements together, and a file that is
//     no longer the text this watchdog wrote is written again.
//   - AN ACKNOWLEDGEMENT IS BOUND. It counts only from a slot of the manifest,
//     in a status file that names THAT slot, this run, the manifest's build and
//     that slot's pid and start, read at or after the write, of the digest
//     written. The slots are the manifest's six, whatever list it was handed.
//   - A DISARM needs the relays' word: the three files disabled AND every slot's
//     bound acknowledgement of those very files.
//   - TIME is its own monotonic clock. The heartbeat is fresh while its content
//     CHANGES; a heartbeat stamped in the future is not one. The deadline is
//     the controller's start plus the run's expiry, taken once at arming.
//   - ITS INTERVENTION CLOSES THE MEASUREMENT, released or not.
//
// IT RELEASES WHATEVER IT FINDS. Disabled is the safe state, so a manifest of
// another run, or no manifest, does not stop the write; it is reported.
// AN ACKNOWLEDGEMENT is a relay's status file naming the digest of the text
// this watchdog wrote, read valid and disabled. It keeps writing nothing new
// and keeps ASKING until six of six acknowledge both controls or its give-up
// time passes, then writes what it saw to `watchdog-release.json` and ends.
//
// DISARM is a file, `watchdog-disarm.json` { runId }. It is obeyed ONLY when
// both link controls and the frame control already read disabled: a watchdog
// is never talked out of releasing a cut that is still on.
//
// NUMBERS IT IS GIVEN, AND GUESSES NONE: the deadline, the heartbeat limit,
// the give-up time. TRIAL VALUES from the reviewers: expiry at the
// controller's start + 1,140 s, 30 s for the verified release, a heartbeat age
// of 90 s, a beat every 10 s, a look at most every second.
// =====================================================================
import { createHash } from 'node:crypto';
import { releasedMarker } from './run-files.mjs';
import { readGateway } from './gateway-monitor.mjs';

const sha = (text) => createHash('sha256').update(text).digest('hex');
const SIDES = ['A', 'B'];
export const watchdogFiles = (L) => ({ gatewaySeen: `${L.dir}/watchdog-gateway-seen.json`, heartbeat: `${L.dir}/controller-heartbeat.json`, disarm: `${L.dir}/watchdog-disarm.json`, report: `${L.dir}/watchdog-release.json`, armed: `${L.dir}/release-watchdog.json`, released: releasedMarker(L) });
const readJson = (io, p) => { try { return JSON.parse(io.read(p)); } catch { return null; } };
const readText = (io, p) => { try { return io.read(p); } catch { return null; } };

/** Do all three control FILES read disabled right now? A file that is missing or does not parse is NOT disabled. This says nothing of the relays. */
export function controlsDisabled(L, io) {
  const off = (p) => readJson(io, p)?.enabled === false;
  return SIDES.every((s) => off(L.linkControl(s))) && off(L.faultControl);
}

/** The manifest of THIS run, or null with the reason. Its slots are the roster the watchdog binds to. */
function rosterOf(L, io, runId) {
  const man = readJson(io, L.manifest);
  if (!man) return { man: null, why: 'the manifest is missing or does not parse' };
  if (man.runId !== runId) return { man: null, why: 'the manifest is of another run' };
  const names = Object.keys(man.slots || {});
  if (!names.length || names.some((n) => man.slots[n]?.side !== 'A' && man.slots[n]?.side !== 'B')) return { man: null, why: 'the manifest names no slots with sides' };
  return { man, names, why: null };
}
/** Is `st` slot `s`'s OWN acknowledgement of the control whose digest is `digest`, read at or after `at`? */
function boundAck(st, man, runId, s, digest, at) {
  const c = st?.control, me = man.slots[s];
  return !!c && typeof digest === 'string' && st.slot === s && st.runId === runId && st.build === man.build && st.pid === me.pid && st.startedAt === me.start
    && c.read === 'valid' && c.enabled === false && c.digest === digest && (at === null || st.ackAt >= at);
}
/** Released AND SAID SO: the three files disabled, and every slot of the manifest bound to those very files. */
export function releaseVerified(L, io, runId) {
  if (!controlsDisabled(L, io)) return false;
  const { man, names } = rosterOf(L, io, runId); if (!man) return false;
  const dig = { A: sha(readText(io, L.linkControl('A')) ?? ''), B: sha(readText(io, L.linkControl('B')) ?? ''), f: sha(readText(io, L.faultControl) ?? '') };
  return names.every((s) => boundAck(readJson(io, L.linkStatus(s)), man, runId, s, dig[man.slots[s].side], null) && boundAck(readJson(io, L.faultStatus(s)), man, runId, s, dig.f, null));
}

/**
 * One look. `beat` is the watcher's own memory of the heartbeat: { key, seenAt } on the monotonic clock. Returns { act, why }.
 * A heartbeat is FRESH while its content changes. Its own stamp is read only to refuse one from the future.
 */
export function decide(L, io, { runId, armedAt, deadlineAt, heartbeatMaxMs, beat, gateway = null }) {
  const F = watchdogFiles(L), mono = io.mono ? io.mono() : io.now();
  const dis = readJson(io, F.disarm);
  if (dis && dis.runId === runId && releaseVerified(L, io, runId)) return { act: 'disarmed', why: 'disarmed: every control disabled and acknowledged by every slot' };
  if (mono >= deadlineAt) return { act: 'release', why: 'the deadline has passed' };
  // THE GATEWAY (revision 25), only when the watchdog is told an age limit. A check that failed, or cannot be known,
  // releases while the controller may be blocked in a call. Before the first good observation the monitor is given the
  // age limit to produce one. WHETHER THE WATCHDOG ACTS ON THIS AT ALL is not agreed (Aster yes, Orion no): it is one
  // stated option, `gatewayMaxAgeMs`, and without it the watchdog reads heartbeat and deadline only.
  if (gateway) { const g = readGateway(L, io, { runId, maxAgeMs: gateway.maxAgeMs, mem: gateway.mem });
    // the first good observation is SAID, in a file the drivers' enable gate reads: nothing is enabled before it (revision 26)
    if (g.ok) { if (gateway.seenOk !== true) { try { io.write(F.gatewaySeen, JSON.stringify({ runId, seq: g.seq, at: io.now() })); gateway.seenOk = true; } catch { /* not said: not seen, and the enable gate stays shut */ } } } else if (gateway.seenOk === true || mono - armedAt >= gateway.maxAgeMs) return { act: 'release', why: `the gateway check: ${g.why}` }; }
  const hb = readJson(io, F.heartbeat), mine = hb && hb.runId === runId && Number.isFinite(hb.at), future = mine && hb.at > io.now() + 2000;
  if (mine && !future) { const key = `${hb.n ?? ''}:${hb.at}`; if (beat.key !== key) { beat.key = key; beat.seenAt = mono; } }
  if (beat.key === null || beat.key === undefined) return mono - armedAt >= heartbeatMaxMs ? { act: 'release', why: future ? 'the only heartbeat is stamped in the future' : 'no heartbeat of this run was ever written' } : { act: 'wait', why: 'no heartbeat yet' };
  if (mono - beat.seenAt >= heartbeatMaxMs) return { act: 'release', why: `the controller's heartbeat has not changed for ${mono - beat.seenAt} ms` };
  return { act: 'wait', why: 'heartbeat fresh' };
}

/** Latch the release, write the three controls DISABLED, and ask until every slot's bound acknowledgement and the three files agree, or giveUpMs passes. */
export async function releaseAll(L, io, { runId, why, giveUpMs, pollMs = 250 }) {
  const F = watchdogFiles(L), t0 = io.now(), problems = [], { man, names, why: manWhy } = rosterOf(L, io, runId);
  if (!man) problems.push(manWhy);
  const slots = man ? names : L.slots;
  if (man) { const untold = names.filter((n) => !L.slots.includes(n)), extra = L.slots.filter((n) => !names.includes(n)); if (untold.length || extra.length) problems.push(`the watchdog was handed ${L.slots.length} slots and the manifest names ${names.length}${untold.length ? ` (not handed: ${untold.join(', ')})` : ''}${extra.length ? ` (not in the manifest: ${extra.join(', ')})` : ''}`); }
  // THE LATCH comes first: from this write on, the run's drivers write no enabled control.
  try { io.write(F.released, JSON.stringify({ runId, by: 'release-watchdog', why, at: t0 })); } catch (e) { problems.push(`the release latch could not be written (${String(e?.code || e?.message || e)})`); }
  const wrote = { A: null, B: null, f: null }; let rewrites = 0;
  const put = (key, path, obj) => { const text = JSON.stringify(obj); try { io.write(path, text); wrote[key] = { digest: sha(text), at: io.now() }; return true; } catch (e) { problems.push(`${key === 'f' ? 'the frame control' : `the link control of side ${key}`} could not be written (${String(e?.code || e?.message || e)})`); return false; } };
  const putLink = (side) => put(side, L.linkControl(side), { enabled: false, cutNodes: [], runId, by: 'release-watchdog', why, at: io.now(), n: rewrites });
  const putFrame = () => put('f', L.faultControl, { enabled: false, runId, by: 'release-watchdog', why, at: io.now(), n: rewrites });
  for (const side of SIDES) putLink(side); putFrame();                                   // every disable is attempted, whatever was wrong above
  let lackLink = slots.slice(), lackFault = slots.slice(), filesOk = false;
  for (;;) {
    // the files and the acknowledgements are read TOGETHER: a file that is no longer this watchdog's text is written again
    const cur = { A: readText(io, L.linkControl('A')), B: readText(io, L.linkControl('B')), f: readText(io, L.faultControl) };
    filesOk = true;
    for (const k of ['A', 'B', 'f']) if (wrote[k] === null || cur[k] === null || sha(cur[k]) !== wrote[k].digest) { filesOk = false; rewrites++; if (k === 'f') putFrame(); else putLink(k); }
    if (man) {
      lackLink = slots.filter((s) => { const w = wrote[man.slots[s].side]; return !w || !boundAck(readJson(io, L.linkStatus(s)), man, runId, s, w.digest, w.at); });
      lackFault = slots.filter((s) => !wrote.f || !boundAck(readJson(io, L.faultStatus(s)), man, runId, s, wrote.f.digest, wrote.f.at));
    }
    if ((filesOk && man && !lackLink.length && !lackFault.length) || io.now() - t0 >= giveUpMs) break;
    await io.sleep(pollMs);
  }
  if (!man) problems.push('with no manifest of this run no acknowledgement can be bound to a slot: none is counted');
  else { for (const s of lackLink) problems.push(`${s} did not report reading the disabled link control`); for (const s of lackFault) problems.push(`${s} did not report reading the disabled frame control`); }
  if (!filesOk) problems.push('a control file on disk is not the text this watchdog wrote');
  const report = { runId, by: 'release-watchdog', why, at: t0, endedAt: io.now(), closesMeasurement: true, rewrites, written: { linkA: wrote.A !== null, linkB: wrote.B !== null, frame: wrote.f !== null },
    acknowledged: { link: man ? slots.length - lackLink.length : 0, frame: man ? slots.length - lackFault.length : 0, of: slots.length }, ok: problems.length === 0, problems };
  try { io.write(F.report, JSON.stringify(report)); } catch { /* the report is evidence; the release is the work */ }
  return report;
}

/**
 * The loop. Ends as { ended: 'disarmed' } or { ended: 'released', report }. Every number must be given.
 * deadlineAt is on the wall clock (the controller's start plus the run's expiry); it is turned into monotonic time once, here.
 */
export async function runWatchdog(L, io, { runId, deadlineAt, heartbeatMaxMs, giveUpMs, pollMs = 1000, gatewayMaxAgeMs = undefined }) {
  if (typeof runId !== 'string' || !runId) throw new Error('release-watchdog: no run id');
  for (const [k, v] of Object.entries({ deadlineAt, heartbeatMaxMs, giveUpMs })) if (!Number.isFinite(v) || v <= 0) throw new Error(`release-watchdog: ${k} is not stated`);
  if (!(pollMs > 0 && pollMs <= 1000)) throw new Error('release-watchdog: it must look at least once a second');
  if (gatewayMaxAgeMs !== undefined && !(Number.isFinite(gatewayMaxAgeMs) && gatewayMaxAgeMs > 0)) throw new Error('release-watchdog: the gateway age limit is not a number');
  const gateway = gatewayMaxAgeMs === undefined ? null : { maxAgeMs: gatewayMaxAgeMs, mem: { seq: null, finishedAt: null }, seenOk: false };
  const mono = () => (io.mono ? io.mono() : io.now()), armedAt = mono(), deadlineMono = armedAt + Math.max(0, deadlineAt - io.now()), beat = { key: null, seenAt: armedAt };
  for (;;) {
    const d = decide(L, io, { runId, armedAt, deadlineAt: deadlineMono, heartbeatMaxMs, beat, gateway });
    if (d.act === 'disarmed') return { ended: 'disarmed', why: d.why };
    if (d.act === 'release') return { ended: 'released', report: await releaseAll(L, io, { runId, why: d.why, giveUpMs }) };
    await io.sleep(pollMs);
  }
}

// node release-watchdog.mjs <runDir> <runId> <deadlineSeconds> <heartbeatMaxSeconds> <giveUpSeconds> <slot,slot,...>
if (import.meta.url === `file://${process.argv[1]}`) {
  const [dir, runId, dl, hb, gu, slots] = process.argv.slice(2);
  if (!dir || !runId || !(Number(dl) > 0) || !(Number(hb) > 0) || !(Number(gu) > 0) || !slots) { console.error('usage: release-watchdog.mjs <runDir> <runId> <deadlineSeconds> <heartbeatMaxSeconds> <giveUpSeconds> <slot,slot,...>'); process.exit(2); }
  const fs = await import('node:fs'), { layout } = await import('./run-files.mjs'), { execFileSync } = await import('node:child_process');
  const L = layout(dir, slots.split(',')), io = { read: (p) => fs.readFileSync(p, 'utf8'), write: (p, t) => fs.writeFileSync(p, t), now: () => Date.now(), mono: () => performance.now(), sleep: (ms) => new Promise((r) => setTimeout(r, ms)) };
  let start = null; try { start = execFileSync('ps', ['-o', 'lstart=', '-p', String(process.pid)], { encoding: 'utf8' }).trim() || null; } catch { start = null; }
  io.write(watchdogFiles(L).armed, JSON.stringify({ pid: process.pid, start, runId, armedAt: Date.now(), deadlineAt: Date.now() + Number(dl) * 1000, heartbeatMaxMs: Number(hb) * 1000 }));
  const out = await runWatchdog(L, io, { runId, deadlineAt: Date.now() + Number(dl) * 1000, heartbeatMaxMs: Number(hb) * 1000, giveUpMs: Number(gu) * 1000 });
  console.log(JSON.stringify(out.ended === 'released' ? { ended: out.ended, why: out.report.why, ok: out.report.ok, problems: out.report.problems } : out));
  process.exit(out.ended === 'released' && out.report.ok !== true ? 1 : 0);
}
