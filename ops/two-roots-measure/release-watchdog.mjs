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
// the give-up time. The sheet states 45 minutes for the restart watchdog and
// nothing for this one.
// =====================================================================
import { createHash } from 'node:crypto';

const sha = (text) => createHash('sha256').update(text).digest('hex');
const SIDES = ['A', 'B'];
export const watchdogFiles = (L) => ({ heartbeat: `${L.dir}/controller-heartbeat.json`, disarm: `${L.dir}/watchdog-disarm.json`, report: `${L.dir}/watchdog-release.json`, armed: `${L.dir}/release-watchdog.json` });
const readJson = (io, p) => { try { return JSON.parse(io.read(p)); } catch { return null; } };

/** Are all three controls disabled right now? A file that is missing or does not parse is NOT disabled: nobody can say what a relay last read. */
export function controlsDisabled(L, io) {
  const off = (p) => readJson(io, p)?.enabled === false;
  return SIDES.every((s) => off(L.linkControl(s))) && off(L.faultControl);
}

/** One look. Returns { act: 'wait' | 'release' | 'disarmed', why }. */
export function decide(L, io, { runId, armedAt, deadlineAt, heartbeatMaxMs }) {
  const F = watchdogFiles(L), t = io.now();
  const dis = readJson(io, F.disarm);
  if (dis && dis.runId === runId) { if (controlsDisabled(L, io)) return { act: 'disarmed', why: 'disarmed with every control already disabled' }; }
  if (t >= deadlineAt) return { act: 'release', why: 'the deadline has passed' };
  const hb = readJson(io, F.heartbeat), last = hb && hb.runId === runId && Number.isFinite(hb.at) ? hb.at : null;
  if (last === null) return t - armedAt > heartbeatMaxMs ? { act: 'release', why: 'no heartbeat of this run was ever written' } : { act: 'wait', why: 'no heartbeat yet' };
  if (t - last > heartbeatMaxMs) return { act: 'release', why: `the controller's heartbeat is ${t - last} ms old` };
  return { act: 'wait', why: 'heartbeat fresh' };
}

/** Write the three controls DISABLED and ask until six of six acknowledge both, or giveUpMs passes. Returns the report it also writes. */
export async function releaseAll(L, io, { runId, why, giveUpMs, pollMs = 250 }) {
  const F = watchdogFiles(L), at = io.now(), problems = [], man = readJson(io, L.manifest);
  if (!man) problems.push('the manifest is missing or does not parse'); else if (man.runId !== runId) problems.push('the manifest is of another run');
  const sideOf = (slot) => man?.slots?.[slot]?.side ?? null, digests = { link: {}, fault: null };
  for (const side of SIDES) { const text = JSON.stringify({ enabled: false, cutNodes: [], runId, by: 'release-watchdog', why, at }); try { io.write(L.linkControl(side), text); digests.link[side] = sha(text); } catch (e) { problems.push(`the link control of side ${side} could not be written (${String(e?.code || e?.message || e)})`); } }
  { const text = JSON.stringify({ enabled: false, runId, by: 'release-watchdog', why, at }); try { io.write(L.faultControl, text); digests.fault = sha(text); } catch (e) { problems.push(`the frame control could not be written (${String(e?.code || e?.message || e)})`); } }
  const ack = (st, digest) => { const c = st?.control; return !!c && digest !== null && digest !== undefined && c.read === 'valid' && c.enabled === false && c.digest === digest; };
  let lackLink = [], lackFault = [];
  for (;;) {
    lackLink = L.slots.filter((s) => { const side = sideOf(s); return side === null ? !SIDES.some((x) => ack(readJson(io, L.linkStatus(s)), digests.link[x])) : !ack(readJson(io, L.linkStatus(s)), digests.link[side]); });
    lackFault = L.slots.filter((s) => !ack(readJson(io, L.faultStatus(s)), digests.fault));
    if ((!lackLink.length && !lackFault.length) || io.now() - at >= giveUpMs) break;
    await io.sleep(pollMs);
  }
  for (const s of lackLink) problems.push(`${s} did not report reading the disabled link control`);
  for (const s of lackFault) problems.push(`${s} did not report reading the disabled frame control`);
  const report = { runId, by: 'release-watchdog', why, at, endedAt: io.now(), written: { linkA: digests.link.A !== undefined, linkB: digests.link.B !== undefined, frame: digests.fault !== null }, acknowledged: { link: L.slots.length - lackLink.length, frame: L.slots.length - lackFault.length, of: L.slots.length }, ok: problems.length === 0, problems };
  try { io.write(F.report, JSON.stringify(report)); } catch { /* the report is evidence; the release is the work */ }
  return report;
}

/** The loop. Ends as { ended: 'disarmed' } or { ended: 'released', report }. All three numbers must be given. */
export async function runWatchdog(L, io, { runId, deadlineAt, heartbeatMaxMs, giveUpMs, pollMs = 1000 }) {
  if (typeof runId !== 'string' || !runId) throw new Error('release-watchdog: no run id');
  for (const [k, v] of Object.entries({ deadlineAt, heartbeatMaxMs, giveUpMs })) if (!Number.isFinite(v) || v <= 0) throw new Error(`release-watchdog: ${k} is not stated`);
  const armedAt = io.now();
  for (;;) {
    const d = decide(L, io, { runId, armedAt, deadlineAt, heartbeatMaxMs });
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
  const L = layout(dir, slots.split(',')), io = { read: (p) => fs.readFileSync(p, 'utf8'), write: (p, t) => fs.writeFileSync(p, t), now: () => Date.now(), sleep: (ms) => new Promise((r) => setTimeout(r, ms)) };
  let start = null; try { start = execFileSync('ps', ['-o', 'lstart=', '-p', String(process.pid)], { encoding: 'utf8' }).trim() || null; } catch { start = null; }
  io.write(watchdogFiles(L).armed, JSON.stringify({ pid: process.pid, start, runId, armedAt: Date.now(), deadlineAt: Date.now() + Number(dl) * 1000, heartbeatMaxMs: Number(hb) * 1000 }));
  const out = await runWatchdog(L, io, { runId, deadlineAt: Date.now() + Number(dl) * 1000, heartbeatMaxMs: Number(hb) * 1000, giveUpMs: Number(gu) * 1000 });
  console.log(JSON.stringify(out.ended === 'released' ? { ended: out.ended, why: out.report.why, ok: out.report.ok, problems: out.report.problems } : out));
  process.exit(out.ended === 'released' && out.report.ok !== true ? 1 : 0);
}
