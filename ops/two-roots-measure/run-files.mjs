// two-roots-measure / run-files.mjs
// =====================================================================
// TESTNET PIECE (a): the files of ONE run, and the controller's link-cut and
// control drivers over them. Nothing here starts, stops or signals a process.
// Every touch of the disk goes through an `io` handed in ({ read, write,
// remove, exists, now, sleep }), so it is tested on a temp directory and on
// fakes. The relay-side readers of these files are fault-switch.mjs and
// link-cut-control.mjs.
//
// LAYOUT, all under one run directory that this run owns:
//   manifest.json                       { runId, build, slots: { <slot>: { pid, start, side } } }
//   link-control-A.json, -B.json        ONE PER SIDE. The three relays of side A read the A file, which names the
//                                       three node ids of side B, and the reverse. A relay cuts every id its file
//                                       names, and has no notion of sides: one shared file would cut a side from itself.
//   fault-control.json                  ONE file read by all six relays (TWO_ROOTS_FAULT_CONTROL)
//   <slot>.link-status.json             written by that relay's link cut  (TWO_ROOTS_LINK_STATUS)
//   <slot>.fault-status.json            written by that relay's switch    (TWO_ROOTS_FAULT_STATUS)
//   <slot>.fault.jsonl, <slot>.link.jsonl, <slot>.obs.jsonl   that relay's logs
// A node id is never written to the manifest: it lasts one process life and
// is read from the process at preflight.
//
// AN ACKNOWLEDGEMENT is a relay's own status file saying it READ the control
// this module wrote: the same digest, read valid, after the write. Six of six,
// or the answer is { acknowledged: false, problem }.
// A WRITE is committed only if the token still says live() at that moment.
// =====================================================================
import { createHash } from 'node:crypto';
import { readGateway } from './gateway-monitor.mjs';

export const sha = (text) => createHash('sha256').update(text).digest('hex');
// THE RELEASE LATCH (Aster ea170ced). Once the release watchdog has written this file for a run, that run's drivers write no
// ENABLED control again: not a link cut, not a frame control. Disabled writes are always allowed.
export const releasedMarker = (L) => `${L.dir}/watchdog-released.json`;
// ONE READING OF THE MARKER (revision 21; Aster 05380195). Three answers, and only the first lets an enabled control be written:
//   absent      the read failed with ENOENT: there is no such file. Nothing else counts as absence.
//   released    the file parses to a record with a run id: the watchdog's release, with its reason.
//   unreadable  anything else: the read failed another way (an i/o error, no permission, an error with no code), or the text
//               does not parse, or it parses to something that is not a release record. Unknown is not "not released".
export function readLatch(L, io, runId = undefined) {
  let text;
  try { text = io.read(releasedMarker(L)); }
  catch (e) { return e?.code === 'ENOENT' ? { state: 'absent' } : { state: 'unreadable', problem: `the release marker could not be read (${String(e?.code || e?.message || e).slice(0, 60)})` }; }
  let m;
  try { m = JSON.parse(text); } catch { return { state: 'unreadable', problem: 'the release marker could not be read (its text does not parse)' }; }
  if (m === null || typeof m !== 'object' || Array.isArray(m) || typeof m.runId !== 'string') return { state: 'unreadable', problem: 'the release marker could not be read (it is not a release record)' };
  // a marker that is not THIS run's closes the run and lends it no reason (revision 24; Orion 8cbb8a12, Aster 830bcfcd)
  if (m.runId === '') return { state: 'unreadable', problem: 'the release marker could not be read (it names no run)' };
  if (runId !== undefined && m.runId !== runId) return { state: 'unreadable', problem: 'the release marker could not be read as this run\'s (it is of another run)' };
  return { state: 'released', why: typeof m.why === 'string' ? m.why : 'the release watchdog released this run', at: m.at ?? null };
}
const RELEASED = 'the release watchdog has released this run: no enabled control is written';
/** null when an enabled control may be written, else why not. */
const enableRefused = (L, io, runId) => { const l = readLatch(L, io, runId); return l.state === 'absent' ? null : l.state === 'released' ? RELEASED : `${l.problem}: no enabled control is written`; };
export const layout = (dir, slots) => ({ dir, slots: [...slots], manifest: `${dir}/manifest.json`, linkControl: (side) => `${dir}/link-control-${side}.json`, faultControl: `${dir}/fault-control.json`,
  linkStatus: (s) => `${dir}/${s}.link-status.json`, faultStatus: (s) => `${dir}/${s}.fault-status.json`, faultLog: (s) => `${dir}/${s}.fault.jsonl`, linkLog: (s) => `${dir}/${s}.link.jsonl`, obsLog: (s) => `${dir}/${s}.obs.jsonl` });

/** The environment one relay of the run is started with. Names only what these modules read. */
export const relayEnv = (L, slot, { runId, build, side }) => ({ TWO_ROOTS_RUN_ID: runId, TWO_ROOTS_SLOT: slot, TWO_ROOTS_BUILD: build, TWO_ROOTS_LINK_CONTROL: L.linkControl(side), TWO_ROOTS_LINK_STATUS: L.linkStatus(slot), TWO_ROOTS_LINK_LOG: L.linkLog(slot),
  TWO_ROOTS_FAULT_CONTROL: L.faultControl, TWO_ROOTS_FAULT_STATUS: L.faultStatus(slot), TWO_ROOTS_FAULT_LOG: L.faultLog(slot), TWO_ROOTS_OBS_LOG: L.obsLog(slot) });

/** Write the manifest. slots: { name: { pid, start, side } }. Refuses a node id, a missing start, a side that is not A or B, or uneven sides. */
export function writeManifest(L, io, { runId, build, slots }) {
  const problems = [], names = Object.keys(slots || {});
  if (typeof runId !== 'string' || !runId) problems.push('no run id');
  if (typeof build !== 'string' || !build) problems.push('no build');
  if (names.length !== L.slots.length || names.some((n) => !L.slots.includes(n))) problems.push('the slots are not the layout\'s slots');
  for (const n of names) { const s = slots[n]; if (!Number.isInteger(s?.pid) || s.pid <= 0) problems.push(`${n}: no pid`); if (typeof s?.start !== 'string' || !s.start) problems.push(`${n}: no start time`); if (s?.side !== 'A' && s?.side !== 'B') problems.push(`${n}: no side`); if (s && ('nodeId' in s || 'id' in s)) problems.push(`${n}: a node id does not belong in the manifest`); }
  for (const side of ['A', 'B']) if (names.filter((n) => slots[n]?.side === side).length * 2 !== names.length) problems.push(`side ${side} does not hold half the slots`);
  if (new Set(names.map((n) => `${slots[n]?.pid} ${slots[n]?.start}`)).size !== names.length) problems.push('two slots name one process');
  if (problems.length) return { ok: false, problems };
  io.write(L.manifest, JSON.stringify({ runId, build, slots: Object.fromEntries(names.map((n) => [n, { pid: slots[n].pid, start: slots[n].start, side: slots[n].side }])) }));
  return { ok: true, problems: [] };
}
export const readJson = (io, path) => { try { return JSON.parse(io.read(path)); } catch { return null; } };

const SIDES = ['A', 'B'];
/** Poll the six link-status files until each says it read ITS SIDE's control as written (digest, valid, enabled, count) at or after the write. */
async function linkAcked(L, io, { written, runId, sideOf, timeoutMs, pollMs = 250 }) {
  const t0 = io.now(); let lacking = [];
  for (;;) {
    lacking = [];
    for (const s of L.slots) { const st = readJson(io, L.linkStatus(s)), c = st?.control, w = written[sideOf(s)];
      if (!w || !c || c.read !== 'valid' || c.digest !== w.digest || c.path !== L.linkControl(sideOf(s)) || !(st.ackAt >= w.at) || c.enabled !== w.enabled || c.cutNodes !== w.cutNodes || c.runId !== runId || st.slot !== s) lacking.push(s); }
    if (!lacking.length) return { acknowledged: true };
    if (io.now() - t0 >= timeoutMs) return { acknowledged: false, problem: `${lacking.join(', ')} did not report reading this control` };
    await io.sleep(pollMs);
  }
}

/**
 * The controller's link drivers over the run's files. roster: [{ name, id, side }] with full node ids, from preflight.
 * A cut writes, for each side, the node ids of the OTHER side.
 */
export function makeDrivers(L, io, { runId, roster, ackMs = 10_000, pollMs = 250, gatewayMaxAgeMs = undefined }) {
  // NO ENABLE WITHOUT A FRESH TEN OF TEN OF THIS RUN (revision 25; Aster 06a39ae2), when the drivers are told the limit.
  const gwMem = { seq: null, finishedAt: null };
  const gatewayRefused = () => { if (gatewayMaxAgeMs === undefined) return null; const g = readGateway(L, io, { runId, maxAgeMs: gatewayMaxAgeMs, mem: gwMem }); if (!g.ok) return `${g.why}: no enabled control is written`;
    // and the release watchdog must have SEEN a good observation of this run (revision 26; Aster f757cd2f): the allowance it
    // gives a first observation is then over before any cut can be live
    let seen = null; try { seen = JSON.parse(io.read(`${L.dir}/watchdog-gateway-seen.json`)); } catch { seen = null; }
    return seen && seen.runId === runId && Number.isInteger(seen.seq) && seen.seq >= 1 && seen.seq <= g.seq ? null :   // 1 <= seen.seq <= the observation on disk (revision 27; Aster 51e48155)
       'the release watchdog has not seen a good gateway check of this run: no enabled control is written'; };
  const state = { written: null, fault: null };                       // link: per side { digest, at, enabled, cutNodes }; fault: { digest, at, enabled }
  const sideOf = (slot) => roster.find((r) => r.name === slot)?.side ?? null;
  const other = (side) => roster.filter((r) => r.side !== side).map((r) => r.id);
  // BOTH files are written or neither: the token is asked once, immediately before the first write.
  const writeBoth = (mk, tok) => { if (tok && !tok.live()) return null; const out = {}; for (const side of SIDES) { const obj = mk(side), text = JSON.stringify(obj), at = io.now(); io.write(L.linkControl(side), text); out[side] = { digest: sha(text), at, enabled: obj.enabled, cutNodes: obj.enabled ? obj.cutNodes.length : 0 }; } state.written = out; return out; };
  const acked = (written) => linkAcked(L, io, { written, runId, sideOf, timeoutMs: ackMs, pollMs });
  return {
    /** Preflight: a disabled control per side, of this run, carrying a fresh challenge. Returns what preflight is told for each slot. */
    async challenge(nonce) { const w = writeBoth(() => ({ enabled: false, cutNodes: [], runId, challenge: nonce })); const a = await acked(w); return { ...a, challenge: nonce, forSlot: (slot) => ({ path: L.linkControl(sideOf(slot)), digest: w[sideOf(slot)].digest, challenge: nonce }) }; },
    /** The controller's latch driver: false ONLY while the marker is confirmed absent; { why } as the watchdog wrote it once released; { why, unreadable: true } when the marker cannot be read. It does not throw. */
    async released() { const l = readLatch(L, io, runId); if (l.state === 'absent') return false; if (l.state === 'unreadable') return { why: l.problem, unreadable: true }; return { why: l.why, at: l.at }; },
    async linkCut(run, tok) { const no = enableRefused(L, io, runId) ?? gatewayRefused(); if (no) return { acknowledged: false, problem: no }; const w = writeBoth((side) => ({ enabled: true, cutNodes: other(side), runId }), tok); if (w === null) return { acknowledged: false, problem: 'the clean-up had begun: nothing was written' }; return acked(w); },
    async linkRelease() { const w = writeBoth(() => ({ enabled: false, cutNodes: [], runId })); const a = await acked(w); return a.acknowledged ? { acknowledged: true, assisted: false } : a; },
    /** During the hold: is each side's control still the text this module wrote, and does every relay still report reading it? */
    async controlCheck() {
      if (!state.written) return { ok: false, problem: 'no link control was written by this run' };
      for (const side of SIDES) { let text = null; try { text = io.read(L.linkControl(side)); } catch { return { ok: false, problem: `the link control of side ${side} is missing` }; } if (sha(text) !== state.written[side].digest) return { ok: false, problem: `the link control of side ${side} was changed by something else` }; }
      for (const s of L.slots) { const c = readJson(io, L.linkStatus(s))?.control, w = state.written[sideOf(s)]; if (!c || c.read !== 'valid' || c.digest !== w.digest) return { ok: false, problem: `${s} reads its link control as ${c?.read ?? 'nothing'}${c && c.read === 'valid' ? ' (another file)' : ''}` }; }
      // the frame control too, once this run has written one
      if (state.fault) { let text = null; try { text = io.read(L.faultControl); } catch { return { ok: false, problem: 'the frame control is missing' }; } if (sha(text) !== state.fault.digest) return { ok: false, problem: 'the frame control was changed by something else' };
        for (const s of L.slots) { const c = readJson(io, L.faultStatus(s))?.control; if (!c || c.read !== 'valid' || c.digest !== state.fault.digest) return { ok: false, problem: `${s} reads its frame control as ${c?.read ?? 'nothing'}${c && c.read === 'valid' ? ' (another file)' : ''}` }; } }
      return { ok: true };
    },
    // ── the frame control: ONE file, read by all six ──
    /** Write the enabled frame control. Throws unless six of six report reading THIS text. `cfg` is the controller's (fault, topics, syncTrace). */
    async setControl(cfg, tok) {
      if (tok && !tok.live()) throw new Error('the clean-up had begun: the frame control was not written');
      const no = enableRefused(L, io, runId) ?? gatewayRefused(); if (no) throw new Error(no);
      const text = JSON.stringify({ ...cfg, enabled: true, runId, peers: roster.map((r) => r.id) }), at = io.now(); io.write(L.faultControl, text); state.fault = { digest: sha(text), at, enabled: true };
      const a = await faultAcked(L, io, { w: state.fault, runId, timeoutMs: ackMs, pollMs }); if (!a.acknowledged) throw new Error('frame control not acknowledged: ' + a.problem);
      return a;
    },
    /** Remove the frame control by WRITING it disabled: a relay can then report a read of this exact text, which it cannot do for a file that is gone. */
    async clearControl() { const text = JSON.stringify({ enabled: false, runId, clearedAt: io.now() }), at = io.now(); io.write(L.faultControl, text); state.fault = { digest: sha(text), at, enabled: false }; return faultAcked(L, io, { w: state.fault, runId, timeoutMs: ackMs, pollMs }); },
    _state: state,
  };
}

/** Poll the six fault-status files until each says it read the frame control as written (digest, valid, enabled, run id) at or after the write. */
async function faultAcked(L, io, { w, runId, timeoutMs, pollMs = 250 }) {
  const t0 = io.now(); let lacking = [];
  for (;;) {
    lacking = [];
    for (const s of L.slots) { const st = readJson(io, L.faultStatus(s)), c = st?.control; if (!c || c.read !== 'valid' || c.digest !== w.digest || c.path !== L.faultControl || c.enabled !== w.enabled || c.runId !== runId || !(st.ackAt >= w.at) || st.slot !== s) lacking.push(s); }
    if (!lacking.length) return { acknowledged: true };
    if (io.now() - t0 >= timeoutMs) return { acknowledged: false, problem: `${lacking.join(', ')} did not report reading this frame control` };
    await io.sleep(pollMs);
  }
}

/**
 * NOT FOR A RUN'S EVIDENCE (Aster 2cb5cf19): this collects by topic whatever the row's run or slot. readEvidence binds both.
 * The FULL round ids of the run, read from the six fault logs (`corrFull`, written by the frame switch before it cuts an id
 * to 8 hex). Only rows of the run's topic. Returns { fullRounds, problems }: a log that cannot be read is a named problem.
 */
export function readFullRounds(L, io, { topicPrefix }) {
  const out = new Set(), problems = [];
  for (const s of L.slots) { let text; try { text = io.read(L.faultLog(s)); } catch { problems.push(`${s}: fault log not readable`); continue; }
    for (const line of text.split('\n')) { if (!line.trim()) continue; let r; try { r = JSON.parse(line); } catch { problems.push(`${s}: a fault-log line does not parse`); continue; } if (typeof r.corrFull === 'string' && r.corrFull && String(r.topic || '').startsWith(String(topicPrefix).slice(0, 12))) out.add(r.corrFull); } }
  return { fullRounds: [...out], problems };
}

/**
 * THE EVIDENCE OF ONE RUN, read from the run's own files: the manifest and, for each of the six slots, the observation log,
 * the frame switch's log and the link log. Returns what controller.mjs takes as `evidence()`:
 *   { rows, faultRows, linkRows, fullRounds, sources, complete, problems }
 *
 * WHO A ROW IS FROM is the FILE it was read out of: `relay` is the slot of the file, never a field of the row. A row that
 * names another slot is not read and is a named problem. WHICH RUN A ROW IS OF is what the row says of itself: this reader
 * does not lend a row a run id. A row that names no run, or another run, is not read and is a named problem.
 * `sources[slot]` is 'obs' only when that slot's observation log gave at least one row of this run; else 'none', a problem.
 * `fullRounds` holds the full round ids of the rows that were read, of this topic. One malformed entry and the list is
 * returned EMPTY with a problem: a list that is partly wrong is not a list.
 * A file that is missing, a line that does not parse, a manifest of another run or of other slots: each a named problem.
 * `complete` is true only with no problem at all. from/to (epoch ms, inclusive) bound the rows when given.
 */
export function readEvidence(L, io, { runId, topicPrefix, from = -Infinity, to = Infinity }) {
  const problems = [], rows = [], faultRows = [], linkRows = [], sources = {}, fulls = new Set(), topic = String(topicPrefix ?? '').slice(0, 12);
  if (typeof runId !== 'string' || !runId) return { rows, faultRows, linkRows, fullRounds: [], sources, complete: false, problems: ['no run id given: rows cannot be bound to a run'] };
  const man = readJson(io, L.manifest);
  if (!man) problems.push('the manifest is missing or does not parse');
  else { if (man.runId !== runId) problems.push('the manifest is of another run'); const names = Object.keys(man.slots || {}); if (names.length !== L.slots.length || names.some((n) => !L.slots.includes(n))) problems.push('the manifest does not name the layout\'s slots'); }
  const inRun = (t) => Number.isFinite(t) && t >= from && t <= to;
  // one file into parsed lines; every way a line is refused is counted under its own word, and reported once per file
  const lines = (slot, path, what, keep) => {
    let text; try { text = io.read(path); } catch { problems.push(`${slot}: ${what} not readable`); return; }
    const n = { parse: 0, shape: 0, noRun: 0, otherRun: 0, otherSlot: 0 }; let seq = 0;
    for (const line of String(text).split('\n')) { if (!line.trim()) continue; seq++; let r; try { r = JSON.parse(line); } catch { n.parse++; continue; }
      if (!r || typeof r !== 'object' || Array.isArray(r)) { n.shape++; continue; }
      if (typeof r.runId !== 'string' || !r.runId) { n.noRun++; continue; }
      if (r.runId !== runId) { n.otherRun++; continue; }
      if ('relay' in r && r.relay !== slot) { n.otherSlot++; continue; }
      if (!keep(r, seq)) n.shape++; }
    if (n.parse) problems.push(`${slot}: ${n.parse} line(s) of the ${what} did not parse`);
    if (n.shape) problems.push(`${slot}: ${n.shape} row(s) of the ${what} are not rows of that log`);
    if (n.noRun) problems.push(`${slot}: ${n.noRun} row(s) of the ${what} name no run`);
    if (n.otherRun) problems.push(`${slot}: ${n.otherRun} row(s) of the ${what} are of another run`);
    if (n.otherSlot) problems.push(`${slot}: ${n.otherSlot} row(s) of the ${what} name another slot than the file's`);
  };
  for (const slot of L.slots) {
    let obsRows = 0;
    lines(slot, L.obsLog(slot), 'observation log', (r) => { if (!Number.isFinite(r.obsAt) || typeof r.ev !== 'string') return false; if (inRun(r.obsAt)) { rows.push({ t: r.obsAt, ev: r.ev.replace(/^pubsub:/, ''), ctx: r.ctx ?? {}, relay: slot, runId: r.runId, obs: true }); obsRows++; } return true; });
    sources[slot] = obsRows ? 'obs' : 'none';
    if (!obsRows) problems.push(`${slot}: no observation rows of this run`);
    lines(slot, L.faultLog(slot), 'frame log', (r, seq) => { if (!Number.isFinite(r.at) || typeof r.action !== 'string') return false; if (inRun(r.at)) { faultRows.push({ ...r, relay: slot, seq }); if (typeof r.corrFull === 'string' && r.corrFull && String(r.topic || '').startsWith(topic)) fulls.add(r.corrFull); } return true; });
    lines(slot, L.linkLog(slot), 'link log', (r) => { if (!Number.isFinite(r.at)) return false; if (inRun(r.at)) linkRows.push({ ...r, relay: slot }); return true; });
  }
  let fullRounds = [...fulls];
  const bad = fullRounds.filter((c) => !/^[0-9a-f]{32}(-[0-9a-z]{1,11})?$/.test(c)).length;
  if (bad) { problems.push(`${bad} full round id(s) are malformed: none of the list is used`); fullRounds = []; }
  rows.sort((a, b) => a.t - b.t); faultRows.sort((a, b) => a.at - b.at); linkRows.sort((a, b) => a.at - b.at);
  return { rows, faultRows, linkRows, fullRounds, sources, complete: problems.length === 0, problems };
}
