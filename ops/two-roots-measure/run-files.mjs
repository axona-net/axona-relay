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

export const sha = (text) => createHash('sha256').update(text).digest('hex');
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
export function makeDrivers(L, io, { runId, roster, ackMs = 10_000, pollMs = 250 }) {
  const state = { written: null, fault: null };                       // link: per side { digest, at, enabled, cutNodes }; fault: { digest, at, enabled }
  const sideOf = (slot) => roster.find((r) => r.name === slot)?.side ?? null;
  const other = (side) => roster.filter((r) => r.side !== side).map((r) => r.id);
  // BOTH files are written or neither: the token is asked once, immediately before the first write.
  const writeBoth = (mk, tok) => { if (tok && !tok.live()) return null; const out = {}; for (const side of SIDES) { const obj = mk(side), text = JSON.stringify(obj), at = io.now(); io.write(L.linkControl(side), text); out[side] = { digest: sha(text), at, enabled: obj.enabled, cutNodes: obj.enabled ? obj.cutNodes.length : 0 }; } state.written = out; return out; };
  const acked = (written) => linkAcked(L, io, { written, runId, sideOf, timeoutMs: ackMs, pollMs });
  return {
    /** Preflight: a disabled control per side, of this run, carrying a fresh challenge. Returns what preflight is told for each slot. */
    async challenge(nonce) { const w = writeBoth(() => ({ enabled: false, cutNodes: [], runId, challenge: nonce })); const a = await acked(w); return { ...a, challenge: nonce, forSlot: (slot) => ({ path: L.linkControl(sideOf(slot)), digest: w[sideOf(slot)].digest, challenge: nonce }) }; },
    async linkCut(run, tok) { const w = writeBoth((side) => ({ enabled: true, cutNodes: other(side), runId }), tok); if (w === null) return { acknowledged: false, problem: 'the clean-up had begun: nothing was written' }; return acked(w); },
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
 * The FULL round ids of the run, read from the six fault logs (`corrFull`, written by the frame switch before it cuts an id
 * to 8 hex). Only rows of the run's topic. Returns { fullRounds, problems }: a log that cannot be read is a named problem.
 */
export function readFullRounds(L, io, { topicPrefix }) {
  const out = new Set(), problems = [];
  for (const s of L.slots) { let text; try { text = io.read(L.faultLog(s)); } catch { problems.push(`${s}: fault log not readable`); continue; }
    for (const line of text.split('\n')) { if (!line.trim()) continue; let r; try { r = JSON.parse(line); } catch { problems.push(`${s}: a fault-log line does not parse`); continue; } if (typeof r.corrFull === 'string' && r.corrFull && String(r.topic || '').startsWith(String(topicPrefix).slice(0, 12))) out.add(r.corrFull); } }
  return { fullRounds: [...out], problems };
}
