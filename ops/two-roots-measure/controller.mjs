// two-roots-measure / controller.mjs  (revision 5: Aster cb76b734, 52d427f6; Orion f2738d55)
// =====================================================================
// The order of a measurement, and nothing else. Every effect goes through
// a DRIVER handed in by the caller: this file starts no process, opens no
// socket and reads no file.
//
// THE RULES THIS FILE KEEPS. test-controller-invariants.mjs drives it with
// seeded random driver behaviour (failures and stops at every step) and
// checks R1 to R5 on every run. test-controller-r3.mjs holds R6 to R9 and
// the reviewers' named cases.
//   R1  NO EFFECT AFTER A STOP. A stop is asked before every driver call and
//       once more before a run may report, and once one answers the only
//       calls made are the two clean-ups. A run with no stop driver does
//       nothing at all.
//   R2  BOTH CONTROLS ARE GONE ON EVERY EXIT. The frame control and the
//       link cut are separate things. One `finally` clears each that was
//       ever attempted, on a stop, a throw, a broken separation, anything.
//       A release is done only when the driver ACKNOWLEDGES it at all six.
//       A clean-up that fails makes the run `cleanup-failed` and ends the
//       sheet, and a sheet whose LAST clean-up fails is `cleanup-failed`
//       whatever its runs said.
//   R3  AN OUTCOME IS NOT A PASS. `outcome` says what happened. `gate` says
//       whether the run may open the way to the next, and it needs every
//       piece of evidence listed in gateOf(), each one present and true.
//   R4  UNKNOWN IS UNPROVEN. A missing driver, an incomplete log, a suspect
//       check that could not answer or gave no count, a release that did
//       not say whether it was assisted: each counts against the run.
//   R5  ONE ROOT MEANS ONE ROOT THAT STAYS. The FIRST single-root sample is
//       kept as it was read, and that id is watched through the settle
//       (fault on) and the clean interval (fault off). A second root, or a
//       different root, in that watch and the run is `unstable`.
//   R6  A BOUND IS ENFORCED, NOT SUMMED. worstCaseMs(run) is a deadline on a
//       monotonic clock. It is read after every driver call, the driver's
//       own time included, and a run past it is `deadline`, never
//       `converged`. A wait whose answer arrives after its budget has not
//       met its budget. With `hard: true` a driver that does not return is
//       abandoned at the deadline and whatever it returns later is dropped.
//       The clean-up has its own reserve and is not counted in the bound.
//   R7  IDENTITY IS A PROCESS, NOT A NAME. Preflight needs six slots of the
//       run's manifest, six different live processes each with a recorded
//       start, and both controls attesting that slot, process, build and
//       run, with a link-cut acknowledgement that is recent.
//   R8  REAL MODE IS ONE APPROVED RUN 0. A sheet runs more than run 0 only
//       when the caller says `mode: 'sim'`, and a sim sheet clears nothing.
//   R9  THE READER IS A PARTICIPANT. A reader that takes a root of its own,
//       or any second claim while it reads or after it leaves, fails the
//       gate. The id union is read from the winner, apart from the replay.
//       The run STATES its reader (rank, serving, region, mesh, replay limit)
//       and the gate needs the reader that was used to be that one.
// Revision 4 (test-controller-r4.mjs):
//   R10 AN ABANDONED CALL IS A WRITER NOT ACCOUNTED FOR. Every effect is
//       handed a token whose live() turns false when the clean-up begins; a
//       driver asks it immediately before it writes. The clean-up waits for
//       abandoned calls inside its reserve, and one still running when the
//       reserve ends makes the clean-up unverified. Both clean-ups share ONE
//       deadline, and a release answered after it has not met it. Removing
//       the frame control is done only when the driver acknowledges it.
//   R11 A DISABLED CONTROL IS READ, NOT ASSUMED. Preflight needs each link
//       cut to report a control file it parsed: disabled, zero cut nodes, of
//       this run, at the named path with the named digest, carrying this
//       preflight's challenge. A missing file cuts nothing and proves nothing.
//   R12 THE ROSTER IS SIX FULL IDS. Preflight returns the six node ids and
//       their sides. Both roots under the cut and the root that remains must
//       be members, on their own sides. A short id in a log row counts only
//       when it names exactly one member; a short round id only when it
//       names exactly one round. Rows count inside the run's own window:
//       from the acknowledged release to the removal of the frame control.
//   R13 REAL MODE IS RUN 0 AS APPROVED. RUN0 and SHEET0 below are the run.
//       Any other value in the sheet is refused before any effect, and the
//       approval carries the digest of that baseline with the build and the
//       six slots. Real mode abandons a driver that does not return.
// =====================================================================
// Revision 5 (test-controller-r5.mjs):
//   R14 A WRITER THAT OUTLIVES THE DRAIN IS LATCHED. If it settles after the clean-up has disabled a control, the disable
//       is asked AGAIN and must be acknowledged again. The sheet's own last clean-up is recovery. It is never counted as
//       the run's.
//   R15 REAL MODE EXECUTES ITS OWN CONSTANTS. After the comparison nothing of the caller's sheet or preflight is read:
//       the run is RUN0, the limits are SHEET0, the roster is a frozen copy taken at the comparison.
//   R16 EVERY ROOT SNAPSHOT IS CHECKED AGAINST THE SIX. Not only the two under the cut. A cut that is not acknowledged
//       APPLIED ends the run before the hold. During the hold a control that is missing, invalid or changed ends it.
//   R17 A FRAME ROW IS EVIDENCE OF THIS RUN'S ROUND, OR IT IS NOTHING. It must carry this run's id, a round id of at
//       least 8 hex that the run's own map resolves to ONE round, and a time inside that round's own offer-to-completion
//       span, give or take the run's stated clock slack.
//   R18 A STOP IS ASKED OFTEN ENOUGH. The longest gap between two stop checks is measured, and the gate needs it inside
//       the run's stated limit.
import { createHash } from 'node:crypto';
import { scoreRounds, summarize, faultSummary, judge } from './score.mjs';
import { HANDOVER_TYPES } from './fault-switch.mjs';
import { predictRoot } from './expected-root.mjs';

// R13: run 0 of the run sheet, and the sheet's own limits. Real mode runs THIS and refuses anything else.
const freeze = (o) => { for (const v of Object.values(o)) if (v && typeof v === 'object') freeze(v); return Object.freeze(o); };
export const RUN0 = freeze({ id: '0', kind: 'check', gate: true, readback: true, fault: { dropPct: 0, delayMs: 0 }, expectedMessages: 30, preload: 28, writesPerSide: 1,
  setupMs: 60_000, cutMs: 60_000, edgeBudgetMs: 600_000, budgetMs: 300_000, settleMs: 30_000, cleanMs: 30_000, probeMs: 60_000, cleanupMs: 30_000,
  callMs: 60_000, checkMs: 5_000, pollMs: 500, stopGapMs: 70_000, clockSlackMs: 250, reader: { rank: 7, serves: false, sameRegion: true, fullMesh: true, replayBudgetMs: 30_000 } });
export const SHEET0 = freeze({ wallBudgetMs: 1_800_000, cleanupMs: 30_000, betweenMs: 30_000 });
const canon = (v) => (v === undefined ? 'undefined' : JSON.stringify(v, (k, x) => (x && typeof x === 'object' && !Array.isArray(x) ? Object.fromEntries(Object.keys(x).sort().map((y) => [y, x[y]])) : x)));
/** The digest an approval of run 0 carries: the baseline, the build, and the six slots with their sides. Node ids are not in it. */
export const baselineDigest = (pre) => createHash('sha256').update(canon({ run: RUN0, sheet: SHEET0, build: pre?.build ?? null, slots: (pre?.roster ?? []).map((r) => `${r.name}:${r.side}`).sort() })).digest('hex');

const isId = (x) => typeof x === 'string' && x.length > 0;
// The writes a run states for each side: one number for both, or { A, B }. An empty run writes none. null: not stated.
const writesOf = (run) => { if (run?.empty === true) return { A: 0, B: 0 }; const w = run?.writesPerSide, ok = (n) => Number.isInteger(n) && n >= 1; return ok(w) ? { A: w, B: w } : (w && typeof w === 'object' && ok(w.A) && ok(w.B) ? { A: w.A, B: w.B } : null); };
const p10 = (x) => String(x).slice(0, 10);

/** What must be true before run 0. Returns { ok, problems, runId }: any problem refuses the sheet. */
export function preflight({ relays = [], statusOf, linkStatusOf, nodeIdOf, record, manifest, watchdog, alive = () => false, startOf = () => null, health = [], requireHealth = [], expectBuild = null, expectRelays = 6, now = () => Date.now(), maxStatusAgeMs = 60_000, linkControl = null, idHex = 66 } = {}) {
  const problems = [];
  const names = relays.map((r) => (typeof r === 'string' ? r : r?.name));
  if (names.length !== expectRelays) problems.push(`${names.length} relays named, ${expectRelays} required`);
  if (new Set(names).size !== names.length) problems.push('the same relay is named more than once');
  const slots = new Map((record?.relays || []).map((r) => [r.name, r]));
  const runId = typeof record?.runId === 'string' ? record.runId : null;
  if (!record || runId === null) problems.push('no rollback record');
  else {
    if (slots.size !== expectRelays) problems.push(`rollback record holds ${slots.size} distinct relays, ${expectRelays} required`);
    for (const n of names) if (!slots.has(n)) problems.push(`${n}: not a slot of the rollback record`);
    if (!(record.verify?.urls?.length >= 1) || !(record.verify?.commands?.length >= 1)) problems.push('rollback record has no service check');
    if (!watchdog) problems.push('no watchdog armed');
    else { if (watchdog.runId !== record.runId) problems.push('watchdog belongs to another run'); if (!alive(watchdog.pid)) problems.push('watchdog is not running'); }
  }
  if (expectBuild === null) problems.push('no build is named for the relays under test');
  // R11. One control for all six, or a function of the relay's name: the cut is ONE FILE PER SIDE (run-files.mjs), so each relay
  // is held to the path and digest of its own side's file.
  const lcFor = (n) => (typeof linkControl === 'function' ? linkControl(n) : linkControl), lcGood = (c) => !!c && isId(c.path) && isId(c.digest) && isId(c.challenge);
  if (!linkControl || (typeof linkControl !== 'function' && !lcGood(linkControl))) problems.push('no disabled link control is named for this preflight (path, digest, challenge)');
  // R7: the manifest is the record of which process was started in which slot for THIS run.
  if (!manifest || typeof manifest.slots !== 'object' || manifest.slots === null) problems.push('no manifest of the processes under test');
  else if (runId !== null && manifest.runId !== runId) problems.push('the manifest belongs to another run');
  const seen = new Map();
  for (const n of new Set(names)) {
    const m = manifest?.slots?.[n] ?? null;
    let proc = null;
    if (!m) problems.push(`${n}: no process recorded for this slot in the manifest`);
    else if (!Number.isInteger(m.pid) || m.pid <= 0) problems.push(`${n}: the manifest records no pid`);
    else if (!isId(m.start)) problems.push(`${n}: the manifest records no start time for pid ${m.pid}`);
    else {
      const live = startOf(m.pid);
      if (live === null) problems.push(`${n}: the process of its manifest slot is not running`);
      else if (live !== m.start) problems.push(`${n}: its pid now belongs to another process`);
      else proc = m;
      const key = `${m.pid} ${m.start}`;
      if (seen.has(key)) problems.push(`${n}: the same process as ${seen.get(key)} (pid ${m.pid})`); else seen.set(key, n);
    }
    const attest = (o, what) => {
      if (o.slot !== n) problems.push(`${n}: its ${what} status names slot ${o.slot ?? 'none'}`);
      if (runId !== null && o.runId !== runId) problems.push(`${n}: its ${what} status is of another run`);
      if (!isId(o.startedAt)) problems.push(`${n}: its ${what} status carries no start time`);
      if (proc && (o.pid !== proc.pid || o.startedAt !== proc.start)) problems.push(`${n}: its ${what} status is not from the process of its manifest slot`);
    };
    const s = statusOf ? statusOf(n) : null;
    if (!s) problems.push(`${n}: no fault-switch status`);
    else {
      if (s.installed !== true) problems.push(`${n}: fault switch not installed (${s.why ?? 'no reason given'})`);
      if (s.observationLog !== true) problems.push(`${n}: observation log not installed`);
      attest(s, 'fault-switch');
      if (expectBuild !== null && s.build !== expectBuild) problems.push(`${n}: build ${s.build ?? 'unknown'}, ${expectBuild} required`);
    }
    const l = linkStatusOf ? linkStatusOf(n) : null;
    if (!l) problems.push(`${n}: no link-cut status`);
    else {
      if (l.installed !== true) problems.push(`${n}: link cut not installed (${l.why ?? 'no reason given'})`);
      if (!(l.meshes >= 1)) problems.push(`${n}: link cut attached to no mesh`);
      if (l.controlAck !== true) problems.push(`${n}: link cut has not acknowledged its control file`);
      attest(l, 'link-cut');
      if (expectBuild !== null && l.build !== expectBuild) problems.push(`${n}: link cut of build ${l.build ?? 'unknown'}, ${expectBuild} required`);
      if (!Number.isFinite(l.ackAt)) problems.push(`${n}: link-cut acknowledgement carries no time`);
      else if (now() - l.ackAt > maxStatusAgeMs || l.ackAt > now()) problems.push(`${n}: link-cut acknowledgement is stale (${Math.round((now() - l.ackAt) / 1000)} s old)`);
      // R11: what the link cut READ. "Nothing is cut" is its fail-safe; "a disabled control was read" is a separate fact.
      const c = l.control, lc = lcFor(n), lcOk = lcGood(lc);
      if (typeof linkControl === 'function' && !lcOk) problems.push(`${n}: no disabled link control is named for it`);
      if (!c || c.read !== 'valid') problems.push(`${n}: link cut has not read a valid control file (${c?.read ?? 'nothing reported'})`);
      else {
        if (c.enabled !== false) problems.push(`${n}: the link control it read is not disabled`);
        if (c.cutNodes !== 0) problems.push(`${n}: the link control it read cuts ${c.cutNodes ?? 'an unknown number of'} node(s)`);
        if (!(c.mtime > 0)) problems.push(`${n}: the link control it read carries no file time`);
        if (runId !== null && c.runId !== runId) problems.push(`${n}: the link control it read is of another run`);
        if (lcOk && c.path !== lc.path) problems.push(`${n}: it reads a link control at another path`);
        if (lcOk && c.digest !== lc.digest) problems.push(`${n}: the link control it read is not the one named (digest differs)`);
        if (lcOk && c.challenge !== lc.challenge) problems.push(`${n}: it has not answered this preflight's challenge`);
      }
      if (l.cutNodes !== undefined && l.cutNodes !== 0) problems.push(`${n}: link cut reports ${l.cutNodes} node(s) cut`);
    }
  }
  // The two-way test matches fault rows by the first 10 hex of a node id (Orion e9310bbe): six ids, six different prefixes.
  // R12: the roster. A FULL id per relay, read from the process the manifest names, and the side its manifest slot states.
  const prefixes = new Map(), roster = [], full = new RegExp(`^[0-9a-f]{${idHex}}$`);
  for (const n of new Set(names)) {
    const id = typeof nodeIdOf === 'function' ? nodeIdOf(n) : null;
    if (!isId(id) || !/^[0-9a-f]{10,}$/.test(id)) { problems.push(`${n}: no node id`); continue; }
    if (!full.test(id)) problems.push(`${n}: its node id is not the full ${idHex} hex`);
    const p = p10(id);
    if (prefixes.has(p)) problems.push(`${n}: its node id shares its first 10 hex with ${prefixes.get(p)}`); else prefixes.set(p, n);
    const side = manifest?.slots?.[n]?.side;
    if (side !== 'A' && side !== 'B') problems.push(`${n}: the manifest states no side for its slot`);
    roster.push({ name: n, id, side });
  }
  for (const s of ['A', 'B']) if (roster.filter((r) => r.side === s).length * 2 !== expectRelays) problems.push(`side ${s} holds ${roster.filter((r) => r.side === s).length} relays, ${expectRelays / 2} required`);
  if (requireHealth.length === 0) problems.push('no health check is required by name');
  for (const h of requireHealth) { const got = health.find((x) => x.name === h); if (!got) problems.push(`health ${h}: no result`); else if (got.code !== 200) problems.push(`health ${h}: ${got.code}, not 200`); }
  return { ok: problems.length === 0, problems, runId, build: expectBuild, roster: problems.length === 0 ? roster : null };
}

/** Every piece of evidence a GATE needs. All must be present and true. Returns { ok, missing }. */
export function gateOf(rep) {
  const need = {
    'the run converged': rep.outcome === 'converged',
    'the run ended inside its enforced bound': rep.withinBound === true,
    'the return was unassisted': rep.assisted === false,
    'time from release to the first restored edge was measured': Number.isFinite(rep.releaseToEdgeMs),
    'time from that edge to a stable single root was measured': Number.isFinite(rep.edgeToRootMs),
    'two distinct roots stood under the cut, one on each side': rep.rootsUnderCut === 2 && rep.oneRootPerSide === true && rep.rootIdsDistinct === true,
    'both roots under the cut and the root that remained are relays of the roster, on their own sides': rep.rosterOk === true,
    'hand-over frames in both directions between the two roots were handed to the route and reported taken, on one round that was offered and completed between the release and the control removal': rep.twoWayFrames === true,
    'a round completed while the control was on': rep.completedUnderFault >= 1,
    'no frame was discarded when the control was removed': rep.discardedAtRemoval === 0,
    'the single root stayed through the settle and the clean interval': rep.stable === true,
    'the settle and the clean interval were both longer than zero and were watched whole': rep.watchWindowsOk === true,
    'the remaining root is the expected one': rep.expectedRootOk === true,
    'the root holds exactly the union of ids, read from the root itself': rep.reconcile?.exactUnion === true && rep.reconcile?.unionSource === 'winner',
    'the ids expected are the roster actually written, on both sides, in the number the run states': rep.writeRosterOk === true,
    'a fresh reader replayed every id once': rep.reconcile?.freshReplayFull === true,
    'the reader was the one the run states: its rank, not serving, its region, its mesh': rep.readerAsStated === true,
    'the replay finished inside the limit the run states': rep.replayInLimit === true,
    'the winner was one node from the reader joining to the reader leaving': rep.winnerHeld === true,
    'the reader reported full message ids and role evidence from its first link': rep.reconcile?.fullIds === true && rep.reconcile?.roleEvidence === true,
    'no second root was claimed while the reader read or after it left, the reader counted': rep.reconcile?.readerHeldRoot === false && rep.reconcile?.rootsDuringReplay === 1 && rep.reconcile?.rootsAfterReader === 1,
    'every log was read whole': rep.evidenceComplete === true,
    'separation was shown for the whole cut': rep.suspect === false,
    'a stop was asked at least as often as the run states': rep.stopGapOk === true,
    'both controls were removed and acknowledged, with no driver call left running': rep.cleanup?.ok === true,
  };
  const missing = Object.entries(need).filter(([, v]) => v !== true).map(([k]) => k);
  return { ok: missing.length === 0, missing };
}

export const worstCaseMs = (run) => (run.setupMs ?? 0) + run.cutMs + (run.edgeBudgetMs ?? run.budgetMs) + run.budgetMs + (run.settleMs ?? 0) + (run.cleanMs ?? 0) + (run.probeMs ?? 0) + (run.cleanupMs ?? 0);

class Stop extends Error {}
class Deadline extends Error { constructor(what, cap = null) { super(what); this.cap = cap; } }
const realSleep = (ms) => new Promise((r) => setTimeout(r, ms));
// With hard:true a call that has not returned by `ms` of REAL time is abandoned. Its promise is left to settle on its own
// and its value is never read. Without hard the call is awaited and the bound is read from the clock when it returns.
function bounded(promise, ms, hard, what, cap = null) {
  if (!hard) return promise;
  let timer = null;
  const late = new Promise((_, rej) => { timer = setTimeout(() => rej(new Deadline(what, cap)), Math.max(1, Math.min(ms, 2 ** 31 - 1))); });
  promise.catch(() => {});
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

/** One run. Never throws. Always returns a report with `outcome`, `cleanup` and `gate`. */
export async function runOne(run, d, { now = () => Date.now(), mono = () => performance.now(), sleep = realSleep, hard = false, roster = null, runId = null } = {}) {
  // R21: the drivers are handed the run WITH the run id of the frozen preflight. The run's own constants name none.
  if (runId !== null && run && run.runId === undefined) run = Object.freeze({ ...run, runId });
  const rep = { id: run.id, kind: run.kind, startedAt: now(), outcome: null, steps: [], suspect: null, evidenceComplete: null };
  let closed = false;                                                  // R6: nothing is written to a report once it is handed back
  const step = (name, extra = {}) => { if (!closed) rep.steps.push({ name, at: now(), ...extra }); };
  let frameTouched = false, linkTouched = false, stopped = null;
  const m0 = mono(), bound = worstCaseMs(run), reserve = run.cleanupMs ?? 0, deadlineAt = m0 + bound - reserve;
  const due = (what) => { if (!(mono() <= deadlineAt)) throw new Deadline(what); };
  // R10: every call is kept until it settles. `tok.live()` is what a driver asks immediately before it writes.
  // R33 (revision 24; Aster 830bcfcd). `tok.live()` says only that the clean-up has not begun. A driver that does several
  // things in one call (a publish on each side, a seat on each side, the reader's join and its subscribe) asks
  // `await tok.check()` immediately before EACH of them: it is live AND the release latch reads "not released", inside the
  // time one call has. It then calls `tok.began()`. A release seen there is kept and ends the run when the call returns.
  let phase = 'run', pendingRelease = null, opsBegun = 0, opsAfterRelease = 0;
  const open = new Set(), tok = { live: () => phase === 'run',
    // The answer to the latch may come back AFTER the clean-up has begun, or after the call that asked was abandoned at its
    // bound (revision 26; Aster 53476343). So the phase and the kept release are read again AFTER the await, and `began()`
    // itself refuses: it returns false, and counts nothing, unless the run is still live at the instant the operation starts.
    check: async () => { if (phase !== 'run' || pendingRelease) return false; try { await latch(); } catch (e) { if (e instanceof Released) { pendingRelease = e; return false; } if (phase !== 'run') return false; throw e; } return phase === 'run' && !pendingRelease; },
    began: () => { if (phase !== 'run') return false; if (pendingRelease) { opsAfterRelease++; return false; } opsBegun++; return true; } };
  let readerState = 'not-called';                                       // R27: not-called | called | left | unverified
  const callMs = Number.isFinite(run.callMs) && run.callMs > 0 ? run.callMs : Infinity;
  // A call that WRITES (a control, a cut, a message, a reader node joining) is marked; one that only reads is not.
  const track = (what, fn, writes) => { const o = { what, writes }; const p = Promise.resolve().then(fn); o.done = p.then(() => { open.delete(o); }, () => { open.delete(o); }); open.add(o); return p; };
  const one = async (what, fn, writes = false) => { const t = mono(), left = deadlineAt - t, capped = callMs < left; const out = await bounded(track(what, fn, writes), Math.min(left, callMs), hard, what, capped ? callMs : null); if (mono() - t > callMs) throw new Deadline(what, callMs); return out; };
  let lastStop = m0, maxStopGap = 0;                                   // R18
  const guard = async () => { if (stopped) throw new Stop(stopped); const at = mono(), g = at - lastStop; if (g > maxStopGap) maxStopGap = g; lastStop = at; const s = await one('the stop check', () => d.stopCheck()); const own = mono() - at; if (own > maxStopGap) maxStopGap = own;   // from one REQUEST to the next, the check's own time included
    if (s) { stopped = String(s); throw new Stop(stopped); } };   // R1
  // EVERY driver call of the measurement goes through here: a stop is asked first, and the bound is read after.
  const ask = async (what, fn, writes = false) => { await guard(); if (writes) await latch(); due(what); const out = await one(what, fn, writes); if (pendingRelease) throw pendingRelease; due(what); return out; };
  const member = (id) => (Array.isArray(roster) ? roster.find((r) => r.id === id) ?? null : null);
  const unshort = (short) => { if (!Array.isArray(roster) || !isId(short) || short.length < 10) return null; const m = roster.filter((r) => r.id.startsWith(short)); return m.length === 1 ? m[0].id : null; };   // R12
  const removeControl = async () => { const c = await ask('the control removal', () => d.clearControl(), true); if (c?.acknowledged !== true) throw new Error('frame control removal not acknowledged: ' + (c?.problem ?? 'no acknowledgement')); frameTouched = false; rep.controlRemovedAt = now(); step('control removed'); };
  const effect = async (name, fn) => { const out = await ask(name, fn, true); step(name); return out; };
  // A wait. `fn` true ends it. An answer that arrives after `ms` has not met the budget, unless `anyTime` (a fault seen late is still a fault).
  const waitFor = async (what, fn, ms, stepMs, { anyTime = false } = {}) => {
    const t0 = mono();
    for (;;) {
      const v = await ask(what, fn); const el = mono() - t0;
      if (v && (anyTime || el <= ms)) return { ok: true, ms: el };
      if (el >= ms) return { ok: false, ms: el, late: !!v };
      await sleep(Math.max(1, Math.min(stepMs, ms - el)));
    }
  };
  class Foreign extends Error {}
  class ControlLost extends Error {}
  // R28 (revision 11; Aster ea170ced). THE RELEASE LATCH. When a release watchdog has released this run, the measurement is
  // CLOSED: the run ends as `watchdog-released`, whatever it had shown, and nothing more is written. The latch is asked with
  // every look at the controls, through the cut hold, and once more after the clean-up. A latch that cannot be read at the end
  // closes the measurement too.
  class Released extends Error {}
  // R32 (revision 21; Aster 05380195). ONE READING OF THE LATCH, EVERYWHERE. Only an answer of "not released" lets the
  // measurement go on. A latch that throws, or does not answer inside the time one call has, CLOSES it: unknown is not
  // "not released". It is asked before the first effect and before every call that writes (`ask` below), as well as with
  // every look at the controls. The clean-up never asks it: a disable is always allowed.
  const latch = async () => {
    if (typeof d.released !== 'function') return;
    let r;
    try { r = await one('the release latch', () => d.released(run)); }
    catch (e) { if (e instanceof Deadline && e.cap === null) throw e;   // the RUN's bound passed while the latch was being asked: that is a deadline, and the last look after the clean-up asks again
      throw new Released(`the release latch could not be read (${e instanceof Deadline ? 'it did not answer in time' : String(e?.message || e).slice(0, 60)})`); }
    if (r) throw new Released(typeof r === 'string' ? r : (typeof r?.why === 'string' ? r.why : 'the release watchdog released this run'));
  };
  // R16: with a roster, EVERY snapshot is checked. A root that is not one of the six on its own side ends the run.
  // R26 (revision 9): once the two claims are frozen, EVERY reading of the roots is compared with them. An epoch that differs
  // from the frozen one latches `changed`; a frozen claimant read with no epoch latches `unknown`. Neither is ever cleared.
  const claimWatch = { frozen: null, changed: false, unknown: false };
  const watchClaims = (r) => { if (!claimWatch.frozen) return; for (const x of r) { const f0 = claimWatch.frozen.find((c) => c.id === x.id); if (!f0) continue; if (!Number.isInteger(x.epoch)) claimWatch.unknown = true; else if (x.epoch !== f0.epoch) claimWatch.changed = true; } rep.claimChanged = claimWatch.changed; rep.claimUnknown = claimWatch.unknown; };
  const rootsNow = async () => { const r = await d.roots(); if (!Array.isArray(r)) throw new Error('roots driver returned no list'); watchClaims(r); if (Array.isArray(roster)) for (const x of r) if ((x.side !== 'A' && x.side !== 'B') || member(x.id)?.side !== x.side) throw new Foreign(`a root (${p10(x.id)}, side ${x.side ?? 'unsaid'}) is not a relay of the roster on its own side`); return r; };
  try {
    if (typeof d.stopCheck !== 'function') throw new Error('no stop driver: a run with nothing that can stop it is not started');
    if (!Number.isFinite(bound) || !(bound > 0)) throw new Error('the run has no finite bound');
    // R21 (revision 8; Aster 2cb5cf19). A run that states how many messages it expects states where they come from:
    // `preload` before the cut and `writesPerSide` on each side under it, and the three numbers add up. Checked before
    // any effect: a run whose own counts disagree is not started.
    if (Number.isInteger(run.expectedMessages)) {
      const pl = run.preload, w = writesOf(run);
      if (!Number.isInteger(pl) || pl < 0) throw new Error('the run states no preload count');
      if (w === null) throw new Error('the run states no count of writes per side');
      if (pl + w.A + w.B !== run.expectedMessages) throw new Error(`the run's counts do not add up: preload ${pl} + ${w.A} writes on A + ${w.B} on B is not ${run.expectedMessages}`);
    }
    // R25 (revision 9). ONE TOPIC ID. What the topic driver returns is validated once and COPIED here, before any control is
    // written: a 12-hex prefix and the full 66-hex id that begins with it. The logs are read by the prefix and the expected root
    // is predicted from the full id, so the two must be one topic. Nothing the driver's object says later is read.
    const topic0 = await effect('topic', () => d.topic(run));
    const tPrefix = typeof topic0?.prefix === 'string' ? topic0.prefix.toLowerCase() : null, tFull = typeof topic0?.full === 'string' ? topic0.full.toLowerCase() : null;
    if (run.gate === true || tFull !== null) {
      if (tPrefix === null || !/^[0-9a-f]{12}$/.test(tPrefix)) throw new Error('the topic driver gave no 12-hex topic prefix');
      if (tFull === null || !/^[0-9a-f]{66}$/.test(tFull)) throw new Error('the topic driver gave no full 66-hex topic id');
      if (!tFull.startsWith(tPrefix)) throw new Error('the full topic id does not begin with the topic prefix: they are two topics');
    }
    const topic = Object.freeze({ prefix: tPrefix ?? topic0.prefix, full: tFull ?? undefined }); rep.topic = topic.prefix;
    // R29 (run sheet v0.12, precondition 10). THE MESH BEFORE THE CUT. Every pair across the two groups is listed from both
    // ends, counted here against the roster, or the run ends as no-mesh with nothing written: a first connection that did
    // not open does not open by waiting, and a run on a mesh with a hole in it measures something else. Unknown is not meshed.
    if (typeof d.baselineMesh === 'function') {
      let m = null, why = null;
      try { m = await one('the mesh before the cut', () => d.baselineMesh(run)); } catch (e) { why = `the mesh before the cut could not be read (${e instanceof Deadline ? 'it did not answer in time' : String(e?.message || e).slice(0, 120)})`; }
      if (why === null) {
        const want = Array.isArray(roster) ? roster.filter((x) => x.side === 'A').length * roster.filter((x) => x.side === 'B').length : null;
        const slots = (a) => (Array.isArray(a) ? a.map((x) => String(x)).join(' and ') : '?');
        if (!m || typeof m !== 'object' || !Number.isInteger(m.crossPairs) || !Number.isInteger(m.mutual)) why = 'the mesh before the cut gave no count of pairs';
        else if (want !== null && m.crossPairs !== want) why = `the mesh before the cut counted ${m.crossPairs} pairs, the roster has ${want}`;
        else if (m.crossPairs < 1 || m.mutual !== m.crossPairs || m.complete !== true) why = `the mesh before the cut has ${m.mutual} of ${m.crossPairs} pairs listed from both ends${m.complete === true || m.mutual !== m.crossPairs ? '' : ' and does not say it is complete'}`
          + (Array.isArray(m.missing) && m.missing.length ? `; listed by neither end: ${m.missing.map(slots).join(', ')}` : '') + (Array.isArray(m.oneSided) && m.oneSided.length ? `; one-sided: ${m.oneSided.map((o) => `${slots(o?.pair)} (${String(o?.notListedBy ?? '?')} does not list)`).join(', ')}` : '');
      }
      // R29 hardened (revision 22; Aster 4fbab659). AN ANSWER THAT CONTRADICTS ITSELF IS NOT A MESH. "Nine of nine, complete"
      // beside a pair listed by neither end, or by one end only, is refused; so is an answer without its two lists. When the
      // answer carries the pair observations they are checked too: as many DISTINCT pairs as the roster has, each saying
      // true from both ends. They are kept in the report, so that what was seen before the cut can be read afterwards.
      let pairs = null;
      if (why === null) {
        if (!Array.isArray(m.missing) || !Array.isArray(m.oneSided)) why = 'the mesh before the cut contradicts itself: it says complete and gave no list of the pairs that are missing or one-sided';
        else if (m.missing.length || m.oneSided.length) why = `the mesh before the cut contradicts itself: it says ${m.mutual} of ${m.crossPairs} pairs and complete, and names ${m.missing.length} pair(s) listed by neither end and ${m.oneSided.length} one-sided`;
        else if (run.gate === true && (m.pairs === undefined || m.pairs === null)) why = 'the mesh before the cut gave no pair observations: a gated run needs each of them, not their count';   // revision 23
        else if (m.pairs !== undefined && m.pairs !== null) {
          const slot = (v) => (typeof v === 'string' && v ? v : null);
          if (!Array.isArray(m.pairs) || m.pairs.length !== m.crossPairs) why = `the mesh before the cut contradicts itself: it says ${m.crossPairs} pairs and gave ${Array.isArray(m.pairs) ? m.pairs.length : 'no list of'} pair observations`;
          else if (m.pairs.some((p) => slot(p?.a) === null || slot(p?.b) === null) || new Set(m.pairs.map((p) => `${p.a}|${p.b}`)).size !== m.pairs.length) why = 'the mesh before the cut contradicts itself: its pair observations are not distinct named pairs';
          else { const vague = m.pairs.find((p) => typeof p.aListsB !== 'boolean' || typeof p.bListsA !== 'boolean'), hole = m.pairs.find((p) => p.aListsB !== true || p.bListsA !== true);
            if (vague) why = `the mesh before the cut: the observation of ${vague.a} and ${vague.b} does not say whether each end lists the other`;
            else if (hole) why = `the mesh before the cut contradicts itself: it says complete, and ${hole.a} and ${hole.b} are not listed from both ends`;
            else pairs = m.pairs.map((p) => ({ a: p.a, b: p.b, aListsB: true, bListsA: true })); }
          // R29, bound to the roster (revision 24; Aster 830bcfcd): the nine are the roster's A x B, each once, `a` on side A and `b` on side B
          if (why === null && pairs !== null && Array.isArray(roster)) {
            const sideOfName = new Map(roster.map((r) => [r.name, r.side])), stray = pairs.find((p) => sideOfName.get(p.a) !== 'A' || sideOfName.get(p.b) !== 'B');
            if (roster.some((r) => typeof r.name !== 'string' || !r.name)) why = 'the mesh before the cut cannot be bound to the roster: the roster names no slots';
            else if (stray) why = `the mesh before the cut: the observation of ${stray.a} and ${stray.b} is not a pair of the roster (one relay of side A, then one of side B)`;
          }
        }
      }
      if (why !== null) { rep.outcome = 'no-mesh'; rep.meshProblem = why; return rep; }
      rep.meshBefore = { crossPairs: m.crossPairs, mutual: m.mutual, pairs }; step('mesh before the cut', { crossPairs: m.crossPairs, mutual: m.mutual, pairObservations: pairs === null ? 0 : pairs.length });
    }
    frameTouched = true;
    await effect('control written', () => d.setControl({ ...(run.fault || {}), enabled: true, topics: [topic.prefix], syncTrace: true }, tok));
    const pre = await effect('preloaded', () => d.preload(run, tok));
    if (!Array.isArray(pre?.expectedKeys)) throw new Error('preload returned no expected keys');
    linkTouched = true;
    const cutAck = await effect('link cut', () => d.linkCut(run, tok));
    // R16: the cut is APPLIED at every relay, said by the driver, or there is no hold.
    if (cutAck?.acknowledged !== true) { rep.outcome = 'cut-unverified'; rep.cutProblem = cutAck?.problem ?? 'the cut was not acknowledged applied at every relay'; return rep; }
    let controlLost = null;
    // asked at every poll from the cut to the removal of the frame control, not only in the hold (Aster f3766708)
    const controls = async () => { await latch(); if (typeof d.controlCheck !== 'function' || !frameTouched) return; const c = await d.controlCheck(run); if (c?.ok !== true) throw new ControlLost(c?.problem ?? 'a control could not be read as written'); };
    const hold = await waitFor('the cut hold', async () => { await latch(); if (typeof d.controlCheck === 'function') { const c = await d.controlCheck(run); if (c?.ok !== true) { controlLost = c?.problem ?? 'a control could not be read as written'; return true; } } return !(await d.separated()); }, run.cutMs, run.checkMs ?? 1000, { anyTime: true });
    rep.controlWatched = typeof d.controlCheck === 'function';
    if (controlLost !== null) { rep.outcome = 'control-lost'; rep.controlProblem = controlLost; rep.afterMs = hold.ms; return rep; }
    if (hold.ok) { rep.outcome = 'separation-broken'; rep.afterMs = hold.ms; return rep; }
    step('cut held', { ms: hold.ms });
    // RUN 5 IS EMPTY: nothing is written; the driver only seats a subscriber on each side so that each side has a root.
    const wrote = run.empty === true ? await effect('seated, nothing written', () => d.seatEachSide(run, tok)) : await effect('written on each side', () => d.writeEachSide(run, tok));
    const expected = [...pre.expectedKeys, ...(run.empty === true ? [] : (Array.isArray(wrote?.keys) ? wrote.keys : []))];
    // R13: what was WRITTEN is a roster the driver hands back, side by side. Not a number the sheet hoped for.
    const keysOk = (a) => Array.isArray(a) && a.length >= 1 && a.every(isId);
    const sidesOk = run.empty === true ? true : keysOk(wrote?.keys) && keysOk(wrote?.bySide?.A) && keysOk(wrote?.bySide?.B) && canon([...wrote.bySide.A, ...wrote.bySide.B].sort()) === canon([...wrote.keys].sort());
    rep.expectedCount = new Set(expected).size;
    // R21: the ACTUAL counts, each against what the run states. A total that adds up from the wrong parts is not the run.
    const countProblems = [];
    if (Number.isInteger(run.preload) && pre.expectedKeys.length !== run.preload) countProblems.push(`the preload returned ${pre.expectedKeys.length} keys, the run states ${run.preload}`);
    const stated = writesOf(run);
    if (run.empty !== true && stated !== null) for (const s of ['A', 'B']) { const n = Array.isArray(wrote?.bySide?.[s]) ? wrote.bySide[s].length : 0; if (n !== stated[s]) countProblems.push(`side ${s} wrote ${n}, the run states ${stated[s]}`); }
    rep.countProblems = countProblems;
    rep.writeRosterOk = sidesOk && countProblems.length === 0 && expected.every(isId) && rep.expectedCount === expected.length && Number.isInteger(run.expectedMessages) && rep.expectedCount === run.expectedMessages;
    const two = await ask('the two roots', rootsNow);
    rep.rootsUnderCut = two.length; rep.oneRootPerSide = two.length === 2 && new Set(two.map((r) => r.side)).size === 2 && two.every((r) => r.side === 'A' || r.side === 'B');
    rep.rootIdsDistinct = two.length === 2 && two.every((r) => isId(r.id)) && p10(two[0].id) !== p10(two[1].id);
    if (!(two.length === 2 && rep.oneRootPerSide && rep.rootIdsDistinct)) { rep.outcome = 'no-split'; return rep; }
    rep.rootsUnderCutIds = two.map((r) => ({ id: p10(r.id), side: r.side }));
    // R12: with a roster, a root that is not one of the six on its own side is another node's root. The run measures nothing.
    const inRoster = Array.isArray(roster) ? true : null;                // rootsNow has already refused any other
    step('two roots read, one per side');
    // R23 (revision 8; Aster 1f121db7). THE EXPECTED ROOT is computed HERE, once, from the two claims as they stand under
    // the cut and before the release: full ids, epochs, the full topic id and the relays' region-roles setting, by the
    // kernel's own pairwise order (expected-root.mjs). What is missing makes it unproven. Nothing read later changes it.
    const claims = Object.freeze(two.map((r) => Object.freeze({ id: r.id, epoch: r.epoch })));
    const regionRoles = typeof d.regionRoles === 'function' ? await ask('the region-roles setting', () => d.regionRoles(run)) : undefined;
    const prediction = predictRoot({ topicId: topic.full, claims, regionRoles });
    claimWatch.frozen = claims; rep.claimChanged = false; rep.claimUnknown = false;
    rep.prediction = { proven: prediction.proven, rule: prediction.rule, versioned: prediction.versioned, why: prediction.why, winner: prediction.winner === null ? null : p10(prediction.winner), epochs: claims.map((c) => ({ id: p10(c.id), epoch: c.epoch ?? null })) };
    await ask('the controls before the release', controls);          // both controls as written, through the read of the split
    const rel = await ask('the release', () => d.linkRelease(run), true); rep.releasedAt = now();
    if (rel?.acknowledged !== true) { rep.outcome = 'release-unverified'; rep.releaseProblem = rel?.problem ?? 'not acknowledged at every relay'; return rep; }
    linkTouched = false; rep.assisted = rel.assisted === false ? false : rel.assisted === true ? true : null;   // R4: said, or unknown
    step('released and acknowledged', { assisted: rep.assisted });
    // FIRST the edge, THEN the root: two separate times.
    if (typeof d.edgeRestored !== 'function') rep.releaseToEdgeMs = null;
    else { const e = await waitFor('the first edge', async () => { await controls(); return d.edgeRestored(); }, run.edgeBudgetMs ?? run.budgetMs, run.pollMs ?? 250); rep.releaseToEdgeMs = e.ok ? e.ms : null; if (!e.ok) { rep.outcome = 'timeout'; rep.timeoutAt = 'no edge between the groups'; } else step('first edge restored', { ms: e.ms }); }
    if (rep.outcome !== 'timeout') {
      // R5: the sample that first shows one root is the one kept. It is not read again.
      let sole = null, soleEpoch;
      const one = await waitFor('one root', async () => { await controls(); const r = await rootsNow(); if (r.length === 1 && isId(r[0].id)) { sole = r[0].id; soleEpoch = r[0].epoch; return true; } return false; }, run.budgetMs, run.pollMs ?? 250);
      if (!one.ok) { rep.outcome = 'timeout'; rep.timeoutAt = 'no single root'; }
      else {
        rep.edgeToRootMs = one.ms; step('one root', { ms: rep.edgeToRootMs });
        let steady = true;
        const watch = (what, ms) => waitFor(what, async () => { await controls(); const r = await rootsNow(); if (r.length !== 1 || r[0].id !== sole) { steady = false; return true; } return false; }, ms, run.pollMs ?? 250, { anyTime: true });
        let settled = null, clean = null;
        if (run.settleMs > 0) { settled = await watch('the settle', run.settleMs); step('settled under the fault'); }
        if (steady) { await removeControl(); if (run.cleanMs > 0) { clean = await watch('the clean interval', run.cleanMs); step('clean interval'); } }
        rep.stable = steady; rep.soleRoot = sole;
        rep.rosterOk = inRoster === null ? null : member(sole) !== null;
        rep.watchWindowsOk = steady && run.settleMs > 0 && run.cleanMs > 0 && settled?.ok === false && settled.ms >= run.settleMs && clean?.ok === false && clean.ms >= run.cleanMs;
        // R23: the survivor against the prediction made before the release. A prediction that is unproven, or that came
        // from an unversioned claim (epoch 0: the distance fallback, not the versioned merge this trial is of), opens nothing.
        rep.expectedRootOk = prediction.proven === true && prediction.versioned === true && prediction.winner === sole;
        // flagged apart: the survivor's claim is not the one that was frozen (its epoch moved between the cut and the read)
        rep.claimChanged = claimWatch.changed; rep.claimUnknown = claimWatch.unknown;   // as read so far; the watch below goes on
        rep.outcome = steady ? 'converged' : 'unstable';
      }
    }
    if (frameTouched) await removeControl();
    // EVIDENCE. A run is scored whatever its outcome, and every gap in the evidence is carried.
    const ev = await ask('the evidence', () => d.evidence(run));
    rep.evidenceComplete = ev?.complete === true; rep.evidenceProblems = ev?.problems ?? ['the evidence driver returned nothing'];
    // R19 (revision 6). BOTH streams are bound before anything is scored: a row is of THIS run (when the run has an id), from a
    // relay of the roster (when there is one), of this topic. A row that is not, is not read: it cannot stretch a round, and it
    // cannot make one.
    const names = Array.isArray(roster) ? new Set(roster.map((r) => r.name)) : null;
    // R20 (revision 7): with a roster, a row of EITHER stream must name the relay whose file it came from, and that relay must be one of the six.
    const mineRow = (r, relay) => (runId === null || r.runId === runId) && (names === null || (typeof relay === 'string' && names.has(relay)));
    // ROUND IDENTITY. Both logs write the first 8 hex of a round id that is 32 hex long, so a short id proves nothing by itself.
    // The evidence carries the FULL ids of this run's rounds, captured before they were cut (ev.fullRounds). Each must be 32 hex
    // (a dated id carries a suffix after a dash). Its own first 8 hex is derived HERE, not taken from anyone's map. A short id
    // resolves when exactly one full id of the run begins with it. Anything else is unresolved, and unresolved is unproven.
    // The list must be CLEAN to be used: one entry that is not a well-formed full id and none of it is trusted.
    const FULL = /^[0-9a-f]{32}(-[0-9a-z]{1,11})?$/, given = Array.isArray(ev?.fullRounds) ? ev.fullRounds : [], fullRoundsClean = given.length > 0 && given.every((c) => typeof c === 'string' && FULL.test(c)), fulls = fullRoundsClean ? [...new Set(given)] : [];
    const fullOf = (c) => { if (typeof c !== 'string' || !/^[0-9a-f]{8,}/.test(c)) return null; if (fulls.includes(c)) return c; if (!/^[0-9a-f]{8}$/.test(c)) return null; const m = fulls.filter((f) => f.startsWith(c)); return m.length === 1 ? m[0] : null; };
    const rawRows = ev?.rows ?? [];
    // a kernel row keeps its place in the score whatever its round id; its id is replaced by the full one when that is known
    const rows = rawRows.filter((r) => mineRow(r, r.relay)).map((r) => (isId(r.ctx?.corr) && fullOf(r.ctx.corr) ? { ...r, ctx: { ...r.ctx, corr: fullOf(r.ctx.corr) } } : r));
    const faultAll = (ev?.faultRows ?? []).filter((r) => r.topic === topic.prefix && mineRow(r, r.relay));
    // decisions and outcomes apart: an OUTCOME row is what the route answered for one emission of one relay (revision 7)
    // R24 (revision 9; Aster 05f4bcea). THREE CLASSES of frame row: a DECISION (an emission the switch shaped or passed, with an
    // emission id), its OUTCOME, and PASSIVE TRACE (an ordinary pull, answer or replication the switch only recorded: no round, no
    // emission id, `trace` or why "sync-trace"). Trace is counted on its own and is never a hand-over frame.
    const isTrace = (r) => r.trace === true || r.why === 'sync-trace';
    const fault = faultAll.filter((r) => r.action !== 'outcome'), outcomes = faultAll.filter((r) => r.action === 'outcome');
    rep.traceFrames = faultAll.filter(isTrace).length;
    const rounds = scoreRounds(rows).filter((r) => r.topic === topic.prefix);
    rep.rounds = rounds; rep.summary = summarize(rounds); rep.fault = faultSummary(fault);
    rep.rowsRead = { observations: rows.length, notOfThisRun: rawRows.length - rows.length, fullRounds: fulls.length };
    rep.discardedAtRemoval = rep.fault.delay.discarded;
    const late = new Set(rows.filter((r) => r.ctx?.topic === topic.prefix && r.ev === 'merge-complete' && r.t >= (rep.controlRemovedAt ?? Infinity)).map((r) => r.ctx.corr));
    const doneUnder = rounds.filter((r) => r.end === 'complete' && !late.has(r.corr));
    rep.completedAfterFault = late.size; rep.completedUnderFault = doneUnder.length;
    // Both directions between the TWO ROOTS, on ONE round that completed under the control. "pass" and "release" say a frame was
    // SENT. That it arrived is shown by the round completing, not by the row.
    const [ra, rb] = two.map((r) => r.id), w0 = rep.releasedAt, w1 = rep.controlRemovedAt;
    const inWin = (t) => Number.isFinite(t) && Number.isFinite(w0) && Number.isFinite(w1) && t >= w0 && t <= w1;
    const mine = rows.filter((r) => r.ctx?.topic === topic.prefix && isId(r.ctx?.corr));
    const slack = Number.isFinite(run.clockSlackMs) ? run.clockSlackMs : 0;
    // THE SPAN of a round: ONE offer row and ONE completion row, both inside the window. Two of either and no span can be named.
    let ambiguousRounds = 0;
    const span = (c) => { const o = mine.filter((r) => r.ctx.corr === c && r.ev === 'merge-offer'), k = mine.filter((r) => r.ctx.corr === c && r.ev === 'merge-complete'); if (o.length > 1 || k.length > 1) { ambiguousRounds++; return null; } return o.length === 1 && k.length === 1 && inWin(o[0].t) && inWin(k[0].t) && o[0].t <= k[0].t ? [o[0].t - slack, k[0].t + slack] : null; };
    const spans = new Map(doneUnder.map((r) => r.corr).filter((c) => fulls.includes(c)).map((c) => [c, span(c)]).filter(([, sp]) => sp !== null));
    // A 250 ms slack needs millisecond rows: every relay's kernel rows must have come from its observation log, and the evidence must say so.
    const msSources = !!ev?.sources && typeof ev.sources === 'object' && (names === null ? Object.values(ev.sources) : [...names].map((n) => ev.sources[n])).every((x) => x === 'obs') && Object.keys(ev.sources).length > 0;
    // WHAT IS MEASURED: a hand-over frame that the switch handed to the route AND that the route reported taken. A pass or a
    // release alone is a decision. It counts when an outcome row of the SAME relay and emission says consumed. Arrival at the
    // far node is not claimed here; the round completing is the evidence for that.
    const key = (r) => `${r.relay}#${r.eid}`, taken = new Set(outcomes.filter((r) => r.result === 'consumed' && Number.isInteger(r.eid)).map(key));
    // THE QUEUE, by emission and not by count: every delay has exactly one end (a release or a discard) and every end has its delay.
    const by = new Map(); for (const r of fault) { if (!['delay', 'release', 'discard'].includes(r.action)) continue; const k = Number.isInteger(r.eid) ? key(r) : `?${by.size}`; const e = by.get(k) ?? { delay: 0, end: 0 }; if (r.action === 'delay') e.delay++; else e.end++; by.set(k, e); }
    const queueProblems = [...by.values()].filter((e) => e.delay !== 1 || e.end !== 1).length;
    // R22 (revision 8; Aster 2cb5cf19 finding 2). ONE LIFECYCLE PER EMISSION. The rows of one (relay, eid) are read in
    // their file's own order (`seq` from the reader; the order given, without it) and must be ONE of: pass; delay then
    // release; delay then discard; drop; a delay still waiting. Its decisions agree on type, endpoints and round. It has at
    // most one outcome, after its send, of the send's type; a discarded or dropped emission has none. A hand-over pass or
    // release carries the FULL round id, well formed, and its short id is that id's first 8 hex (or the full id itself). An emission that breaks any of this is a
    // lifecycle problem, and ONE problem anywhere shuts the item: evidence that contradicts itself proves nothing.
    const place = new Map(faultAll.map((r, i) => [r, Number.isInteger(r.seq) ? r.seq : i])), ems = new Map();
    for (const r of faultAll) { if (isTrace(r) || !Number.isInteger(r.eid)) continue; const k = key(r); if (!ems.has(k)) ems.set(k, []); ems.get(k).push(r); }
    let lifecycleProblems = 0; const counted = [];
    for (const rows of ems.values()) {
      rows.sort((a, b) => place.get(a) - place.get(b));
      const dec = rows.filter((r) => r.action !== 'outcome'), outs = rows.filter((r) => r.action === 'outcome');
      const agree = (f) => new Set(dec.map((r) => String(r[f] ?? ''))).size <= 1;
      const send = dec.find((r) => r.action === 'pass' || r.action === 'release') ?? null;
      let okL = ['pass', 'delay>release', 'delay>discard', 'drop', 'delay'].includes(dec.map((r) => r.action).join('>')) && agree('type') && agree('from') && agree('to') && agree('corr') && agree('corrFull') && outs.length <= 1;
      if (okL && outs.length === 1) okL = send !== null && place.get(outs[0]) > place.get(send) && outs[0].type === send.type;
      const handover = send !== null && send.corr && send.sync !== true && HANDOVER_TYPES.includes(send.type);
      if (okL && handover) okL = typeof send.corrFull === 'string' && FULL.test(send.corrFull) && (send.corr === send.corrFull.slice(0, 8) || send.corr === send.corrFull);   // the short id is the first 8 hex, or the full id itself: 1 or 7 characters name no round
      if (!okL) lifecycleProblems++; else if (handover && outs.length === 1 && outs[0].result === 'consumed') counted.push(send);
    }
    const sent = counted;
    // a SENT frame is evidence only from its sender's own file: the row's relay must be the roster member the row's `from` resolves to
    let wrongSource = 0;
    const fromOwnFile = (r) => { if (!Array.isArray(roster)) return true; const id = unshort(r.from), own = id !== null && roster.find((m) => m.id === id)?.name === r.relay; if (!own) wrongSource++; return own; };
    const left = sent.filter((r) => inWin(r.at) && fromOwnFile(r)).map((r) => { const c = fulls.includes(r.corrFull) ? r.corrFull : null, sp = c ? spans.get(c) : null; return { corr: c !== null && sp && r.at >= sp[0] && r.at <= sp[1] ? c : null, from: unshort(r.from), to: unshort(r.to) }; });
    const both = msSources && queueProblems === 0 && lifecycleProblems === 0 ? [...spans.keys()].find((c) => left.some((r) => r.corr === c && r.from === ra && r.to === rb) && left.some((r) => r.corr === c && r.from === rb && r.to === ra)) : undefined;
    rep.twoWayFrames = both !== undefined; rep.twoWayRound = both ?? null;
    rep.twoWayWindow = { from: w0 ?? null, to: w1 ?? null, sentRows: sent.length, fullRounds: fulls.length, spans: spans.size, ambiguousRounds, msSources, wrongSource, taken: sent.length, queueProblems, lifecycleProblems, fullRoundsClean, runBound: runId !== null, outside: sent.length - left.length, unresolved: left.filter((r) => r.corr === null || r.from === null || r.to === null).length };
    rep.replicaFrames = fault.filter((r) => r.replicate === true).length; rep.syncFrames = fault.filter((r) => r.sync === true && r.replicate !== true).length;
    rep.verdicts = { sendGap15s: judge(rep.summary.largest.sendGap, 15_000), applyGap15s: judge(rep.summary.largest.applyGap, 15_000) };
    // R27 (revision 10; Aster f2f17427). The reconciliation is TOLD which root must stand: the survivor this run predicted and
    // read as sole. And the reader's DEPARTURE is tracked from here: a reader that joined and is not known to have left is a
    // failure of the clean-up, whatever else the run did.
    const survivor = isId(rep.soleRoot) && rep.expectedRootOk === true ? rep.soleRoot : (isId(rep.soleRoot) ? rep.soleRoot : null);
    // `called` is set only when the driver is really entered: a stop asked before the call leaves it not-called.
    try { rep.reconcile = await ask('the reconciliation', () => { readerState = 'called'; return d.reconcile(run, expected, tok, { survivor }); }, true); }   // a reader node joins: a write
    catch (e) { if (readerState === 'called') readerState = e?.readerLeft === true ? 'left' : 'unverified'; throw e; }
    if (readerState === 'called') readerState = rep.reconcile?.joined === true ? (rep.reconcile.left === true ? 'left' : 'unverified') : 'left';
    // R9: the run states its reader, and the gate needs THAT reader. Nothing stated is nothing shown.
    const want = run.reader, got = rep.reconcile;
    rep.readerAsStated = !!want && !!got && Number.isInteger(want.rank) && got.readerRank === want.rank && typeof want.serves === 'boolean' && got.readerServes === want.serves && want.sameRegion === true && got.readerSameRegion === true && want.fullMesh === true && got.readerFullMesh === true;
    // R30 (Orion 7746a08b, Aster f2f17427). THE READER'S RANK IS COMPUTED HERE, not taken on the reader's word: seven distinct
    // full ids, the six of the frozen roster and the reader's own, ordered by unsigned XOR distance to the frozen full topic.
    // Rank 1 is the nearest. A gated run needs the computed rank to be the run's AND to be what the reader reports.
    if (run.gate === true && got) {
      const FULLID = /^[0-9a-f]{66}$/, rid = typeof got.readerId === 'string' ? got.readerId.toLowerCase() : null, six = Array.isArray(roster) ? roster.map((x) => String(x.id).toLowerCase()) : [];
      let why = null; rep.readerRankComputed = null;
      if (typeof topic.full !== 'string') why = 'no full topic id to measure the reader against';
      else if (six.length !== 6 || !six.every((x) => FULLID.test(x)) || new Set(six).size !== 6) why = 'the roster does not hold six distinct full ids';
      else if (rid === null || !FULLID.test(rid)) why = 'the reader reported no full 66-hex id of its own';
      else if (six.includes(rid)) why = 'the reader reported the id of one of the six relays';
      else {
        const t = BigInt('0x' + topic.full), dist = (h) => BigInt('0x' + h) ^ t, mine = dist(rid);
        rep.readerRankComputed = 1 + six.filter((x) => dist(x) < mine).length;
        if (rep.readerRankComputed !== want?.rank) why = `the reader's rank is computed ${rep.readerRankComputed} of 7, the run states ${want?.rank ?? 'none'}`;
        else if (got.readerRank !== rep.readerRankComputed) why = `the reader reports ${got.readerRank ?? 'no rank'} and its rank is computed ${rep.readerRankComputed} of 7`;
      }
      if (why !== null) { rep.readerRankProblem = why; rep.readerAsStated = false; }
    }
    rep.replayInLimit = !!want && !!got && Number.isFinite(want.replayBudgetMs) && Number.isFinite(got.replayMs) && got.replayMs >= 0 && got.replayMs <= want.replayBudgetMs;
    rep.winnerHeld = !!got && isId(rep.soleRoot) && got.winnerAtJoin === rep.soleRoot && got.winnerAtExit === rep.soleRoot && got.winnerSteady === true;   // steady: at EVERY sample, not only the two ends
    // R4: separation for the WHOLE cut, asked after the release was acknowledged. No answer is a bad answer, and so is no count.
    if (typeof d.suspect !== 'function') { rep.suspect = true; rep.suspectWhy = ['no suspect driver: separation is unproven']; }
    else {
      const s = await ask('the separation check', () => d.suspect(run, { cutAt: rep.steps.find((x) => x.name === 'link cut').at, releasedAt: rep.releasedAt })); const why = [];
      if (!s || s.known !== true) why.push('the check could not answer');
      else for (const [k, word] of [['rebinds', 'cut at a bind'], ['unbound', 'unbound channel(s) to a cut node'], ['paths', 'path(s) between the groups']]) { if (!Number.isInteger(s[k]) || s[k] < 0) why.push(`the check gave no count of ${k}`); else if (s[k] > 0) why.push(`${s[k]} ${word}`); }
      rep.suspect = why.length > 0; rep.suspectWhy = why;
    }
    await guard(); due('the end of the run');                           // R1, R6: once more before the run may report
    { const g = mono() - lastStop; if (g > maxStopGap) maxStopGap = g; }
    rep.maxStopGapMs = maxStopGap; rep.stopGapOk = Number.isFinite(run.stopGapMs) && maxStopGap <= run.stopGapMs;
    return rep;
  } catch (e) {
    if (e instanceof Stop) { rep.outcome = 'stopped'; rep.stop = e.message; }
    else if (e instanceof ControlLost) { rep.outcome = 'control-lost'; rep.controlProblem = e.message; }
    else if (e instanceof Released) { rep.priorOutcome = rep.outcome; rep.outcome = 'watchdog-released'; rep.watchdog = e.message; rep.writesBeforeRelease = opsBegun; rep.writesAfterRelease = opsAfterRelease; }   // operations a driver had begun when the release was seen, and after
    else if (e instanceof Foreign) { rep.outcome = 'foreign-root'; rep.rosterOk = false; rep.rosterProblem = e.message; }
    else if (e instanceof Deadline) { rep.priorOutcome = rep.outcome; rep.outcome = 'deadline'; rep.deadline = e.cap !== null ? `${e.message} did not answer inside the ${e.cap} ms a single call has` : `the run's bound of ${bound - reserve} ms passed at ${e.message}`; }
    else { rep.outcome = 'error'; rep.error = String(e?.message || e); }
    return rep;
  } finally {                                                          // R2, inside its own reserve
    // R10: ONE deadline for the whole clean-up. From here no token of the run is live.
    phase = 'cleanup';
    const problems = [], cms = Math.max(1, run.cleanupMs ?? 30_000), by = mono() + cms, lateBy = () => mono() > by;
    if (readerState === 'called') readerState = 'unverified';             // the reconciliation was entered and never settled: nobody saw the reader leave
    rep.readerDeparture = readerState; if (readerState === 'unverified') problems.push('the reader joined and is not known to have left the mesh');
    // An abandoned call may still be about to write. Wait for it, inside half the reserve, so that the release comes AFTER it.
    if ([...open].some((o) => o.writes)) { let timer = null; await Promise.race([Promise.all([...open].filter((o) => o.writes).map((o) => o.done)), new Promise((r) => { timer = setTimeout(r, Math.max(1, Math.min(cms / 2, 2 ** 31 - 1))); })]); clearTimeout(timer); }
    const NOT = 'not answered in the clean-up reserve', latched = [...open].filter((o) => o.writes), hadFrame = frameTouched, hadLink = linkTouched;   // R14
    if (frameTouched) { try { const r = await bounded(Promise.resolve().then(() => d.clearControl()), by - mono(), hard, NOT); if (r?.acknowledged !== true) problems.push('frame control not acknowledged removed: ' + (r?.problem ?? 'no acknowledgement')); else if (lateBy()) problems.push('frame control removed after the clean-up deadline'); else step('control removed (clean-up)'); } catch (e) { problems.push('frame control not removed: ' + String(e?.message || e)); } }
    if (linkTouched) { try { const r = await bounded(Promise.resolve().then(() => d.linkRelease(run)), by - mono(), hard, NOT); if (r?.acknowledged !== true) problems.push('link cut not acknowledged released: ' + (r?.problem ?? 'no acknowledgement')); else if (lateBy()) problems.push('link cut released after the clean-up deadline'); else step('released and acknowledged (clean-up)'); } catch (e) { problems.push('link cut not released: ' + String(e?.message || e)); } }
    // R14: a writer that was still running at the drain cutoff may have written AFTER the disables above. Wait for it inside
    // what is left of the reserve. If it settles, every control is disabled and acknowledged ONCE MORE. If it does not, it is
    // named below and the clean-up is not vouched for.
    let redone = false;
    if (latched.length) {
      let timer = null; await Promise.race([Promise.all(latched.map((o) => o.done)), new Promise((r) => { timer = setTimeout(r, Math.max(1, Math.min(by - mono(), 2 ** 31 - 1))); })]); clearTimeout(timer);
      if (!latched.some((o) => open.has(o))) {
        redone = true;
        try { const r = await bounded(Promise.resolve().then(() => d.clearControl()), by - mono(), hard, NOT); if (r?.acknowledged !== true) problems.push('frame control not acknowledged removed after a late writer: ' + (r?.problem ?? 'no acknowledgement')); else if (lateBy()) problems.push('frame control removed after the clean-up deadline'); } catch (e) { problems.push('frame control not removed after a late writer: ' + String(e?.message || e)); }
        try { const r = await bounded(Promise.resolve().then(() => d.linkRelease(run)), by - mono(), hard, NOT); if (r?.acknowledged !== true) problems.push('link cut not acknowledged released after a late writer: ' + (r?.problem ?? 'no acknowledgement')); else if (lateBy()) problems.push('link cut released after the clean-up deadline'); } catch (e) { problems.push('link cut not released after a late writer: ' + String(e?.message || e)); }
      }
    }
    for (const o of open) if (o.writes) problems.push(`a driver call that writes was abandoned and is still running: ${o.what}. What it writes from here is not accounted for`);
    rep.cleanup = { ok: problems.length === 0, problems, abandoned: [...new Set([...latched, ...open].map((o) => o.what))], redone };
    if (!rep.cleanup.ok) { rep.priorOutcome = rep.outcome; rep.outcome = 'cleanup-failed'; }
    if (rep.outcome === null) rep.outcome = 'error';
    rep.elapsedMs = mono() - m0; rep.boundMs = bound;
    rep.withinBound = rep.outcome !== 'deadline' && rep.priorOutcome !== 'deadline' && rep.elapsedMs <= bound;
    rep.usable = rep.evidenceComplete === true && rep.suspect === false && rep.cleanup.ok && rep.withinBound;   // may its figures be quoted at all
    // R28: the last look at the latch, after the clean-up and before the gate.
    if (typeof d.released === 'function' && rep.outcome !== 'watchdog-released') { let r = null; const lms = Math.max(1, Math.min(callMs, run.cleanupMs ?? 30_000)), tl = mono(); try { r = await bounded(Promise.resolve().then(() => d.released(run)), lms, hard, 'the release latch'); if (!r && mono() - tl > lms) r = 'the release latch could not be read (it answered late)'; } catch (e) { r = `the release latch could not be read (${e instanceof Deadline ? 'it did not answer in time' : String(e?.message || e).slice(0, 60)})`; }
      if (r) { rep.priorOutcome = rep.outcome; rep.outcome = 'watchdog-released'; rep.watchdog = typeof r === 'string' ? r : (typeof r?.why === 'string' ? r.why : 'the release watchdog released this run'); } }
    rep.gate = gateOf(rep);
    rep.endedAt = now();
    closed = true;
  }
}

const ENDS_SHEET = new Set(['stopped', 'error', 'separation-broken', 'cleanup-failed', 'release-unverified', 'deadline', 'foreign-root', 'cut-unverified', 'control-lost', 'no-mesh']);

/**
 * The whole sheet. Refuses without a clean preflight.
 * mode 'real' (the default): ONE run, RUN0 as it stands, under SHEET0's limits, approved for the preflight's run id and the
 *   baseline digest (R8, R13). A driver that does not return is abandoned whatever `hard` says.
 * mode 'sim': any runs, and the result clears nothing.
 */
export async function runSheet(sheet, d, { now = () => Date.now(), mono = () => performance.now(), sleep, pre, mode = 'real', hard = false } = {}) {
  const out = { startedAt: now(), mode, runs: [], ended: null };
  const m0 = mono();
  if (mode === 'real') hard = true;                                    // R13
  const rest = () => (mode === 'real' ? [RUN0] : sheet.runs).slice(out.runs.length).map((r) => r.id);
  const refuse = (problems) => { out.ended = 'refused'; out.problems = problems; out.clearance = { ok: false, why: ['the sheet was refused'] }; return out; };
  if (mode !== 'real' && mode !== 'sim') return refuse([`mode ${mode}: only real and sim exist`]);
  if (!pre || pre.ok !== true) return refuse(pre?.problems ?? ['no preflight']);
  if (typeof d.betweenRuns !== 'function') return refuse(['no between-runs check (the gateway ping) is wired']);
  if (typeof d.stopCheck !== 'function') return refuse(['no live stop driver is wired']);
  if (mode === 'real') {                                               // R8, before any effect
    const p = [], r0 = sheet.runs?.[0];
    if (sheet.runs?.length !== 1) p.push(`real mode runs ONE run; this sheet lists ${sheet.runs?.length ?? 0}`);
    if (r0?.id !== '0') p.push(`real mode runs run 0; this sheet starts with ${r0?.id ?? 'nothing'}`);
    if (r0?.gate !== true || r0?.readback !== true) p.push('run 0 must be marked gate and readback');
    if (!isId(pre.runId)) p.push('the preflight names no run id');
    if (!sheet.approval || sheet.approval.run !== '0' || !isId(sheet.approval.by) || sheet.approval.runId !== pre.runId) p.push('no approval of run 0 for this run id');
    // R13: the run that was approved is RUN0 under SHEET0, on this build and these six slots. Anything else is another run.
    const drift = r0 ? Object.keys({ ...RUN0, ...r0 }).filter((k) => canon(r0[k]) !== canon(RUN0[k])) : [];
    if (drift.length) p.push(`run 0 is not the approved run: ${drift.join(', ')} differ${drift.length === 1 ? 's' : ''} from the baseline`);
    for (const k of Object.keys(SHEET0)) if (sheet[k] !== SHEET0[k]) p.push(`the sheet's ${k} is ${sheet[k] ?? 'not stated'}, the baseline says ${SHEET0[k]}`);
    if (!Array.isArray(pre.roster) || pre.roster.length !== 6) p.push('the preflight returned no roster of six relays');
    if (!isId(pre.build)) p.push('the preflight names no build');
    if (sheet.approval && sheet.approval.baseline !== baselineDigest(pre)) p.push('the approval is not of this baseline, build and six slots');
    if (typeof d.controlCheck !== 'function') p.push('no check of the controls during the hold is wired');
    if (typeof d.baselineMesh !== 'function') p.push('no read of the mesh before the cut is wired');
    if (typeof d.released !== 'function') p.push('no read of the watchdog\'s release latch is wired');
    if (p.length) return refuse(p);
  }
  // R15: from here real mode reads its own constants and a frozen copy of the roster. The caller's sheet and preflight are not read again.
  const real = mode === 'real';
  const runs = real ? [RUN0] : [...sheet.runs], lim = real ? SHEET0 : { wallBudgetMs: sheet.wallBudgetMs, cleanupMs: sheet.cleanupMs, betweenMs: sheet.betweenMs };
  const roster = !Array.isArray(pre.roster) ? null : real ? freeze(pre.roster.map((r) => ({ name: r.name, id: r.id, side: r.side }))) : pre.roster,   // a sim may redraw its sides per topic; real mode may not
        runId = isId(pre.runId) ? pre.runId : null;
  try {
    for (const run of runs) {
      // The check between runs is a driver like any other: bounded, and a throw from it is an answer.
      let b = null; const bms = Math.max(1, lim.betweenMs ?? SHEET0.betweenMs), tb = mono();
      try { b = await bounded(Promise.resolve().then(() => d.betweenRuns()), bms, hard, `not answered in ${bms} ms`); if (!b && mono() - tb > bms) b = `answered after its ${bms} ms`; } catch (e) { b = 'the check between runs failed: ' + String(e?.message || e); }
      if (b) { out.ended = 'stopped'; out.stop = String(b); out.notRun = rest(); break; }
      if (mono() - m0 + worstCaseMs(run) > lim.wallBudgetMs) { out.ended = 'budget'; out.notRun = rest(); break; }
      const r = await runOne(run, d, { now, mono, sleep, hard, roster, runId: real ? runId : null });
      out.runs.push(r);
      if (ENDS_SHEET.has(r.outcome)) { out.ended = r.outcome; out.stop = r.stop ?? r.error ?? r.deadline ?? r.cleanup?.problems ?? r.releaseProblem ?? null; out.notRun = rest(); break; }
      if (mono() - m0 > lim.wallBudgetMs) { out.ended = 'over-budget'; out.notRun = rest(); break; }
      if (run.gate === true && r.gate.ok !== true) { out.ended = 'gate'; out.gateMissing = r.gate.missing; out.notRun = rest(); break; }
      if (run.readback === true) { out.ended = 'readback'; out.notRun = rest(); break; }   // run 0 alone: stop and wait for a new word
    }
    if (!out.ended) out.ended = 'complete';
  } finally {
    // Whatever happened above, ask for both controls gone once more. ONE deadline for the two calls (R10).
    const problems = [], lim2 = mode === 'real' ? SHEET0 : sheet, cms = Math.max(1, lim2.cleanupMs ?? SHEET0.cleanupMs), by = mono() + cms, NOT = 'not answered in the clean-up reserve';
    try { const r = await bounded(Promise.resolve().then(() => d.clearControl()), by - mono(), hard, NOT); if (r?.acknowledged !== true) problems.push('frame control: ' + (r?.problem ?? 'no acknowledgement')); else if (mono() > by) problems.push('frame control: removed after the clean-up deadline'); } catch (e) { problems.push('frame control: ' + String(e?.message || e)); }
    try { const r = await bounded(Promise.resolve().then(() => d.linkRelease(null)), by - mono(), hard, NOT); if (r?.acknowledged !== true) problems.push('link cut: ' + (r?.problem ?? 'no acknowledgement')); else if (mono() > by) problems.push('link cut: released after the clean-up deadline'); } catch (e) { problems.push('link cut: ' + String(e?.message || e)); }
    out.finalCleanup = { ok: problems.length === 0, problems }; out.endedAt = now(); out.elapsedMs = mono() - m0;
    if (!out.finalCleanup.ok && out.ended !== 'cleanup-failed') { out.priorEnded = out.ended; out.ended = 'cleanup-failed'; out.stop = problems; }   // R2
    const why = [];
    if (mode !== 'real') why.push('a sim sheet clears nothing');
    if (out.ended !== 'readback') why.push(`the sheet ended as ${out.ended}`);
    if (out.runs.length !== 1 || out.runs[0]?.gate?.ok !== true) why.push('run 0 did not pass its gate');
    if (!out.finalCleanup.ok) why.push('the last clean-up was not acknowledged');
    if (!(out.elapsedMs <= lim2.wallBudgetMs)) why.push('the sheet ran past its wall budget');
    if (out.runs[0] && out.runs[0].cleanup?.ok !== true) why.push("the run's own clean-up was not clean; the sheet's last clean-up is recovery and does not stand in for it");
    const sheetBound = ((mode === 'real' ? [RUN0] : sheet.runs) ?? []).reduce((a, r) => a + worstCaseMs(r) + Math.max(1, lim2.betweenMs ?? SHEET0.betweenMs), 0) + cms;
    out.boundMs = sheetBound; if (!(out.elapsedMs <= sheetBound)) why.push(`the sheet took ${Math.round(out.elapsedMs)} ms against a bound of ${sheetBound} ms`);
    out.clearance = { ok: why.length === 0, why };
  }
  return out;
}
