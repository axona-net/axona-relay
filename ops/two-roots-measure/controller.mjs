// two-roots-measure / controller.mjs  (revision 3: Aster 51e2b276, c21060d0, 709b3341; Orion 029757a1)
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
// =====================================================================
import { scoreRounds, summarize, faultSummary, judge } from './score.mjs';

const isId = (x) => typeof x === 'string' && x.length > 0;
const p10 = (x) => String(x).slice(0, 10);

/** What must be true before run 0. Returns { ok, problems, runId }: any problem refuses the sheet. */
export function preflight({ relays = [], statusOf, linkStatusOf, nodeIdOf, record, manifest, watchdog, alive = () => false, startOf = () => null, health = [], requireHealth = [], expectBuild = null, expectRelays = 6, now = () => Date.now(), maxStatusAgeMs = 60_000 } = {}) {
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
    }
  }
  // The two-way test matches fault rows by the first 10 hex of a node id (Orion e9310bbe): six ids, six different prefixes.
  const prefixes = new Map();
  for (const n of new Set(names)) {
    const id = typeof nodeIdOf === 'function' ? nodeIdOf(n) : null;
    if (!isId(id) || !/^[0-9a-f]{10,}$/.test(id)) { problems.push(`${n}: no node id`); continue; }
    const p = p10(id);
    if (prefixes.has(p)) problems.push(`${n}: its node id shares its first 10 hex with ${prefixes.get(p)}`); else prefixes.set(p, n);
  }
  if (requireHealth.length === 0) problems.push('no health check is required by name');
  for (const h of requireHealth) { const got = health.find((x) => x.name === h); if (!got) problems.push(`health ${h}: no result`); else if (got.code !== 200) problems.push(`health ${h}: ${got.code}, not 200`); }
  return { ok: problems.length === 0, problems, runId };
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
    'hand-over frames went in both directions between the two roots on one completed round': rep.twoWayFrames === true,
    'a round completed while the control was on': rep.completedUnderFault >= 1,
    'no frame was discarded when the control was removed': rep.discardedAtRemoval === 0,
    'the single root stayed through the settle and the clean interval': rep.stable === true,
    'the settle and the clean interval were both longer than zero and were watched whole': rep.watchWindowsOk === true,
    'the remaining root is the expected one': rep.expectedRootOk === true,
    'the root holds exactly the union of ids, read from the root itself': rep.reconcile?.exactUnion === true && rep.reconcile?.unionSource === 'winner',
    'a fresh reader replayed every id once': rep.reconcile?.freshReplayFull === true,
    'no second root was claimed while the reader read or after it left, the reader counted': rep.reconcile?.readerHeldRoot === false && rep.reconcile?.rootsDuringReplay === 1 && rep.reconcile?.rootsAfterReader === 1,
    'every log was read whole': rep.evidenceComplete === true,
    'separation was shown for the whole cut': rep.suspect === false,
    'both controls were removed and acknowledged': rep.cleanup?.ok === true,
  };
  const missing = Object.entries(need).filter(([, v]) => v !== true).map(([k]) => k);
  return { ok: missing.length === 0, missing };
}

export const worstCaseMs = (run) => (run.setupMs ?? 0) + run.cutMs + (run.edgeBudgetMs ?? run.budgetMs) + run.budgetMs + (run.settleMs ?? 0) + (run.cleanMs ?? 0) + (run.probeMs ?? 0) + (run.cleanupMs ?? 0);

class Stop extends Error {}
class Deadline extends Error {}
const realSleep = (ms) => new Promise((r) => setTimeout(r, ms));
// With hard:true a call that has not returned by `ms` of REAL time is abandoned. Its promise is left to settle on its own
// and its value is never read. Without hard the call is awaited and the bound is read from the clock when it returns.
function bounded(promise, ms, hard, what) {
  if (!hard) return promise;
  let timer = null;
  const late = new Promise((_, rej) => { timer = setTimeout(() => rej(new Deadline(what)), Math.max(1, ms)); });
  promise.catch(() => {});
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

/** One run. Never throws. Always returns a report with `outcome`, `cleanup` and `gate`. */
export async function runOne(run, d, { now = () => Date.now(), mono = () => performance.now(), sleep = realSleep, hard = false } = {}) {
  const rep = { id: run.id, kind: run.kind, startedAt: now(), outcome: null, steps: [], suspect: null, evidenceComplete: null };
  let closed = false;                                                  // R6: nothing is written to a report once it is handed back
  const step = (name, extra = {}) => { if (!closed) rep.steps.push({ name, at: now(), ...extra }); };
  let frameTouched = false, linkTouched = false, stopped = null;
  const m0 = mono(), bound = worstCaseMs(run), reserve = run.cleanupMs ?? 0, deadlineAt = m0 + bound - reserve;
  const due = (what) => { if (!(mono() <= deadlineAt)) throw new Deadline(what); };
  const guard = async () => { if (stopped) throw new Stop(stopped); const s = await bounded(Promise.resolve().then(() => d.stopCheck()), deadlineAt - mono(), hard, 'the stop check'); if (s) { stopped = String(s); throw new Stop(stopped); } };   // R1
  // EVERY driver call of the measurement goes through here: a stop is asked first, and the bound is read after.
  const ask = async (what, fn) => { await guard(); due(what); const out = await bounded(Promise.resolve().then(fn), deadlineAt - mono(), hard, what); due(what); return out; };
  const effect = async (name, fn) => { const out = await ask(name, fn); step(name); return out; };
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
  const rootsNow = async () => { const r = await d.roots(); if (!Array.isArray(r)) throw new Error('roots driver returned no list'); return r; };
  try {
    if (typeof d.stopCheck !== 'function') throw new Error('no stop driver: a run with nothing that can stop it is not started');
    if (!Number.isFinite(bound) || !(bound > 0)) throw new Error('the run has no finite bound');
    const topic = await effect('topic', () => d.topic(run)); rep.topic = topic.prefix;
    frameTouched = true;
    await effect('control written', () => d.setControl({ ...(run.fault || {}), enabled: true, topics: [topic.prefix], syncTrace: true }));
    const pre = await effect('preloaded', () => d.preload(run));
    if (!Array.isArray(pre?.expectedKeys)) throw new Error('preload returned no expected keys');
    linkTouched = true;
    await effect('link cut', () => d.linkCut(run));
    const hold = await waitFor('the cut hold', async () => !(await d.separated()), run.cutMs, run.checkMs ?? 1000, { anyTime: true });
    if (hold.ok) { rep.outcome = 'separation-broken'; rep.afterMs = hold.ms; return rep; }
    step('cut held', { ms: hold.ms });
    // RUN 5 IS EMPTY: nothing is written; the driver only seats a subscriber on each side so that each side has a root.
    const wrote = run.empty === true ? await effect('seated, nothing written', () => d.seatEachSide(run)) : await effect('written on each side', () => d.writeEachSide(run));
    const expected = [...pre.expectedKeys, ...(run.empty === true ? [] : (wrote?.keys || []))];
    const two = await ask('the two roots', rootsNow);
    rep.rootsUnderCut = two.length; rep.oneRootPerSide = two.length === 2 && new Set(two.map((r) => r.side)).size === 2 && two.every((r) => r.side === 'A' || r.side === 'B');
    rep.rootIdsDistinct = two.length === 2 && two.every((r) => isId(r.id)) && p10(two[0].id) !== p10(two[1].id);
    if (!(two.length === 2 && rep.oneRootPerSide && rep.rootIdsDistinct)) { rep.outcome = 'no-split'; return rep; }
    rep.rootsUnderCutIds = two.map((r) => ({ id: p10(r.id), side: r.side }));
    step('two roots read, one per side');
    const rel = await ask('the release', () => d.linkRelease(run)); rep.releasedAt = now();
    if (rel?.acknowledged !== true) { rep.outcome = 'release-unverified'; rep.releaseProblem = rel?.problem ?? 'not acknowledged at every relay'; return rep; }
    linkTouched = false; rep.assisted = rel.assisted === false ? false : rel.assisted === true ? true : null;   // R4: said, or unknown
    step('released and acknowledged', { assisted: rep.assisted });
    // FIRST the edge, THEN the root: two separate times.
    if (typeof d.edgeRestored !== 'function') rep.releaseToEdgeMs = null;
    else { const e = await waitFor('the first edge', () => d.edgeRestored(), run.edgeBudgetMs ?? run.budgetMs, run.pollMs ?? 250); rep.releaseToEdgeMs = e.ok ? e.ms : null; if (!e.ok) { rep.outcome = 'timeout'; rep.timeoutAt = 'no edge between the groups'; } else step('first edge restored', { ms: e.ms }); }
    if (rep.outcome !== 'timeout') {
      // R5: the sample that first shows one root is the one kept. It is not read again.
      let sole = null;
      const one = await waitFor('one root', async () => { const r = await rootsNow(); if (r.length === 1 && isId(r[0].id)) { sole = r[0].id; return true; } return false; }, run.budgetMs, run.pollMs ?? 250);
      if (!one.ok) { rep.outcome = 'timeout'; rep.timeoutAt = 'no single root'; }
      else {
        rep.edgeToRootMs = one.ms; step('one root', { ms: rep.edgeToRootMs });
        let steady = true;
        const watch = (what, ms) => waitFor(what, async () => { const r = await rootsNow(); if (r.length !== 1 || r[0].id !== sole) { steady = false; return true; } return false; }, ms, run.pollMs ?? 250, { anyTime: true });
        let settled = null, clean = null;
        if (run.settleMs > 0) { settled = await watch('the settle', run.settleMs); step('settled under the fault'); }
        if (steady) { await ask('the control removal', () => d.clearControl()); frameTouched = false; rep.controlRemovedAt = now(); step('control removed'); if (run.cleanMs > 0) { clean = await watch('the clean interval', run.cleanMs); step('clean interval'); } }
        rep.stable = steady; rep.soleRoot = sole;
        rep.watchWindowsOk = steady && run.settleMs > 0 && run.cleanMs > 0 && settled?.ok === false && settled.ms >= run.settleMs && clean?.ok === false && clean.ms >= run.cleanMs;
        rep.expectedRootOk = typeof d.expectedRoot === 'function' ? (await ask('the expected root', () => d.expectedRoot(run))) === sole : null;
        rep.outcome = steady ? 'converged' : 'unstable';
      }
    }
    if (frameTouched) { await ask('the control removal', () => d.clearControl()); frameTouched = false; rep.controlRemovedAt = now(); step('control removed'); }
    // EVIDENCE. A run is scored whatever its outcome, and every gap in the evidence is carried.
    const ev = await ask('the evidence', () => d.evidence(run));
    rep.evidenceComplete = ev?.complete === true; rep.evidenceProblems = ev?.problems ?? ['the evidence driver returned nothing'];
    const rows = ev?.rows ?? [], fault = (ev?.faultRows ?? []).filter((r) => r.topic === topic.prefix);
    const rounds = scoreRounds(rows).filter((r) => r.topic === topic.prefix);
    rep.rounds = rounds; rep.summary = summarize(rounds); rep.fault = faultSummary(fault);
    rep.discardedAtRemoval = rep.fault.delay.discarded;
    const late = new Set(rows.filter((r) => r.ctx?.topic === topic.prefix && r.ev === 'merge-complete' && r.t >= (rep.controlRemovedAt ?? Infinity)).map((r) => r.ctx.corr));
    const doneUnder = rounds.filter((r) => r.end === 'complete' && !late.has(r.corr));
    rep.completedAfterFault = late.size; rep.completedUnderFault = doneUnder.length;
    // Both directions between the TWO ROOTS, on ONE round that completed under the control. A frame counts when it left: passed, or released from a delay.
    const [ra, rb] = rep.rootsUnderCutIds.map((r) => r.id);
    const left = fault.filter((r) => r.corr && r.sync !== true && (r.action === 'pass' || r.action === 'release'));
    const both = doneUnder.map((r) => r.corr).find((c) => left.some((r) => r.corr === c && r.from === ra && r.to === rb) && left.some((r) => r.corr === c && r.from === rb && r.to === ra));
    rep.twoWayFrames = both !== undefined; rep.twoWayRound = both ?? null;
    rep.replicaFrames = fault.filter((r) => r.replicate === true).length; rep.syncFrames = fault.filter((r) => r.sync === true && r.replicate !== true).length;
    rep.verdicts = { sendGap15s: judge(rep.summary.largest.sendGap, 15_000), applyGap15s: judge(rep.summary.largest.applyGap, 15_000) };
    rep.reconcile = await ask('the reconciliation', () => d.reconcile(run, expected));
    // R4: separation for the WHOLE cut, asked after the release was acknowledged. No answer is a bad answer, and so is no count.
    if (typeof d.suspect !== 'function') { rep.suspect = true; rep.suspectWhy = ['no suspect driver: separation is unproven']; }
    else {
      const s = await ask('the separation check', () => d.suspect(run, { cutAt: rep.steps.find((x) => x.name === 'link cut').at, releasedAt: rep.releasedAt })); const why = [];
      if (!s || s.known !== true) why.push('the check could not answer');
      else for (const [k, word] of [['rebinds', 'cut at a bind'], ['unbound', 'unbound channel(s) to a cut node'], ['paths', 'path(s) between the groups']]) { if (!Number.isInteger(s[k]) || s[k] < 0) why.push(`the check gave no count of ${k}`); else if (s[k] > 0) why.push(`${s[k]} ${word}`); }
      rep.suspect = why.length > 0; rep.suspectWhy = why;
    }
    await guard(); due('the end of the run');                           // R1, R6: once more before the run may report
    return rep;
  } catch (e) {
    if (e instanceof Stop) { rep.outcome = 'stopped'; rep.stop = e.message; }
    else if (e instanceof Deadline) { rep.priorOutcome = rep.outcome; rep.outcome = 'deadline'; rep.deadline = `the run's bound of ${bound - reserve} ms passed at ${e.message}`; }
    else { rep.outcome = 'error'; rep.error = String(e?.message || e); }
    return rep;
  } finally {                                                          // R2, inside its own reserve
    const problems = [], cms = Math.max(1, run.cleanupMs ?? 30_000);
    if (frameTouched) { try { await bounded(Promise.resolve().then(() => d.clearControl()), cms, hard, 'not answered in the clean-up reserve'); step('control removed (clean-up)'); } catch (e) { problems.push('frame control not removed: ' + String(e?.message || e)); } }
    if (linkTouched) { try { const r = await bounded(Promise.resolve().then(() => d.linkRelease(run)), cms, hard, 'not answered in the clean-up reserve'); if (r?.acknowledged !== true) problems.push('link cut not acknowledged released: ' + (r?.problem ?? 'no acknowledgement')); else step('released and acknowledged (clean-up)'); } catch (e) { problems.push('link cut not released: ' + String(e?.message || e)); } }
    rep.cleanup = { ok: problems.length === 0, problems };
    if (!rep.cleanup.ok) { rep.priorOutcome = rep.outcome; rep.outcome = 'cleanup-failed'; }
    if (rep.outcome === null) rep.outcome = 'error';
    rep.elapsedMs = mono() - m0; rep.boundMs = bound;
    rep.withinBound = rep.outcome !== 'deadline' && rep.priorOutcome !== 'deadline' && rep.elapsedMs <= bound;
    rep.usable = rep.evidenceComplete === true && rep.suspect === false && rep.cleanup.ok && rep.withinBound;   // may its figures be quoted at all
    rep.gate = gateOf(rep);
    rep.endedAt = now();
    closed = true;
  }
}

const ENDS_SHEET = new Set(['stopped', 'error', 'separation-broken', 'cleanup-failed', 'release-unverified', 'deadline']);

/**
 * The whole sheet. Refuses without a clean preflight.
 * mode 'real' (the default): ONE run, id '0', marked gate and readback, approved for the preflight's run id (R8).
 * mode 'sim': any runs, and the result clears nothing.
 */
export async function runSheet(sheet, d, { now = () => Date.now(), mono = () => performance.now(), sleep, pre, mode = 'real', hard = false } = {}) {
  const out = { startedAt: now(), mode, runs: [], ended: null };
  const m0 = mono();
  const rest = () => sheet.runs.slice(out.runs.length).map((r) => r.id);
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
    if (p.length) return refuse(p);
  }
  try {
    for (const run of sheet.runs) {
      const b = await d.betweenRuns(); if (b) { out.ended = 'stopped'; out.stop = String(b); out.notRun = rest(); break; }
      if (mono() - m0 + worstCaseMs(run) > sheet.wallBudgetMs) { out.ended = 'budget'; out.notRun = rest(); break; }
      const r = await runOne(run, d, { now, mono, sleep, hard });
      out.runs.push(r);
      if (ENDS_SHEET.has(r.outcome)) { out.ended = r.outcome; out.stop = r.stop ?? r.error ?? r.deadline ?? r.cleanup?.problems ?? r.releaseProblem ?? null; out.notRun = rest(); break; }
      if (mono() - m0 > sheet.wallBudgetMs) { out.ended = 'over-budget'; out.notRun = rest(); break; }
      if (run.gate === true && r.gate.ok !== true) { out.ended = 'gate'; out.gateMissing = r.gate.missing; out.notRun = rest(); break; }
      if (run.readback === true) { out.ended = 'readback'; out.notRun = rest(); break; }   // run 0 alone: stop and wait for a new word
    }
    if (!out.ended) out.ended = 'complete';
  } finally {
    const problems = [], cms = Math.max(1, sheet.cleanupMs ?? 30_000);   // whatever happened above, ask for both controls gone once more
    try { await bounded(Promise.resolve().then(() => d.clearControl()), cms, hard, 'not answered in the clean-up reserve'); } catch (e) { problems.push('frame control: ' + String(e?.message || e)); }
    try { const r = await bounded(Promise.resolve().then(() => d.linkRelease(null)), cms, hard, 'not answered in the clean-up reserve'); if (r?.acknowledged !== true) problems.push('link cut: ' + (r?.problem ?? 'no acknowledgement')); } catch (e) { problems.push('link cut: ' + String(e?.message || e)); }
    out.finalCleanup = { ok: problems.length === 0, problems }; out.endedAt = now(); out.elapsedMs = mono() - m0;
    if (!out.finalCleanup.ok && out.ended !== 'cleanup-failed') { out.priorEnded = out.ended; out.ended = 'cleanup-failed'; out.stop = problems; }   // R2
    const why = [];
    if (mode !== 'real') why.push('a sim sheet clears nothing');
    if (out.ended !== 'readback') why.push(`the sheet ended as ${out.ended}`);
    if (out.runs.length !== 1 || out.runs[0]?.gate?.ok !== true) why.push('run 0 did not pass its gate');
    if (!out.finalCleanup.ok) why.push('the last clean-up was not acknowledged');
    if (!(out.elapsedMs <= sheet.wallBudgetMs)) why.push('the sheet ran past its wall budget');
    out.clearance = { ok: why.length === 0, why };
  }
  return out;
}
