// two-roots-measure / controller.mjs  (revision 2: Aster 0a370861, Orion 580d0167)
// =====================================================================
// The order of a measurement, and nothing else. Every effect goes through
// a DRIVER handed in by the caller: this file starts no process, opens no
// socket and reads no file.
//
// THE RULES THIS FILE KEEPS. test-controller-invariants.mjs drives it with
// seeded random driver behaviour (failures and stops at every step) and
// checks each of these on every run:
//   R1  NO EFFECT AFTER A STOP. A stop is asked before every effect, and
//       once one answers the only calls made are the two clean-ups.
//   R2  BOTH CONTROLS ARE GONE ON EVERY EXIT. The frame control and the
//       link cut are separate things. One `finally` clears each that was
//       ever attempted, on a stop, a throw, a broken separation, anything.
//       A release is done only when the driver ACKNOWLEDGES it at all six.
//       A clean-up that fails makes the run `cleanup-failed` and ends the sheet.
//   R3  AN OUTCOME IS NOT A PASS. `outcome` says what happened. `gate` says
//       whether the run may open the way to the next, and it needs every
//       piece of evidence listed in gateOf(), each one present and true.
//   R4  UNKNOWN IS UNPROVEN. A missing driver, an incomplete log, a suspect
//       check that could not answer: each counts against the run.
//   R5  ONE ROOT MEANS ONE ROOT THAT STAYS. The first single-root sample
//       starts a watch that runs through the settle (fault on) and the clean
//       interval (fault off). A second root, or a different root, in that
//       watch and the run is `unstable`, never `converged`.
// =====================================================================
import { scoreRounds, summarize, faultSummary, judge } from './score.mjs';

/** What must be true before run 0. Returns { ok, problems }: any problem refuses the sheet. */
export function preflight({ relays = [], statusOf, linkStatusOf, record, watchdog, alive = () => false, startOf = () => null, health = [], requireHealth = [], expectBuild = null, expectRelays = 6 } = {}) {
  const problems = [];
  const names = relays.map((r) => (typeof r === 'string' ? r : r?.name));
  if (names.length !== expectRelays) problems.push(`${names.length} relays named, ${expectRelays} required`);
  if (new Set(names).size !== names.length) problems.push('the same relay is named more than once');
  const slots = new Map((record?.relays || []).map((r) => [r.name, r]));
  if (!record || typeof record.runId !== 'string') problems.push('no rollback record');
  else {
    if (slots.size !== expectRelays) problems.push(`rollback record holds ${slots.size} distinct relays, ${expectRelays} required`);
    for (const n of names) if (!slots.has(n)) problems.push(`${n}: not a slot of the rollback record`);
    if (!(record.verify?.urls?.length >= 1) || !(record.verify?.commands?.length >= 1)) problems.push('rollback record has no service check');
    if (!watchdog) problems.push('no watchdog armed');
    else { if (watchdog.runId !== record.runId) problems.push('watchdog belongs to another run'); if (!alive(watchdog.pid)) problems.push('watchdog is not running'); }
  }
  for (const n of new Set(names)) {
    const s = statusOf ? statusOf(n) : null;
    if (!s) problems.push(`${n}: no fault-switch status`);
    else {
      if (s.installed !== true) problems.push(`${n}: fault switch not installed (${s.why ?? 'no reason given'})`);
      if (s.observationLog !== true) problems.push(`${n}: observation log not installed`);
      if (!Number.isInteger(s.pid) || startOf(s.pid) === null) problems.push(`${n}: the process of its status file is not running`);
      else if (s.startedAt !== undefined && startOf(s.pid) !== s.startedAt) problems.push(`${n}: its pid now belongs to another process`);
      if (expectBuild !== null && s.build !== expectBuild) problems.push(`${n}: build ${s.build ?? 'unknown'}, ${expectBuild} required`);
    }
    const l = linkStatusOf ? linkStatusOf(n) : null;
    if (!l) problems.push(`${n}: no link-cut status`);
    else { if (l.installed !== true) problems.push(`${n}: link cut not installed (${l.why ?? 'no reason given'})`); if (!(l.meshes >= 1)) problems.push(`${n}: link cut attached to no mesh`); if (l.controlAck !== true) problems.push(`${n}: link cut has not acknowledged its control file`); }
  }
  if (requireHealth.length === 0) problems.push('no health check is required by name');
  for (const h of requireHealth) { const got = health.find((x) => x.name === h); if (!got) problems.push(`health ${h}: no result`); else if (got.code !== 200) problems.push(`health ${h}: ${got.code}, not 200`); }
  return { ok: problems.length === 0, problems };
}

/** Every piece of evidence a GATE needs. All must be present and true. Returns { ok, missing }. */
export function gateOf(rep) {
  const need = {
    'the run converged': rep.outcome === 'converged',
    'the return was unassisted': rep.assisted === false,
    'time from release to the first restored edge was measured': Number.isFinite(rep.releaseToEdgeMs),
    'time from that edge to a stable single root was measured': Number.isFinite(rep.edgeToRootMs),
    'two distinct roots stood under the cut, one on each side': rep.rootsUnderCut === 2 && rep.oneRootPerSide === true,
    'hand-over frames were seen in both directions': rep.twoWayFrames === true,
    'a round completed while the control was on': rep.completedUnderFault >= 1,
    'no frame was discarded when the control was removed': rep.discardedAtRemoval === 0,
    'the single root stayed through the settle and the clean interval': rep.stable === true,
    'the remaining root is the expected one': rep.expectedRootOk === true,
    'the root holds exactly the union of ids': rep.reconcile?.exactUnion === true,
    'a fresh reader replayed every id once': rep.reconcile?.freshReplayFull === true,
    'every log was read whole': rep.evidenceComplete === true,
    'separation was shown for the whole cut': rep.suspect === false,
    'both controls were removed and acknowledged': rep.cleanup?.ok === true,
  };
  const missing = Object.entries(need).filter(([, v]) => v !== true).map(([k]) => k);
  return { ok: missing.length === 0, missing };
}

/** One run. Never throws. Always returns a report with `outcome`, `cleanup` and `gate`. */
export async function runOne(run, d, { now = () => Date.now(), sleep = (ms) => new Promise((r) => setTimeout(r, ms)) } = {}) {
  const rep = { id: run.id, kind: run.kind, startedAt: now(), outcome: null, steps: [], suspect: null, evidenceComplete: null };
  const step = (name, extra = {}) => rep.steps.push({ name, at: now(), ...extra });
  let frameTouched = false, linkTouched = false, stopped = null;
  class Stop extends Error {}
  const guard = async () => { if (stopped) throw new Stop(stopped); const s = d.stopCheck ? await d.stopCheck() : null; if (s) { stopped = String(s); throw new Stop(stopped); } };   // R1
  const effect = async (name, fn) => { await guard(); const out = await fn(); step(name); return out; };
  const waitFor = async (fn, ms, stepMs) => { const t0 = now(); for (;;) { await guard(); if (await fn()) return { ok: true, ms: now() - t0 }; if (now() - t0 >= ms) return { ok: false, ms: now() - t0 }; await sleep(Math.max(1, Math.min(stepMs, ms - (now() - t0)))); } };
  const rootsNow = async () => { const r = await d.roots(); if (!Array.isArray(r)) throw new Error('roots driver returned no list'); return r; };
  try {
    const topic = await effect('topic', () => d.topic(run)); rep.topic = topic.prefix;
    frameTouched = true;
    await effect('control written', () => d.setControl({ ...(run.fault || {}), enabled: true, topics: [topic.prefix], syncTrace: true }));
    const pre = await effect('preloaded', () => d.preload(run));
    if (!Array.isArray(pre?.expectedKeys)) throw new Error('preload returned no expected keys');
    linkTouched = true;
    await effect('link cut', () => d.linkCut(run));
    const hold = await waitFor(async () => !(await d.separated()), run.cutMs, run.checkMs ?? 1000);
    if (hold.ok) { rep.outcome = 'separation-broken'; rep.afterMs = hold.ms; return rep; }
    step('cut held', { ms: hold.ms });
    // RUN 5 IS EMPTY: nothing is written; the driver only seats a subscriber on each side so that each side has a root.
    const wrote = run.empty === true ? await effect('seated, nothing written', () => d.seatEachSide(run)) : await effect('written on each side', () => d.writeEachSide(run));
    const expected = [...pre.expectedKeys, ...(run.empty === true ? [] : (wrote?.keys || []))];
    await guard(); const two = await rootsNow();
    rep.rootsUnderCut = two.length; rep.oneRootPerSide = two.length === 2 && new Set(two.map((r) => r.side)).size === 2 && two.every((r) => r.side === 'A' || r.side === 'B');
    if (!(two.length === 2 && rep.oneRootPerSide)) { rep.outcome = 'no-split'; return rep; }
    step('two roots read, one per side');
    await guard();
    const rel = await d.linkRelease(run); rep.releasedAt = now();
    if (rel?.acknowledged !== true) { rep.outcome = 'release-unverified'; rep.releaseProblem = rel?.problem ?? 'not acknowledged at every relay'; return rep; }
    linkTouched = false; rep.assisted = rel.assisted === true; step('released and acknowledged', { assisted: rep.assisted });
    // FIRST the edge, THEN the root: two separate times.
    if (typeof d.edgeRestored !== 'function') rep.releaseToEdgeMs = null;
    else { const e = await waitFor(() => d.edgeRestored(), run.edgeBudgetMs ?? run.budgetMs, run.pollMs ?? 250); rep.releaseToEdgeMs = e.ok ? e.ms : null; if (!e.ok) { rep.outcome = 'timeout'; rep.timeoutAt = 'no edge between the groups'; } else step('first edge restored', { ms: e.ms }); }
    if (rep.outcome !== 'timeout') {
      const edgeAt = now();
      const one = await waitFor(async () => (await rootsNow()).length === 1, run.budgetMs, run.pollMs ?? 250);
      if (!one.ok) { rep.outcome = 'timeout'; rep.timeoutAt = 'no single root'; }
      else {
        rep.edgeToRootMs = now() - edgeAt; const sole = (await rootsNow())[0]?.id; step('one root', { ms: rep.edgeToRootMs });
        // R5: the watch. The fault stays on through the settle, then comes off for the clean interval.
        let steady = true;
        const watch = async (ms) => { const w = await waitFor(async () => { const r = await rootsNow(); if (r.length !== 1 || r[0].id !== sole) { steady = false; return true; } return false; }, ms, run.pollMs ?? 250); return w; };
        if (run.settleMs) { await watch(run.settleMs); step('settled under the fault'); }
        if (steady) { await guard(); await d.clearControl(); frameTouched = false; rep.controlRemovedAt = now(); step('control removed'); if (run.cleanMs) { await watch(run.cleanMs); step('clean interval'); } }
        rep.stable = steady; rep.soleRoot = sole;
        if (typeof d.expectedRoot === 'function') rep.expectedRootOk = (await d.expectedRoot(run)) === sole; else rep.expectedRootOk = null;
        rep.outcome = steady ? 'converged' : 'unstable';
      }
    }
    if (frameTouched) { await guard(); await d.clearControl(); frameTouched = false; rep.controlRemovedAt = now(); step('control removed'); }
    // EVIDENCE. A run is scored whatever its outcome, and every gap in the evidence is carried.
    await guard();
    const ev = await d.evidence(run);
    rep.evidenceComplete = ev?.complete === true; rep.evidenceProblems = ev?.problems ?? ['the evidence driver returned nothing'];
    const rows = ev?.rows ?? [], fault = (ev?.faultRows ?? []).filter((r) => r.topic === topic.prefix);
    const rounds = scoreRounds(rows).filter((r) => r.topic === topic.prefix);
    rep.rounds = rounds; rep.summary = summarize(rounds); rep.fault = faultSummary(fault);
    rep.discardedAtRemoval = rep.fault.delay.discarded;
    const late = new Set(rows.filter((r) => r.ctx?.topic === topic.prefix && r.ev === 'merge-complete' && r.t >= (rep.controlRemovedAt ?? Infinity)).map((r) => r.ctx.corr));
    rep.completedAfterFault = late.size; rep.completedUnderFault = rounds.filter((r) => r.end === 'complete' && !late.has(r.corr)).length;
    rep.twoWayFrames = new Set(fault.filter((r) => r.corr && r.sync !== true).map((r) => r.to)).size >= 2;
    rep.replicaFrames = fault.filter((r) => r.replicate === true).length; rep.syncFrames = fault.filter((r) => r.sync === true && r.replicate !== true).length;
    rep.verdicts = { sendGap15s: judge(rep.summary.largest.sendGap, 15_000), applyGap15s: judge(rep.summary.largest.applyGap, 15_000) };
    rep.reconcile = await d.reconcile(run, expected);
    // R4: separation for the WHOLE cut, asked after the release was acknowledged. No answer is a bad answer.
    if (typeof d.suspect !== 'function') { rep.suspect = true; rep.suspectWhy = ['no suspect driver: separation is unproven']; }
    else { const s = await d.suspect(run, { cutAt: rep.steps.find((x) => x.name === 'link cut').at, releasedAt: rep.releasedAt }); const why = []; if (!s || s.known !== true) why.push('the check could not answer'); if (s?.rebinds > 0) why.push(`${s.rebinds} cut at a bind`); if (s?.unbound > 0) why.push(`${s.unbound} unbound channel(s) to a cut node`); if (s?.paths > 0) why.push(`${s.paths} path(s) between the groups`); rep.suspect = why.length > 0; rep.suspectWhy = why; }
    return rep;
  } catch (e) {
    if (e instanceof Stop) { rep.outcome = 'stopped'; rep.stop = e.message; } else { rep.outcome = 'error'; rep.error = String(e?.message || e); }
    return rep;
  } finally {                                                          // R2
    const problems = [];
    if (frameTouched) { try { await d.clearControl(); step('control removed (clean-up)'); } catch (e) { problems.push('frame control not removed: ' + String(e?.message || e)); } }
    if (linkTouched) { try { const r = await d.linkRelease(run); if (r?.acknowledged !== true) problems.push('link cut not acknowledged released: ' + (r?.problem ?? 'no acknowledgement')); else step('released and acknowledged (clean-up)'); } catch (e) { problems.push('link cut not released: ' + String(e?.message || e)); } }
    rep.cleanup = { ok: problems.length === 0, problems };
    if (!rep.cleanup.ok) { rep.priorOutcome = rep.outcome; rep.outcome = 'cleanup-failed'; }
    if (rep.outcome === null) rep.outcome = 'error';
    rep.usable = rep.evidenceComplete === true && rep.suspect === false && rep.cleanup.ok;   // may its figures be quoted at all
    rep.gate = gateOf(rep);
    rep.endedAt = now();
  }
}

const ENDS_SHEET = new Set(['stopped', 'error', 'separation-broken', 'cleanup-failed', 'release-unverified']);
export const worstCaseMs = (run) => (run.setupMs ?? 0) + run.cutMs + (run.edgeBudgetMs ?? run.budgetMs) + run.budgetMs + (run.settleMs ?? 0) + (run.cleanMs ?? 0) + (run.probeMs ?? 0) + (run.cleanupMs ?? 0);

/** The whole sheet. Refuses without a clean preflight. */
export async function runSheet(sheet, d, { now = () => Date.now(), sleep, pre } = {}) {
  const out = { startedAt: now(), runs: [], ended: null };
  const rest = () => sheet.runs.slice(out.runs.length).map((r) => r.id);
  if (!pre || pre.ok !== true) { out.ended = 'refused'; out.problems = pre?.problems ?? ['no preflight']; return out; }
  if (typeof d.betweenRuns !== 'function') { out.ended = 'refused'; out.problems = ['no between-runs check (the gateway ping) is wired']; return out; }
  try {
    for (const run of sheet.runs) {
      const b = await d.betweenRuns(); if (b) { out.ended = 'stopped'; out.stop = String(b); out.notRun = rest(); break; }
      if (now() - out.startedAt + worstCaseMs(run) > sheet.wallBudgetMs) { out.ended = 'budget'; out.notRun = rest(); break; }
      const r = await runOne(run, d, { now, sleep });
      out.runs.push(r);
      if (ENDS_SHEET.has(r.outcome)) { out.ended = r.outcome; out.stop = r.stop ?? r.error ?? r.cleanup?.problems ?? r.releaseProblem ?? null; out.notRun = rest(); break; }
      if (run.gate === true && r.gate.ok !== true) { out.ended = 'gate'; out.gateMissing = r.gate.missing; out.notRun = rest(); break; }
      if (run.readback === true) { out.ended = 'readback'; out.notRun = rest(); break; }   // run 0 alone: stop and wait for a new word
    }
    if (!out.ended) out.ended = 'complete';
  } finally {
    const problems = [];                                              // whatever happened above, ask for both controls gone once more
    try { await d.clearControl(); } catch (e) { problems.push('frame control: ' + String(e?.message || e)); }
    try { const r = await d.linkRelease(null); if (r?.acknowledged !== true) problems.push('link cut: ' + (r?.problem ?? 'no acknowledgement')); } catch (e) { problems.push('link cut: ' + String(e?.message || e)); }
    out.finalCleanup = { ok: problems.length === 0, problems }; out.endedAt = now();
  }
  return out;
}
