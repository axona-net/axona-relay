// two-roots-measure / controller.mjs
// =====================================================================
// The order of a measurement, and nothing else. Every effect goes through
// a DRIVER handed in by the caller: this file starts no process, opens no
// socket and reads no file. On testnet the drivers talk to relays; in the
// tests they are fakes; on the sim they wrap in-process peers.
//
// A RUN, in order (each step can end the run with a NAMED outcome):
//   1 control written: the fault for this run, scoped to this run's topic,
//     with the sync trace on
//   2 preload: the expected keys are fixed HERE, before anything is cut
//   3 LINK CUT (connections, not frames), held for cutMs; separation is
//     checked through the hold and a broken separation ends the run
//     and a cut node that re-bound under a new handle inside the hold makes
//     the run separation-suspect: released, nothing written, nothing scored
//   4 one write on each side; TWO roots must be read, or the run is no-split
//   5 release. Whether the driver then helped the link back is recorded as
//     `assisted`: an assisted return is never reported as the fleet's own
//   6 wait for one root, up to budgetMs. A TIMEOUT IS A RESULT
//   7 the fault is removed and a clean interval runs
//   8 rows are read and scored; the reconciliation gets the expected keys
//
// A stop condition is asked at every wait. The first one that answers ends
// the SHEET, and the control is removed before anything else happens.
// =====================================================================
import { scoreRounds, summarize, faultSummary, judge } from './score.mjs';

/** What must be true before run 0. Returns { ok, problems }: any problem refuses the sheet. */
export function preflight({ relays = [], statusOf, record, watchdog, alive = () => false, expectRelays = 6 } = {}) {
  const problems = [];
  if (relays.length !== expectRelays) problems.push(`${relays.length} relays named, ${expectRelays} required`);
  for (const r of relays) {
    const s = statusOf ? statusOf(r) : null;
    if (!s) problems.push(`${r}: no fault-switch status`);
    else { if (s.installed !== true) problems.push(`${r}: fault switch not installed (${s.why ?? 'no reason given'})`); if (s.observationLog !== true) problems.push(`${r}: observation log not installed`); }
  }
  if (!record || typeof record.runId !== 'string') problems.push('no rollback record');
  else {
    if ((record.relays || []).length !== expectRelays) problems.push('rollback record does not hold six relays');
    if (!(record.verify?.urls?.length >= 1) || !(record.verify?.commands?.length >= 1)) problems.push('rollback record has no service check');
    if (!watchdog) problems.push('no watchdog armed');
    else { if (watchdog.runId !== record.runId) problems.push('watchdog belongs to another run'); if (!alive(watchdog.pid)) problems.push('watchdog is not running'); }
  }
  return { ok: problems.length === 0, problems };
}

const waitUntil = async (fn, ms, { sleep, now, stepMs = 250, stop = null }) => {
  const t0 = now();
  for (;;) {
    const s = stop ? await stop() : null; if (s) return { stopped: s, ms: now() - t0 };
    if (await fn()) return { ok: true, ms: now() - t0 };
    if (now() - t0 >= ms) return { ok: false, ms: now() - t0 };
    await sleep(stepMs);
  }
};

/** One run. Returns a report; never throws for a measured outcome. */
export async function runOne(run, d, { now = () => Date.now(), sleep = (ms) => new Promise((r) => setTimeout(r, ms)) } = {}) {
  const rep = { id: run.id, kind: run.kind, startedAt: now(), outcome: null, steps: [] };
  const step = (name, extra = {}) => rep.steps.push({ name, at: now(), ...extra });
  const stop = d.stopCheck ? () => d.stopCheck() : null;
  let controlOn = false;
  const end = async (outcome, extra = {}) => { if (controlOn) { await d.clearControl(); controlOn = false; step('control removed'); } rep.outcome = outcome; rep.endedAt = now(); Object.assign(rep, extra); return rep; };
  try {
    const topic = await d.topic(run);                                   // { prefix }
    rep.topic = topic.prefix;
    await d.setControl({ ...(run.fault || {}), enabled: true, topics: [topic.prefix], syncTrace: true }); controlOn = true; step('control written', { fault: run.fault || null });
    const pre = await d.preload(run);                                   // { expectedKeys }
    if (!Array.isArray(pre?.expectedKeys)) return end('error', { error: 'preload returned no expected keys' });
    rep.expectedKeys = pre.expectedKeys.length; step('preloaded', { expected: pre.expectedKeys.length });
    await d.linkCut(run); step('link cut');
    const hold = await waitUntil(async () => !(await d.separated()), run.cutMs, { sleep, now, stepMs: run.checkMs ?? 1000, stop });
    if (hold.stopped) return end('stopped', { stop: hold.stopped });
    if (hold.ok) return end('separation-broken', { afterMs: hold.ms });  // the two sides met while the cut was meant to hold
    step('cut held', { ms: hold.ms });
    // A cut node that came back under a NEW handle had an open channel until its bind (link-cut-control rows, via: bind).
    // The transport hands frames from an unbound channel to their handlers, so the separation of this run is not shown.
    const rebinds = d.rebindsInHold ? await d.rebindsInHold(run) : 0;
    if (rebinds > 0) { await d.linkRelease(run); return end('separation-suspect', { rebinds }); }
    const wrote = await d.writeEachSide(run);                           // { keys } added to the expected set
    const expected = [...pre.expectedKeys, ...((wrote && wrote.keys) || [])];
    const two = await d.roots();
    rep.rootsUnderCut = two.length;
    if (two.length !== 2) { await d.linkRelease(run); return end('no-split', { rootsUnderCut: two.length }); }
    step('two roots read', { roots: two.length });
    const rel = await d.linkRelease(run); rep.assisted = rel?.assisted === true; step('released', { assisted: rep.assisted });
    const one = await waitUntil(async () => (await d.roots()).length === 1, run.budgetMs, { sleep, now, stepMs: run.pollMs ?? 250, stop });
    if (one.stopped) return end('stopped', { stop: one.stopped });
    rep.toOneRootMs = one.ok ? one.ms : null; rep.timedOut = !one.ok; step(one.ok ? 'one root' : 'TIMEOUT waiting for one root', { ms: one.ms });
    // ONE ROOT IS NOT THE END OF THE ROUND. Removing the control discards frames the switch still holds, so the fault
    // stays on through settleMs; any frame discarded at removal is counted and reported.
    if (one.ok && run.settleMs) { const st = await waitUntil(async () => false, run.settleMs, { sleep, now, stepMs: Math.min(500, run.settleMs), stop }); if (st.stopped) return end('stopped', { stop: st.stopped }); step('settled under the fault', { ms: st.ms }); }
    await d.clearControl(); controlOn = false; rep.controlRemovedAt = now(); step('control removed');
    if (run.cleanMs) { const c = await waitUntil(async () => false, run.cleanMs, { sleep, now, stepMs: Math.min(1000, run.cleanMs), stop }); if (c.stopped) return end('stopped', { stop: c.stopped }); step('clean interval', { ms: c.ms }); }
    const rows = await d.rows(run), fault = await d.faultRows(run);
    const rounds = scoreRounds(rows).filter((r) => r.topic === topic.prefix);
    rep.rounds = rounds; rep.summary = summarize(rounds); rep.fault = faultSummary(fault.filter((r) => r.topic === topic.prefix));
    rep.discardedAtRemoval = rep.fault.delay.discarded;                // > 0: the fault was ended with frames in flight
    const late = new Set(rows.filter((r) => r.ctx?.topic === topic.prefix && r.ev === 'merge-complete' && r.t >= rep.controlRemovedAt).map((r) => r.ctx.corr));
    rep.completedAfterFault = late.size; rep.completedUnderFault = rounds.filter((r) => r.end === 'complete' && !late.has(r.corr)).length;
    rep.replicaFrames = fault.filter((r) => r.topic === topic.prefix && r.replicate === true).length;
    rep.syncFrames = fault.filter((r) => r.topic === topic.prefix && r.sync === true && r.replicate !== true).length;
    rep.verdicts = { sendGap15s: judge(rep.summary.largest.sendGap, 15_000), applyGap15s: judge(rep.summary.largest.applyGap, 15_000) };
    rep.reconcile = await d.reconcile(run, expected);
    return end(rep.timedOut ? 'timeout' : 'converged');
  } catch (e) { return end('error', { error: String(e?.message || e) }); }
}

/** The whole sheet. Refuses without a clean preflight. Stops at the first stop condition or when the wall budget is spent. */
export async function runSheet(sheet, d, { now = () => Date.now(), sleep, pre } = {}) {
  const out = { startedAt: now(), runs: [], ended: null };
  if (!pre || pre.ok !== true) { out.ended = 'refused'; out.problems = pre?.problems ?? ['no preflight']; return out; }
  for (const run of sheet.runs) {
    if (now() - out.startedAt + (run.cutMs + run.budgetMs + (run.settleMs || 0) + (run.cleanMs || 0)) > sheet.wallBudgetMs) { out.ended = 'budget'; out.notRun = sheet.runs.slice(out.runs.length).map((r) => r.id); break; }
    const r = await runOne(run, d, { now, sleep });
    out.runs.push(r);
    if (r.outcome === 'stopped' || r.outcome === 'error' || r.outcome === 'separation-broken') { out.ended = r.outcome; out.stop = r.stop ?? r.error ?? null; out.notRun = sheet.runs.slice(out.runs.length).map((x) => x.id); break; }
    if (run.gate === true && r.outcome !== 'converged') { out.ended = 'gate'; out.notRun = sheet.runs.slice(out.runs.length).map((x) => x.id); break; }   // run 0: nothing is measured after a failed check run
  }
  if (!out.ended) out.ended = 'complete';
  await d.clearControl();
  out.endedAt = now();
  return out;
}
