// two-roots-measure / gateway-monitor.mjs
// =====================================================================
// Stopping condition 3: this Mac loses a ping to its own gateway. The
// controller cannot ask while one of its calls is blocked, for up to 60 s.
// So the question is asked by something else, on its own clock (Aster
// 06a39ae2, Orion's agreement pending).
//
// THE MONITOR OWNS NO CONTROL. It runs one burst of pings at a time and
// publishes one file, gateway-status.json, by write-then-rename. It decides
// nothing. Two readers act on it: the controller's stop check and the release
// watchdog. Either can stop the run without the other.
//
// ONE OBSERVATION is one COMPLETED burst: { runId, seq, startedAt,
// finishedAt, sent, received, ok, firstFailure }. `seq` rises by one.
// `firstFailure` is STICKY: the first burst of this run that lost a ping, or
// could not be run, stays in every later status. A good burst after a bad one
// cannot erase it. A monitor that starts over a status of the same run keeps
// that status's failure and goes on from its seq; one it cannot read is itself
// a failure.
//
// THE READING. `readGateway` answers ok only for a status that parses, is of
// this run, is complete (ten sent, a finish not before its start), is not from
// the future, finished no more than maxAgeMs ago, has not gone backwards from
// the last one this reader saw, lost no ping, and carries no first failure.
// Everything else is a reason. UNKNOWN IS A STOP, as for the latch.
//
// 30 s IS THE MAXIMUM AGE OF A COMPLETED OBSERVATION, not the sleep between
// bursts. The monitor's cycle (burst time + sleep) has to fit inside it with
// room for the reader's own poll: `cycleFits` says whether stated numbers do.
//
// TRIAL RULE, kept from the tick check: any ping lost in a burst of ten stops.
//
// Nothing in this file starts a process or sends a packet: `ping` is handed in.
// =====================================================================
export const gatewayStatus = (L) => `${L.dir}/gateway-status.json`;
const BURST = 10;

/** Do the stated numbers leave a completed observation always younger than maxAgeMs at a reader that polls every readerPollMs? */
export const cycleFits = ({ maxAgeMs, burstMaxMs, sleepMs, readerPollMs }) => [maxAgeMs, burstMaxMs, sleepMs, readerPollMs].every((v) => Number.isFinite(v) && v > 0) && burstMaxMs + sleepMs + burstMaxMs + readerPollMs < maxAgeMs;

const isStatus = (s) => s !== null && typeof s === 'object' && !Array.isArray(s) && typeof s.runId === 'string' && Number.isInteger(s.seq) && s.seq >= 1 && Number.isFinite(s.startedAt) && Number.isFinite(s.finishedAt);

/**
 * io: { read(path), writeAtomic(path, text), now() }. ping(count) -> { sent, received }, bounded by the caller's own timeout.
 * Returns { observe(), last(), stop(verified), stopped() }. observe() runs ONE burst and publishes it.
 */
export function makeGatewayMonitor({ L, runId, io, ping, burst = BURST }) {
  if (typeof runId !== 'string' || !runId) throw new Error('gateway-monitor: no run id');
  if (typeof ping !== 'function' || typeof io?.writeAtomic !== 'function') throw new Error('gateway-monitor: ping and an atomic write are needed');
  const path = gatewayStatus(L); let seq = 0, firstFailure = null, last = null, stopped = false;
  // a status already there: of this run, it is continued; anything else that is there and is not a readable status of another run is a failure
  let prior, there = true;
  try { prior = io.read(path); } catch (e) { there = e?.code !== 'ENOENT'; prior = null; if (there) firstFailure = { seq: 0, at: io.now(), why: `the status file was there and could not be read (${String(e?.code || e?.message || e).slice(0, 40)})` }; }
  if (prior !== null) { let p = null; try { p = JSON.parse(prior); } catch { p = null; }
    if (!isStatus(p)) firstFailure = { seq: 0, at: io.now(), why: 'the status file was there and is not a status' };
    else if (p.runId === runId) { seq = p.seq; firstFailure = p.firstFailure ?? null; } }
  return {
    async observe() {
      if (stopped) return null;
      const n = ++seq, startedAt = io.now(); let sent = null, received = null, why = null;
      try { const r = await ping(burst); sent = Number.isInteger(r?.sent) ? r.sent : null; received = Number.isInteger(r?.received) ? r.received : null; if (sent === null || received === null) why = 'the burst gave no counts'; }
      catch (e) { why = `the burst could not be run (${String(e?.message || e).slice(0, 60)})`; }
      if (why === null && sent !== burst) why = `the burst sent ${sent} of ${burst}`;
      if (why === null && received < sent) why = `${sent - received} of ${sent} pings were lost`;
      if (why === null && received !== sent) why = `the counts contradict each other: ${received} received of ${sent} sent`;   // revision 26: exact counts
      const finishedAt = io.now();
      if (why !== null && firstFailure === null) firstFailure = { seq: n, at: finishedAt, sent, received, why };
      last = { runId, seq: n, startedAt, finishedAt, sent, received, ok: why === null, firstFailure };
      io.writeAtomic(path, JSON.stringify(last));
      return last;
    },
    last: () => last,
    /** The monitor is stopped only once the release is SHOWN: `verified()` must answer true. Otherwise it goes on, and says so. */
    stop(verified) { if (typeof verified !== 'function' || verified() !== true) return { stopped: false, why: 'the controls are not shown released: the monitor goes on' }; stopped = true; return { stopped: true }; },
    stopped: () => stopped,
  };
}

/**
 * One reading. `mem` is this reader's own memory, { seq, finishedAt }, and is updated on an ok reading only.
 * Returns { ok: true, seq, finishedAt } or { ok: false, why }.
 */
export function readGateway(L, io, { runId, maxAgeMs, mem = null, burst = BURST, futureSlackMs = 2000 }) {
  let text;
  try { text = io.read(gatewayStatus(L)); }
  catch (e) { return { ok: false, why: e?.code === 'ENOENT' ? 'no gateway status has been written' : `the gateway status could not be read (${String(e?.code || e?.message || e).slice(0, 40)})` }; }
  let s; try { s = JSON.parse(text); } catch { return { ok: false, why: 'the gateway status does not parse' }; }
  if (!isStatus(s)) return { ok: false, why: 'the gateway status is not a status' };
  if (s.runId !== runId) return { ok: false, why: 'the gateway status is of another run' };
  if (!Number.isInteger(s.sent) || !Number.isInteger(s.received) || s.sent !== burst || s.finishedAt < s.startedAt) return { ok: false, why: s.firstFailure?.why ? `the gateway check failed: ${s.firstFailure.why}` : 'the gateway status is incomplete' };
  const now = io.now();
  if (s.finishedAt > now + futureSlackMs || s.startedAt > now + futureSlackMs) return { ok: false, why: 'the gateway status is stamped in the future' };
  if (mem && Number.isInteger(mem.seq) && (s.seq < mem.seq || s.finishedAt < mem.finishedAt)) return { ok: false, why: `the gateway status went backwards (seq ${s.seq} after ${mem.seq})` };
  // ONE SEQ IS ONE OBSERVATION (revision 26; Aster f757cd2f): a status under a seq this reader has already accepted must be
  // that same text. A new finish time on it is not a new observation, and its age is not refreshed.
  if (mem && Number.isInteger(mem.seq) && s.seq === mem.seq && typeof mem.text === 'string' && text !== mem.text) return { ok: false, why: `the gateway status changed under the same seq (${s.seq})` };
  if (s.firstFailure !== null && s.firstFailure !== undefined) return { ok: false, why: `the gateway check failed at burst ${s.firstFailure.seq ?? '?'}: ${s.firstFailure.why ?? 'no reason given'}` };
  if (s.received !== s.sent || s.ok !== true) return { ok: false, why: s.received > s.sent ? `the gateway check's counts contradict each other: ${s.received} received of ${s.sent} sent` : `the gateway check lost ${s.sent - s.received} of ${s.sent} pings` };
  if (now - s.finishedAt > maxAgeMs) return { ok: false, why: `the last completed gateway check is ${now - s.finishedAt} ms old (limit ${maxAgeMs})` };
  if (mem) { mem.seq = s.seq; mem.finishedAt = s.finishedAt; mem.text = text; }
  return { ok: true, seq: s.seq, finishedAt: s.finishedAt };
}

/** A stop check for the controller: null while the gateway reads ok, else the reason. It keeps its own memory. */
export function gatewayStop(L, io, { runId, maxAgeMs }) {
  if (!Number.isFinite(maxAgeMs) || maxAgeMs <= 0) throw new Error('gateway-monitor: the maximum age is not stated');
  const mem = { seq: null, finishedAt: null };
  return () => { const g = readGateway(L, io, { runId, maxAgeMs, mem }); return g.ok ? null : g.why; };
}
