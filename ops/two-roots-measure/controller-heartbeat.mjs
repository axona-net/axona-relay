// two-roots-measure / controller-heartbeat.mjs
// =====================================================================
// THE CONTROLLER'S HEARTBEAT, the file release-watchdog.mjs watches. NEVER
// STARTED by anything here: the glue that starts a run owns it.
//
//   makeHeartbeat({ L, runId, write, now, everyMs = 10_000 })
//     .beat()   writes { runId, at, n } to the watchdog's own heartbeat path,
//               n rising by one from 1. Returns { ok, n, at } or { ok: false,
//               n, error }: a write that fails is REPORTED, never swallowed,
//               and its n is not used again.
//     .due()    true when no beat has been written, or the last GOOD one is
//               everyMs old or older on the clock handed in.
//     .stop()   after it, beat() writes nothing and says so.
//     .last()   { n, at } of the last good beat, or null.
//
// `write(path, text)` must put the file down WHOLE (a temp file and a
// rename): the watchdog reads a half-written file as no heartbeat. `now` is
// wall-clock ms: the watchdog reads `at` only to refuse one from the future.
// The watchdog's limit is a heartbeat that has not CHANGED for 90 s, so a
// beat every 10 s leaves eight misses. Both are trial values.
// =====================================================================
import { watchdogFiles } from './release-watchdog.mjs';

export function makeHeartbeat({ L, runId, write, now = () => Date.now(), everyMs = 10_000 } = {}) {
  if (typeof L?.dir !== 'string' || !L.dir) throw new Error('heartbeat: the run directory is not stated');
  if (typeof runId !== 'string' || !runId) throw new Error('heartbeat: the run id is not stated');
  if (typeof write !== 'function') throw new Error('heartbeat: no writer was handed in');
  if (!Number.isFinite(everyMs) || everyMs <= 0) throw new Error('heartbeat: the interval is not stated');
  const path = watchdogFiles(L).heartbeat;
  let n = 0, good = null, stopped = false;
  return {
    path,
    beat() {
      if (stopped) return { ok: false, n, error: 'the heartbeat was stopped' };
      const at = now(); n += 1;
      if (!Number.isFinite(at)) return { ok: false, n, error: 'the clock gave no time' };
      try { write(path, JSON.stringify({ runId, at, n })); } catch (e) { return { ok: false, n, error: String(e?.message || e).slice(0, 120) }; }
      good = { n, at }; return { ok: true, n, at };
    },
    due() { return !stopped && (good === null || now() - good.at >= everyMs); },
    stop() { stopped = true; },
    last() { return good ? { ...good } : null; },
  };
}
