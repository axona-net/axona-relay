// two-roots-measure / testnet-drivers.mjs
// =====================================================================
// Testnet drivers 2 and 3 for controller.mjs. Both READ ONLY. Neither
// starts, stops or signals anything, and every probe of the outside world
// (a file, a process table, a health check, the load, a ping) is handed in,
// so they are tested on fakes.
//
// DRIVER 2, readRunRows: the six relays' files into the rows score.mjs
// takes. ONE SOURCE PER RELAY for kernel rows: the observation log when it
// has rows (millisecond times), else the relay's own log (whole seconds),
// and the result says which. A file that is missing or unreadable, a relay
// with no kernel rows at all, a line that does not parse: each is a NAMED
// problem. An empty result is never returned as if it were a quiet run.
//
// DRIVER 3, makeStopCheck and betweenRunsCheck: the sheet's stop conditions.
// A relay is "alive" only if the pid of the run's manifest still has the
// manifest's START TIME: a reused pid is an exit.
// =====================================================================
import { parseRelayLog, parseObsLog } from './score.mjs';

const jsonl = (text, problems, where) => { const out = []; let bad = 0; for (const l of String(text).split('\n')) { if (!l.trim()) continue; try { out.push(JSON.parse(l)); } catch { bad++; } } if (bad) problems.push(`${where}: ${bad} line(s) did not parse`); return out; };

/**
 * relays: [{ name, logPath, obsPath, faultPath, linkPath }]; read(path) -> text, throws when it cannot.
 * from/to bound the run in epoch ms (inclusive). stampOffsetMin: the relay log clock's offset from UTC.
 */
export function readRunRows({ relays, read, from = -Infinity, to = Infinity, stampOffsetMin = 0 }) {
  const problems = [], sources = {}, rows = [], faultRows = [], linkRows = [];
  const get = (r, key, what) => { if (!r[key]) { problems.push(`${r.name}: no ${what} path given`); return null; } try { return read(r[key]); } catch (e) { problems.push(`${r.name}: ${what} not readable (${String(e?.code || e?.message || e)})`); return null; } };
  const inRun = (t) => Number.isFinite(t) && t >= from && t <= to;
  for (const r of relays) {
    const obsText = get(r, 'obsPath', 'observation log'), logText = get(r, 'logPath', 'relay log');
    // parseObsLog skips what it cannot read. Here every non-empty line must be a row with a time and an event, or it is counted.
    if (obsText !== null) { let bad = 0; for (const l of String(obsText).split('\n')) { if (!l.trim()) continue; let o = null; try { o = JSON.parse(l); } catch { o = null; } if (!o || !Number.isFinite(o.obsAt) || typeof o.ev !== 'string') bad++; } if (bad) problems.push(`${r.name} observation log: ${bad} line(s) did not parse`); }
    const obs = obsText === null ? [] : parseObsLog(obsText, r.name).filter((x) => inRun(x.t));
    // the whole-second stamp of a relay log row can sit up to 1 s before the run's first millisecond
    const log = logText === null ? [] : parseRelayLog(logText, r.name, stampOffsetMin).filter((x) => x.t >= from - 1000 && x.t <= to);
    if (logText !== null) { const stamped = String(logText).split('\n').filter((l) => /^\[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\] (?:pubsub:)?[a-z0-9-]+ \{/.test(l)).length; const parsed = parseRelayLog(logText, r.name, stampOffsetMin).length; if (stamped !== parsed) problems.push(`${r.name} relay log: ${stamped - parsed} row(s) with a stamp did not parse`); }
    if (obs.length) { rows.push(...obs); sources[r.name] = { kernelRows: 'observation', n: obs.length, relayLogRows: log.length }; }
    else if (log.length) { rows.push(...log); sources[r.name] = { kernelRows: 'log-stamp', n: log.length, relayLogRows: log.length }; problems.push(`${r.name}: no observation rows in the run; times fall back to the relay log's whole seconds`); }
    else { sources[r.name] = { kernelRows: 'none', n: 0, relayLogRows: 0 }; problems.push(`${r.name}: NO kernel rows in the run from either log`); }
    const f = get(r, 'faultPath', 'fault log'); if (f !== null) for (const x of jsonl(f, problems, `${r.name} fault log`)) if (inRun(x.at)) faultRows.push({ ...x, relay: r.name });
    const l = get(r, 'linkPath', 'link-cut log'); if (l !== null) for (const x of jsonl(l, problems, `${r.name} link-cut log`)) if (inRun(x.at)) linkRows.push({ ...x, relay: r.name });
  }
  rows.sort((a, b) => a.t - b.t); faultRows.sort((a, b) => a.at - b.at); linkRows.sort((a, b) => a.at - b.at);
  return { rows, faultRows, linkRows, sources, problems, complete: problems.length === 0 };
}

/**
 * The stop conditions asked at every wait. Returns async () => null | reason.
 * manifest: [{ slot, pid, startedAt }]; startOf(pid) -> start-time string or null;
 * health() -> [{ name, code }]; load() -> 1-minute load; zeroRootMs() -> longest open zero-root interval on a probe topic.
 * ping() -> { sent, received }, optional: WITHOUT it the gateway is checked between runs only, and a sheet must say so.
 */
export function makeStopCheck({ manifest, startOf, health, requireHealth, load, ping = null, pingEveryMs = 30_000, zeroRootMs = () => 0, userStop = () => false, now = () => Date.now(), sheetStartedAt = now(), loadLimit = 60, loadForMs = 120_000, zeroRootLimitMs = 300_000, sheetLimitMs = 3_600_000 }) {
  // A stop check that cannot fail is not a check: the health results REQUIRED are named, and an empty manifest is refused.
  if (!Array.isArray(requireHealth) || requireHealth.length === 0) throw new Error('makeStopCheck: requireHealth must name at least one health check');
  if (!Array.isArray(manifest) || manifest.length === 0) throw new Error('makeStopCheck: the manifest names no relay');
  // A manifest row with no start time cannot tell a relay from whatever reuses its pid.
  for (const m of manifest) if (!Number.isInteger(m?.pid) || typeof m?.startedAt !== 'string' || !m.startedAt) throw new Error(`makeStopCheck: manifest row ${m?.slot ?? '?'} has no pid or no start time`);
  if (new Set(manifest.map((m) => `${m.pid} ${m.startedAt}`)).size !== manifest.length) throw new Error('makeStopCheck: two manifest rows name one process');
  let loadHighSince = null, lastPing = -Infinity;
  return async () => {
    if (await userStop()) return 'David said stop';
    for (const m of manifest) { const s = await startOf(m.pid); if (s === null) return `relay ${m.slot} exited (pid ${m.pid} is gone)`; if (s !== m.startedAt) return `relay ${m.slot} exited (pid ${m.pid} now belongs to another process)`; }
    let hs; try { hs = await health(); } catch (e) { return `bridge health could not be read (${String(e?.message || e)})`; }
    if (!Array.isArray(hs)) return 'bridge health returned no list';
    for (const name of requireHealth) { const h = hs.find((x) => x?.name === name); if (!h) return `bridge ${name} health gave no result`; if (h.code !== 200) return `bridge ${name} health is ${h.code}, not 200`; }
    for (const h of hs) if (h.code !== 200) return `bridge ${h.name} health is ${h.code}, not 200`;
    const l = await load();
    if (!Number.isFinite(l)) return 'this Mac\'s load could not be read';
    if (l > loadLimit) { loadHighSince ??= now(); if (now() - loadHighSince >= loadForMs) return `this Mac's load has been above ${loadLimit} for ${Math.round((now() - loadHighSince) / 1000)} s`; } else loadHighSince = null;
    // IN-RUN gateway check: with `ping` wired, this Mac's own gateway is asked at most every pingEveryMs, and one lost ping is a stop.
    if (ping && now() - lastPing >= pingEveryMs) { lastPing = now(); const g = await betweenRunsCheck({ ping }); if (g) return g; }
    const z = await zeroRootMs(); if (z > zeroRootLimitMs) return `a probe topic has had no root for ${Math.round(z / 1000)} s`;
    if (now() - sheetStartedAt >= sheetLimitMs) return `${Math.round(sheetLimitMs / 60000)} minutes of sheet have passed`;
    return null;
  };
}

/** Between runs: this Mac must reach its own gateway with nothing lost. ping() -> { sent, received }. */
export async function betweenRunsCheck({ ping }) {
  let p; try { p = await ping(); } catch (e) { return `the gateway ping could not be run (${String(e?.message || e)})`; }
  if (!(p?.sent > 0)) return 'the gateway ping sent nothing';
  return p.received === p.sent ? null : `this Mac lost ${p.sent - p.received} of ${p.sent} pings to its own gateway`;
}

/**
 * The controller's rebindsInHold: how many times a cut node was closed AT ITS BIND (a new handle) inside the cut hold.
 * linkRows are link-cut-control rows from every relay (readRunRows.linkRows). Any count above zero makes the run
 * separation-suspect: between that dial and its bind a channel to a cut node was open.
 */
export function countRebindsInHold(linkRows, holdFrom, holdTo) {
  return linkRows.filter((r) => r.action === 'cut' && r.via === 'bind' && Number.isFinite(r.at) && r.at >= holdFrom && r.at <= holdTo).length;
}

/**
 * DRIVER 4, makeCensus: the controller's `roots`, `separated` and `edgeRestored`, read from the six relays' own dumps.
 * READ ONLY. dump(name) -> { nodeId, peers: [{ nodeId }], roles: [{ topic, isRoot | nature }] }, and may throw.
 * roster: [{ name, id, side }], the run's one frozen roster. topic: { prefix, full }, the controller's one frozen topic.
 *
 * EVERY ANSWER NEEDS ALL SIX. A dump that cannot be read, has no peer list or no role list, or names another node id
 * than the roster's (the process was restarted) makes the answer UNKNOWN, and unknown is thrown, never returned as
 * "no root" or "separated". An error names the slot and never an id.
 *   roots()        -> [{ id, side, name, epoch }]: the members whose dump holds a ROOT role of this topic. `epoch` is the
 *                     role row's own, an integer, or it is ABSENT: an epoch nobody read is not written as 0.
 *   separated()    -> true only when NO member lists a member of the other side as a peer (one-sided counts as an edge).
 *   edgeRestored() -> true when some A-B pair is listed by BOTH of its ends.
 *   baselineMesh() -> the mesh BEFORE the cut: { crossPairs, mutual, missing: [[a, b]], oneSided: [{ pair, notListedBy }],
 *                     complete }, by slot and never by id. complete only when every A-B pair is listed by both ends.
 *   counts()       -> what the last read counted: { read, roots, crossListings, mutualCrossEdges }.
 * NOT built here: `expectedRoot`. The sheet's item 13 does not say how the expected root is computed.
 */
export function makeCensus({ roster, topic: frozen, topicPrefix, dump }) {
  if (!Array.isArray(roster) || !roster.length || roster.some((r) => typeof r?.name !== 'string' || typeof r?.id !== 'string' || (r.side !== 'A' && r.side !== 'B'))) throw new Error('makeCensus: the roster must name every member\'s slot, id and side');
  if (new Set(roster.map((r) => r.id)).size !== roster.length) throw new Error('makeCensus: two roster members share an id');
  // ONE topic, the controller's frozen one: a 12-hex prefix and the 66-hex full id that begins with it.
  const topic = String(frozen?.prefix ?? '').toLowerCase(), full = String(frozen?.full ?? '').toLowerCase();
  if (!/^[0-9a-f]{12}$/.test(topic)) throw new Error('makeCensus: the topic prefix must be 12 hex');
  if (!/^[0-9a-f]{66}$/.test(full) || !full.startsWith(topic)) throw new Error('makeCensus: the full topic id must be 66 hex and begin with its prefix');
  if (topicPrefix !== undefined && String(topicPrefix).toLowerCase() !== topic) throw new Error('makeCensus: two topic prefixes were handed and they disagree');
  // a role row is of this topic when what it writes of the topic (12 hex or more) is the beginning of the full id
  const ofTopic = (t) => { const x = String(t ?? '').toLowerCase(); return x.length >= 12 && full.startsWith(x); };
  const sideOf = new Map(roster.map((r) => [r.id, r.side]));
  let last = null;
  const read = async () => {
    const seen = [];
    for (const m of roster) {
      let d; try { d = await dump(m.name); } catch (e) { throw new Error(`census unknown: ${m.name} could not be read (${String(e?.code || e?.message || e).slice(0, 60)})`); }
      if (!d || typeof d !== 'object') throw new Error(`census unknown: ${m.name} gave no dump`);
      if (d.nodeId !== m.id) throw new Error(`census unknown: ${m.name} is not the roster's node (restarted, or another process answered)`);
      if (!Array.isArray(d.peers)) throw new Error(`census unknown: ${m.name} gave no peer list`);
      if (!Array.isArray(d.roles)) throw new Error(`census unknown: ${m.name} gave no role list`);
      const rootRow = d.roles.find((ro) => ofTopic(ro?.topic) && (ro.isRoot === true || String(ro.nature ?? '').toLowerCase().startsWith('root'))) ?? null, isRoot = rootRow !== null;
      const cross = new Set(d.peers.map((p) => p?.nodeId).filter((id) => sideOf.has(id) && sideOf.get(id) !== m.side));
      seen.push({ m, isRoot, cross, epoch: Number.isInteger(rootRow?.epoch) && rootRow.epoch >= 0 ? rootRow.epoch : undefined });
    }
    const lists = (a, b) => seen.find((s) => s.m.id === a)?.cross.has(b) === true;
    let crossListings = 0, mutualCrossEdges = 0;
    for (const s of seen) { crossListings += s.cross.size; if (s.m.side === 'A') for (const b of s.cross) if (lists(b, s.m.id)) mutualCrossEdges++; }
    const roots = seen.filter((s) => s.isRoot).map((s) => ({ id: s.m.id, side: s.m.side, name: s.m.name, ...(s.epoch !== undefined ? { epoch: s.epoch } : {}) }));
    last = { read: seen.length, roots: roots.length, crossListings, mutualCrossEdges };
    // every cross-group pair, by slot: listed by both ends, by one, or by neither
    const missing = [], oneSided = [], pairs = []; let crossPairs = 0;
    for (const a of seen) if (a.m.side === 'A') for (const b of seen) if (b.m.side === 'B') { crossPairs++; const ab = a.cross.has(b.m.id), ba = b.cross.has(a.m.id); pairs.push({ a: a.m.name, b: b.m.name, aListsB: ab, bListsA: ba }); if (!ab && !ba) missing.push([a.m.name, b.m.name]); else if (!ab || !ba) oneSided.push({ pair: [a.m.name, b.m.name], notListedBy: ab ? b.m.name : a.m.name }); }
    return { roots, crossListings, mutualCrossEdges, mesh: { crossPairs, mutual: mutualCrossEdges, missing, oneSided, pairs, complete: crossPairs > 0 && mutualCrossEdges === crossPairs } };
  };
  return {
    roots: async () => (await read()).roots,
    separated: async () => (await read()).crossListings === 0,
    edgeRestored: async () => (await read()).mutualCrossEdges > 0,
    baselineMesh: async () => (await read()).mesh,
    counts: () => (last ? { ...last } : null),
  };
}
