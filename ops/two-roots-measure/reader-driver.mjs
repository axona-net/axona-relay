// two-roots-measure / reader-driver.mjs
// =====================================================================
// The controller's `reconcile(run, expected, tok)`: a fresh reader joins
// after the roots have merged, replays the topic, is watched, and leaves.
// Everything that touches a mesh is handed in, so this is tested on fakes:
//   reader: { describe() -> { rank, serves, sameRegion, fullMesh },
//             join() -> true, firstLink() -> { roleEvidence },
//             subscribe(onId) , holdsRoot() -> boolean, leave() -> true }
//   roots() -> [{ id }]                 the census, all six or it throws
//   winnerIds(id) -> [msgId] | null     what the winner itself holds; null = not read
//
// THE JOIN IS A WRITE. `tok.live()` is asked immediately before it. Once the
// reader has joined it ALWAYS leaves, whatever happens in between, and this
// driver's promise stays open until it has. A reader that will not leave is
// thrown: it would stand as a path between the two groups.
//
// WHAT IS NOT KNOWN IS NOT FILLED IN. A fact the reader does not report is
// null. A census that cannot answer during the replay makes the root count
// null, not 1. A winner whose ids were not read gives unionSource 'not-read'.
// The gate needs each of these to be exactly what the run states.
//
// IDS ARE FULL IDS. `fullIds` is true only when every expected id and every
// id the reader received is 64 hex. The comparison is by id and nothing else.
// =====================================================================
const MSG = /^[0-9a-f]{64}$/;
const realSleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function makeReconcile({ reader, roots, winnerIds, now = () => Date.now(), sleep = realSleep, pollMs = 50, minWatchMs = 2500, afterMs = 500 }) {
  for (const f of ['describe', 'join', 'firstLink', 'subscribe', 'holdsRoot', 'leave']) if (typeof reader?.[f] !== 'function') throw new Error(`makeReconcile: the reader has no ${f}`);
  if (typeof roots !== 'function' || typeof winnerIds !== 'function') throw new Error('makeReconcile: roots and winnerIds are needed');
  const bool = (v) => (v === true ? true : v === false ? false : null);

  return async function reconcile(run, expected, tok) {
    const budget = run?.reader?.replayBudgetMs;
    if (!Number.isFinite(budget) || budget <= 0) throw new Error('reconcile: the run states no replay budget');
    if (!Array.isArray(expected) || expected.length === 0) throw new Error('reconcile: nothing is expected, so nothing can be reconciled');
    if (typeof tok?.live !== 'function' || tok.live() !== true) return { joined: false, stoppedEarly: true };
    const d = (await reader.describe()) ?? {};
    const facts = { readerRank: Number.isInteger(d.rank) ? d.rank : null, readerServes: bool(d.serves), readerSameRegion: bool(d.sameRegion), readerFullMesh: bool(d.fullMesh) };
    if (tok.live() !== true) return { joined: false, stoppedEarly: true, ...facts };
    const rootIds = async () => { try { const r = await roots(); return Array.isArray(r) ? r.map((x) => x.id) : null; } catch { return null; } };
    const winnerOf = (ids) => (ids !== null && ids.length === 1 ? ids[0] : null);
    const joined = await reader.join();
    if (joined !== true) throw new Error('reconcile: the reader did not join');
    let out, left = false;
    try {
      const winnerAtJoin = winnerOf(await rootIds());
      const roleEvidence = (await reader.firstLink())?.roleEvidence === true;
      const got = new Map(), t0 = now(); let replayMs = null, min = Infinity, max = 0, unknown = false, readerHeld = false;
      await reader.subscribe((id) => { got.set(id, (got.get(id) || 0) + 1); });
      for (;;) {
        const el = now() - t0, ids = await rootIds();
        if (ids === null) unknown = true; else { min = Math.min(min, ids.length); max = Math.max(max, ids.length); }
        const h = await reader.holdsRoot(); if (h === true) readerHeld = true; else if (h !== false) unknown = true;
        if (replayMs === null && expected.every((k) => got.has(k))) replayMs = el;
        if ((replayMs !== null && el >= minWatchMs) || el >= budget) break;
        await sleep(pollMs);
      }
      const atExit = await rootIds(), winnerAtExit = winnerOf(atExit);
      let held = null; if (winnerAtExit !== null) { try { const h = await winnerIds(winnerAtExit); held = Array.isArray(h) ? h : null; } catch { held = null; } }
      const missing = expected.filter((k) => !got.has(k)), duplicated = [...got].filter(([, c]) => c > 1).map(([k]) => k), unexpected = [...got.keys()].filter((k) => !expected.includes(k));
      const clean = missing.length === 0 && duplicated.length === 0 && unexpected.length === 0;
      const want = new Set(expected);
      out = { joined: true, stoppedEarly: false, expected: expected.length, received: got.size, missing, duplicated, unexpected, freshReplayFull: clean, replayMs,
        exactUnion: held !== null && held.length === want.size && new Set(held).size === held.length && held.every((k) => want.has(k)), unionSource: held !== null ? 'winner' : 'not-read', winnerHolds: held !== null ? held.length : null,
        ...facts, fullIds: expected.every((k) => MSG.test(k)) && [...got.keys()].every((k) => MSG.test(k)), roleEvidence, winnerAtJoin, winnerAtExit,
        readerHeldRoot: unknown && !readerHeld ? null : readerHeld, rootsDuringReplay: unknown ? null : (min === 1 && max === 1 ? 1 : (min === 0 ? 0 : max)) };
    } finally {
      try { left = (await reader.leave()) === true; } catch { left = false; }
    }
    if (!left) throw new Error('reconcile: the reader did not leave; it may stand as a path between the two groups');
    await sleep(afterMs);
    const after = await rootIds();
    return { ...out, left: true, rootsAfterReader: after === null ? null : after.length };
  };
}
