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
// THE WINNER IS WATCHED BY A SAMPLER OF ITS OWN (revision 2; Aster f2f17427). It
// starts at the join and stops when the reader has left, and it does not
// wait for the subscribe or for the read of the winner's store. Every sample
// is compared with the SURVIVOR the controller hands in: one sample of another
// node, or of no single node, and `winnerSteady` is false; a sample that could
// not be read and it is null. Told no survivor, it is null.
//
// THE REPLAY TIME is the monotonic time of the LAST REQUIRED FIRST DELIVERY,
// stamped inside the delivery callback. It is never taken from a clock read
// before an await. The score (missing, duplicated, unexpected) is taken AFTER
// the reader has left, so a delivery during the leave is counted.
//
// EVERY JOIN ATTEMPT IS TORN DOWN. A join that throws is followed by a leave.
// Two failures are reported as two, and the error says whether the reader
// left (`readerLeft`).
//
// TRIAL VALUES, the reviewers' (Orion 7746a08b, Aster f2f17427): the watch
// goes on 5 s after the last required first delivery; the roots are read
// repeatedly for 5 s after the reader's confirmed departure.
//
// AFTER THE DEPARTURE, ONE ANSWER IS NOT A WATCH (revision 3; Aster 4fbab659). Every census call is bounded (`censusMs`):
// one that has not answered by then is read as unknown and left behind. The roots after the reader are KNOWN only when
// at least two censuses answered, no stretch longer than `maxGapMs` went without an answer (from the departure to
// the first answer, and between answers), and no census in the window failed. The last census ends the window.
// Anything less is unknown: the count is null and so is `winnerSteady`. TRIAL VALUES, mine: censusMs 2000, maxGapMs 2500.
//
// A ROOT HELD FOR A MOMENT IS A ROOT HELD. The first link's `roleEvents` is a list of { isRoot: boolean }. One event that
// says root latches `readerHeldRoot` true whatever `holdsRoot()` says afterwards. An event that says neither is unknown.
//
// A STOP DURING THE JOIN. The token is asked again after the join and after the first link. If it has died, no subscribe
// is made, the reader leaves, and the result is { joined: true, stoppedEarly: true, left: true }.
//
// IDS ARE FULL IDS. `fullIds` is true only when every expected id and every
// id the reader received is 64 hex. The comparison is by id and nothing else.
// =====================================================================
const MSG = /^[0-9a-f]{64}$/;
const realSleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function makeReconcile({ reader, roots, winnerIds, now = () => performance.now(), sleep = realSleep, pollMs = 50, watchAfterReplayMs = 5000, afterMs = 5000, censusMs = 2000, maxGapMs = 2500 }) {
  for (const f of ['describe', 'join', 'firstLink', 'subscribe', 'holdsRoot', 'leave']) if (typeof reader?.[f] !== 'function') throw new Error(`makeReconcile: the reader has no ${f}`);
  if (typeof roots !== 'function' || typeof winnerIds !== 'function') throw new Error('makeReconcile: roots and winnerIds are needed');
  const bool = (v) => (v === true ? true : v === false ? false : null);
  const LATE = Symbol('late');
  const rootIdsRaw = async () => { try { const r = await roots(); return Array.isArray(r) ? r.map((x) => x.id) : null; } catch { return null; } };
  // a census that has not answered inside censusMs is unknown; its own promise is left to settle and its value is never read
  const rootIds = async () => { const r = await Promise.race([rootIdsRaw(), sleep(censusMs).then(() => LATE)]); return r === LATE ? null : r; };
  const winnerOf = (ids) => (ids !== null && ids.length === 1 ? ids[0] : null);

  /** known: { survivor } is the full id of the root the controller predicted and read as sole. */
  return async function reconcile(run, expected, tok, known = {}) {
    const budget = run?.reader?.replayBudgetMs;
    if (!Number.isFinite(budget) || budget <= 0) throw new Error('reconcile: the run states no replay budget');
    if (!Array.isArray(expected) || expected.length === 0) throw new Error('reconcile: nothing is expected, so nothing can be reconciled');
    if (typeof tok?.live !== 'function' || tok.live() !== true) return { joined: false, stoppedEarly: true };
    const d = (await reader.describe()) ?? {};
    const facts = { readerId: typeof d.id === 'string' && /^[0-9a-f]{66}$/i.test(d.id) ? d.id.toLowerCase() : null, readerRank: Number.isInteger(d.rank) ? d.rank : null, readerServes: bool(d.serves), readerSameRegion: bool(d.sameRegion), readerFullMesh: bool(d.fullMesh) };
    if (tok.live() !== true) return { joined: false, stoppedEarly: true, ...facts };
    const survivor = typeof known?.survivor === 'string' && known.survivor ? known.survivor : null;

    // THE SAMPLER. One reading: the roots and whether the reader holds one. Its tallies are never reset.
    const seen = { min: Infinity, max: 0, unknown: false, readerHeld: false, other: false, n: 0 };
    const sample = async () => {
      const ids = await rootIds(); seen.n++;
      if (ids === null) seen.unknown = true; else { seen.min = Math.min(seen.min, ids.length); seen.max = Math.max(seen.max, ids.length); if (ids.length !== 1 || (survivor !== null && ids[0] !== survivor)) seen.other = true; }
      const h = await reader.holdsRoot(); if (h === true) seen.readerHeld = true; else if (h !== false) seen.unknown = true;
      return ids;
    };
    let sampling = false, loop = Promise.resolve();
    const startSampler = () => { sampling = true; loop = (async () => { while (sampling) { await sample(); if (!sampling) break; await sleep(pollMs); } })(); };

    const want = new Set(expected), counts = new Map(), firstAt = new Map();
    let t0 = null, lastNeededAt = null, main = null, mainErr = null, left = false, leaveErr = null, attempted = false, closed = false, cancelled = false, rootEvent = false, eventsMalformed = false;
    const CANCEL = Symbol('cancel');
    try {
      if (typeof tok.check === 'function' && (await tok.check()) !== true) throw CANCEL;   // revision 24: the latch, immediately before the join
      if (tok.live() !== true || (typeof tok.began === 'function' && tok.began() === false)) throw CANCEL;   // revision 26: read again after the await
      attempted = true;
      if ((await reader.join()) !== true) throw new Error('reconcile: the reader did not join');
      if (tok.live() !== true) throw CANCEL;                           // the stop arrived while the reader was joining
      const winnerAtJoin = winnerOf(await sample());
      startSampler();
      // role evidence that carries an event field which is not a list is not evidence (revision 24; Aster 830bcfcd)
      const fl = await reader.firstLink(), malformed = fl !== null && typeof fl === 'object' && 'roleEvents' in fl && !Array.isArray(fl.roleEvents);
      const roleEvidence = fl?.roleEvidence === true && !malformed, roleEvents = Array.isArray(fl?.roleEvents) ? fl.roleEvents.slice() : null;
      if (malformed) { seen.unknown = true; eventsMalformed = true; }
      if (roleEvents !== null) for (const e of roleEvents) { if (e?.isRoot === true) { seen.readerHeld = true; rootEvent = true; } else if (e?.isRoot !== false) seen.unknown = true; }
      if (tok.live() !== true || (typeof tok.check === 'function' && (await tok.check()) !== true)) throw CANCEL;   // and immediately before the subscribe
      if (tok.live() !== true || (typeof tok.began === 'function' && tok.began() === false)) throw CANCEL;
      t0 = now();
      await reader.subscribe((id) => { if (closed) return; const t = now(); counts.set(id, (counts.get(id) || 0) + 1); if (!firstAt.has(id)) { firstAt.set(id, t); if (lastNeededAt === null && want.has(id) && expected.every((k) => firstAt.has(k))) lastNeededAt = t; } });
      // until 5 s have passed since the last required first delivery; or, with the replay unfinished, until the budget is spent
      for (;;) { const t = now(); if (lastNeededAt !== null ? t - lastNeededAt >= watchAfterReplayMs : t - t0 >= budget) break; await sleep(pollMs); }
      const winnerAtExit = winnerOf(await sample());
      let held = null; if (winnerAtExit !== null) { try { const h = await winnerIds(winnerAtExit); held = Array.isArray(h) ? h : null; } catch { held = null; } }
      main = { winnerAtJoin, winnerAtExit, held, roleEvidence, roleEvents };
    } catch (e) { if (e === CANCEL) cancelled = true; else mainErr = e; }
    // TEARDOWN, whatever happened above: the reader is asked to leave once a join was attempted, and the sampler runs until it has.
    if (cancelled && !attempted) return { joined: false, stoppedEarly: true, ...facts };   // the release was seen before the join: nothing joined, nothing to leave
    if (attempted) { try { left = (await reader.leave()) === true; } catch (e) { left = false; leaveErr = e; } }
    closed = true;                                                    // the reader has left (or would not): nothing delivered from here on is its replay
    sampling = false; await loop;
    if (mainErr || !left) {
      const parts = []; if (mainErr) parts.push(String(mainErr.message || mainErr)); if (!left) parts.push(`the reader did not leave${leaveErr ? ` (${String(leaveErr.message || leaveErr).slice(0, 60)})` : ''}; it may stand as a path between the two groups`);
      const err = new Error((parts[0].startsWith('reconcile:') ? '' : 'reconcile: ') + parts.join('; AND ')); err.readerLeft = left; throw err;
    }
    if (cancelled) return { joined: true, stoppedEarly: true, left: true, ...facts };
    // THE SCORE, after the reader has left: whatever was delivered up to its departure is counted.
    const missing = expected.filter((k) => !firstAt.has(k)), duplicated = [...counts].filter(([, c]) => c > 1).map(([k]) => k), unexpected = [...counts.keys()].filter((k) => !want.has(k));
    const clean = missing.length === 0 && duplicated.length === 0 && unexpected.length === 0, held = main.held;
    // AFTER THE DEPARTURE: the roots read again and again for afterMs, not once.
    const after = { min: Infinity, max: 0, unknown: false, other: false, n: 0, ok: 0, firstOkAt: null, lastOkAt: null, maxGap: 0 }, tA = now();
    for (;;) {
      const ids = await rootIds(), t = now(); after.n++;
      if (ids === null) after.unknown = true;
      else { after.ok++; after.maxGap = Math.max(after.maxGap, t - (after.lastOkAt ?? tA)); if (after.firstOkAt === null) after.firstOkAt = t; after.lastOkAt = t;
        after.min = Math.min(after.min, ids.length); after.max = Math.max(after.max, ids.length); if (ids.length !== 1 || (survivor !== null && ids[0] !== survivor)) after.other = true; }
      if (now() - tA >= afterMs) break; await sleep(pollMs);
    }
    // the loop's last census is asked inside the window and ends it: if it answered, the window is closed by an answer; if not, that is an unknown
    const afterSufficient = after.ok >= 2 && !after.unknown && after.maxGap <= maxGapMs;
    if (!afterSufficient) after.unknown = true;
    const count = (x) => (x.unknown ? null : (x.min === 1 && x.max === 1 ? 1 : (x.min === 0 ? 0 : x.max)));
    return { joined: true, stoppedEarly: false, left: true, expected: expected.length, received: counts.size, missing, duplicated, unexpected, freshReplayFull: clean,
      replayMs: lastNeededAt === null ? null : lastNeededAt - t0,
      exactUnion: held !== null && held.length === want.size && new Set(held).size === held.length && held.every((k) => want.has(k)), unionSource: held !== null ? 'winner' : 'not-read', winnerHolds: held !== null ? held.length : null,
      ...facts, fullIds: expected.every((k) => MSG.test(k)) && [...counts.keys()].every((k) => MSG.test(k)), roleEvidence: main.roleEvidence, roleEvents: main.roleEvents, winnerAtJoin: main.winnerAtJoin, winnerAtExit: main.winnerAtExit,
      // steady: every sample, from the join until after the departure, named the one survivor. null: told no survivor, or a sample could not be read.
      winnerSteady: survivor === null || seen.unknown || after.unknown ? null : !(seen.other || after.other), samples: seen.n, samplesAfter: after.n, samplesAfterOk: after.ok, afterSpanMs: after.ok >= 1 ? after.lastOkAt - after.firstOkAt : null, afterMaxGapMs: after.ok >= 1 ? after.maxGap : null, afterSufficient, readerRootEvent: rootEvent, roleEventsMalformed: eventsMalformed,
      readerHeldRoot: seen.unknown && !seen.readerHeld ? null : seen.readerHeld, rootsDuringReplay: count(seen), rootsAfterReader: count(after) };
  };
}
