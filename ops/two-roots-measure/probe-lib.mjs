// =====================================================================
// probe-lib.mjs — the measurement's publisher and reader, as functions of a
// kernel peer (Two-Roots testnet measurement plan v0.3). TEST TOOLING.
//
// They take a PEER and know nothing of how it was connected, so the same code
// runs on the in-process sim network (test-probe.mjs) and, later and only on
// David's word, on a node connected to testnet.
//
// FOUR THINGS ARE KEPT APART per message (Aster 9f5a726d):
//   sent        peer.pub() resolved for it
//   confirmed   a WITNESS, another peer subscribed live, received it through
//               the tree. peer.pub() returns { ok: true } with no message id
//               and no acknowledgement, and the kernel does not deliver a
//               publisher its own messages, so the publisher alone cannot
//               confirm anything. The witness also supplies the message id.
//   stored      the message id is in a root's cache. NOT read here: the
//               controller reads it from the relays' own reports.
//   fresh-read  a reader that subscribed AFTER the run, from the start of the
//               topic, received it; and how many times.
// A message that was sent and never confirmed is its OWN outcome. It is not a
// loss and not a success.
// =====================================================================
const sleepReal = (ms) => new Promise((r) => setTimeout(r, ms));
// A subscription handler receives ONE envelope: { msgId, topic, message, ... }, or a
// deletion / termination notice, which carries no message and is ignored here.
const bodyOf = (env) => (env && typeof env === 'object' && env.message && typeof env.message === 'object' ? env.message : env);
const keyOf = (env) => { const m = bodyOf(env); return m && typeof m === 'object' && typeof m.run === 'string' && Number.isInteger(m.k) ? `${m.run}:${m.k}` : null; };
const idOf = (env) => (env && typeof env.msgId === 'string' ? env.msgId : null);
const endSub = async (sub) => { try { if (typeof sub?.stop === 'function') await sub.stop(); else if (typeof sub?.unsubscribe === 'function') await sub.unsubscribe(); } catch { /* evidence only */ } };

/** Publish `count` signed messages, one per `intervalMs`, and record sent and confirmed per message. */
export async function runPublisher(peer, desc, { author, witness, run, count, intervalMs = 2000, pad = 0, sleep = sleepReal, now = () => Date.now(), shouldWrite = () => true, confirmWaitMs = 3000, prime = true, primeWaitMs = 15000 } = {}) {
  if (!author) throw new Error('runPublisher: an author identity is required');
  if (!witness || witness === peer) throw new Error('runPublisher: a witness peer other than the publisher is required');
  const rows = new Map();
  let primed = false;
  const onEnv = (env) => {
    const m = bodyOf(env);
    if (m && m.run === run && m.prime === true) { primed = true; return; }
    const key = keyOf(env); if (!key) return;
    const r = rows.get(key); if (!r) return;
    r.echoes++; const id = idOf(env); if (id) r.msgIds.add(id);
    if (r.confirmedAt === null) { r.confirmedAt = now(); r.msgId = id; }
  };
  let sub = await witness.sub(desc, onEnv, {});   // no `since`: the live tail, future messages only
  // THE WITNESS MUST BE ATTACHED BEFORE ANYTHING IS SCORED. A subscribe sent
  // before the topic has a root can arrive nowhere, and a witness that is not
  // attached would report every message unconfirmed. Unless the run must
  // keep its topic empty (`prime: false`), a priming message is published and
  // the witness re-subscribes until it sees one. A witness that never does is
  // an error, not a result.
  let primes = 0, primeError = null;
  if (prime) {
    const until = now() + primeWaitMs;
    while (!primed && now() < until) {
      try { await peer.pub(desc, { run, prime: true, n: primes++ }, { signWith: author }); } catch (e) { primeError = String(e?.code || e?.message || e).slice(0, 120); }
      for (let t = 0; t < 10 && !primed; t++) await sleep(50);
      if (!primed) { await endSub(sub); sub = await witness.sub(desc, onEnv, {}); await sleep(100); }
    }
    if (!primed) { await endSub(sub); throw new Error(`runPublisher: the witness never received a priming message in ${primeWaitMs} ms; nothing was scored` + (primeError ? ` (last publish error: ${primeError})` : '')); }
  }
  let withheld = 0;
  for (let k = 0; k < count; k++) {
    // A run that must keep its topic EMPTY (the empty hand-over) writes nothing until it is told it may.
    while (!shouldWrite(k)) { withheld++; await sleep(Math.min(intervalMs, 250)); }
    const key = `${run}:${k}`;
    const row = { key, k, sendAt: now(), sentAt: null, sendError: null, confirmedAt: null, msgId: null, msgIds: new Set(), echoes: 0 };
    rows.set(key, row);
    try { const res = await peer.pub(desc, { run, k, ...(pad ? { pad: 'x'.repeat(pad) } : {}) }, { signWith: author }); if (res && res.ok === false) row.sendError = 'pub returned ok:false'; else row.sentAt = now(); }
    catch (e) { row.sendError = String(e?.code || e?.message || e).slice(0, 120); }
    if (k < count - 1) await sleep(intervalMs);
  }
  const end = now() + confirmWaitMs;
  while (now() < end && [...rows.values()].some((r) => r.sentAt !== null && r.confirmedAt === null)) await sleep(50);
  await endSub(sub);
  return { run, rows: [...rows.values()], withheldTicks: withheld, primes, witnessAttached: prime ? primed : null };
}

/** A FRESH reader: subscribe from the start of the topic and count every delivery per message. */
export async function runReader(peer, desc, { run = null, since = 'all', settleMs = 2000, quietMs = 500, sleep = sleepReal, now = () => Date.now() } = {}) {
  const seen = new Map(); const ids = new Map(); const idsAll = new Map(); let last = now();
  const sub = await peer.sub(desc, (env) => {
    const key = keyOf(env); if (!key || (run && !key.startsWith(run + ':'))) return;
    seen.set(key, (seen.get(key) || 0) + 1); last = now();
    const id = idOf(env); if (id) { if (!ids.has(key)) ids.set(key, id); if (!idsAll.has(key)) idsAll.set(key, new Set()); idsAll.get(key).add(id); }
  }, since === 'live' ? {} : { since });   // 'live' = the live tail (the kernel's default); 'all' = from the start of the topic
  const end = now() + settleMs;
  while (now() < end || now() - last < quietMs) { await sleep(50); if (now() > end + 10 * settleMs) break; }
  await endSub(sub);
  return { counts: seen, ids, idsAll };
}

/**
 * One outcome per EXPECTED message, with the EVIDENCE kept: the message id the
 * witness saw and the id (or ids) the fresh reader saw. Ids are COMPARED, never
 * assumed equal because the run and index match.
 *
 * `expectedKeys` is supplied by the controller, apart from what the publisher
 * reports: the keys ("run:k") this run was meant to write. A key the publisher
 * never attempted is `not-attempted`. With no expected keys nothing was scored,
 * and a run that scored nothing is never clean.
 *
 * EXACTLY ONCE, per key: ONE live echo at the witness and ONE delivery to the
 * fresh reader, under ONE message id, and that id under no other key.
 *
 * `storedIds` is what the controller read at the root: a Set of message ids, or
 * null for NOT READ:
 *   storage 'not-read'          nothing was read; `stored` is null on every row
 *   storage 'nothing-to-check'  storage was read but no message was delivered
 *   storage 'consistent'        every delivered message's id is in the set
 *   storage 'contradicted'      a delivered message is absent from the set
 * `clean`: coverage complete and nonempty, every message ok, no stray, storage
 * not contradicted. `full`: clean AND storage read and consistent. Only a
 * `full` run may be reported as "storage verified".
 */
export function reconcile(pub, reader, storedIds = null, { expectedKeys = null } = {}) {
  // EVIDENCE IS VALIDATED BEFORE IT IS SCORED. Two publisher rows for one key, or one expected key listed twice,
  // is malformed evidence: a Map would silently keep one and the run would score as if nothing were wrong.
  const rowCount = new Map(); for (const r of pub.rows) rowCount.set(r.key, (rowCount.get(r.key) || 0) + 1);
  const duplicateRows = [...rowCount].filter(([, n]) => n > 1).map(([k]) => k);
  const expList = expectedKeys ? [...expectedKeys] : pub.rows.map((r) => r.key);
  const duplicateExpected = expectedKeys ? [...new Set(expList.filter((k, i) => expList.indexOf(k) !== i))] : [];
  const byKey = new Map(pub.rows.map((r) => [r.key, r]));
  const expected = [...new Set(expList)];
  const idKeys = new Map();   // message id -> the keys it was seen under
  const note = (id, key) => { if (!id) return; if (!idKeys.has(id)) idKeys.set(id, new Set()); idKeys.get(id).add(key); };
  for (const r of pub.rows) for (const id of (r.msgIds ?? (r.msgId ? [r.msgId] : []))) note(id, r.key);
  for (const [key, set] of (reader.idsAll ?? new Map())) for (const id of set) note(id, key);
  const out = [];
  for (const key of expected) {
    const r = byKey.get(key);
    const fresh = reader.counts.get(key) || 0;
    if (!r) { out.push({ key, k: Number(key.split(':').pop()), sent: false, confirmed: false, confirmMs: null, witnessId: null, freshId: null, witnessIds: [], freshIds: [], liveEchoes: 0, stored: null, freshReads: fresh, outcome: fresh > 0 ? 'not-attempted-yet-read' : 'not-attempted', sendError: null }); continue; }
    const witnessIds = [...(r.msgIds ?? (r.msgId ? [r.msgId] : []))];
    const freshIds = [...(reader.idsAll?.get(key) ?? (reader.ids?.get(key) ? [reader.ids.get(key)] : []))];
    const witnessId = witnessIds[0] ?? null, freshId = freshIds[0] ?? null;
    const ids = new Set([...witnessIds, ...freshIds]);
    let outcome;
    if (r.sentAt === null) outcome = fresh > 0 ? 'send-failed-yet-read' : 'send-failed';
    else if (fresh > 1) outcome = 'duplicated';
    else if (r.confirmedAt === null) outcome = fresh === 1 ? 'sent-unconfirmed-read-once' : 'sent-unconfirmed-unread';
    else if (fresh !== 1) outcome = 'confirmed-but-unread';
    else if (rowCount.get(key) > 1) outcome = 'duplicate-row';                                 // two publisher rows for one key: malformed evidence
    else if (!Number.isInteger(r.echoes) || r.echoes < 1) outcome = 'echo-missing';             // confirmed without a counted live echo: malformed evidence
    else if (r.echoes > 1) outcome = 'duplicated-live';                                        // the witness was delivered it more than once
    else if (witnessIds.length > 1 || freshIds.length > 1) outcome = 'id-ambiguous';          // one key under two message ids
    else if (!witnessId || !freshId) outcome = 'id-missing';                                  // delivered, but an id was not seen: not evidence
    else if (witnessId !== freshId) outcome = 'id-mismatch';                                  // the witness and the fresh reader saw different messages
    else if ([...ids].some((id) => idKeys.get(id).size > 1)) outcome = 'id-reused';            // one message id under two keys
    else outcome = 'ok';
    const stored = storedIds === null ? null : (ids.size === 0 ? null : [...ids].every((id) => storedIds.has(id)));
    out.push({ key, k: r.k, sent: r.sentAt !== null, confirmed: r.confirmedAt !== null, confirmMs: r.confirmedAt !== null && r.sentAt !== null ? r.confirmedAt - r.sentAt : null,
      witnessId, freshId, witnessIds, freshIds, liveEchoes: Number.isInteger(r.echoes) ? r.echoes : null, stored, freshReads: fresh, outcome, sendError: r.sendError });
  }
  const counts = {}; for (const o of out) counts[o.outcome] = (counts[o.outcome] || 0) + 1;
  const exp = new Set(expected);
  const strays = [...new Set([...reader.counts.keys(), ...pub.rows.map((r) => r.key)])].filter((k) => !exp.has(k)).length;   // read, or written, outside the expected set
  const attempted = out.filter((o) => !o.outcome.startsWith('not-attempted')).length;
  const coverage = { expected: expected.length, attempted, complete: expected.length > 0 && attempted === expected.length };
  const delivered = out.filter((o) => o.freshReads > 0 || o.confirmed);
  const storage = storedIds === null ? 'not-read' : (delivered.length === 0 ? 'nothing-to-check' : (delivered.every((o) => o.stored === true) ? 'consistent' : 'contradicted'));
  const malformed = { duplicateRows, duplicateExpected };
  const wellFormed = duplicateRows.length === 0 && duplicateExpected.length === 0;
  const clean = wellFormed && coverage.complete && out.every((o) => o.outcome === 'ok') && strays === 0 && storage !== 'contradicted';
  return { messages: out, counts, total: out.length, coverage, strays, storage, malformed, wellFormed, clean, full: clean && storage === 'consistent' };
}

/**
 * THE EMPTY HAND-OVER is scored on its own, before any scored message is sent.
 * It is empty only if every fact below was READ and is as stated; a fact not
 * read is `null` and the phase is then `unverified`, never `empty`.
 */
export function scoreEmptyPhase({ sentBeforeRelease, storedAtOldRoot, storedAtNewRoot, primes }) {
  const facts = { publisherSentNothing: Number.isInteger(sentBeforeRelease) ? sentBeforeRelease === 0 : null, noPrimingMessage: Number.isInteger(primes) ? primes === 0 : null,
    oldRootHeldNothing: storedAtOldRoot instanceof Set ? storedAtOldRoot.size === 0 : null, newRootHeldNothing: storedAtNewRoot instanceof Set ? storedAtNewRoot.size === 0 : null };
  const vals = Object.values(facts);
  return { facts, verdict: vals.some((v) => v === false) ? 'not-empty' : (vals.some((v) => v === null) ? 'unverified' : 'empty') };
}

/** The service check the rollback runs before it disarms: publish, read back live, and replay from the start, through a given pair of peers. Message ids are compared between the live read and the replay. */
export async function serviceCheck(writer, reader, desc, { author, run, n = 3, intervalMs = 200, settleMs = 1500, primeWaitMs = 15000, sleep = sleepReal, now = () => Date.now() } = {}) {
  // LIVE: the reader is the publisher's witness, shown attached by a priming message first.
  let pub;
  try { pub = await runPublisher(writer, desc, { author, witness: reader, run, count: n, intervalMs, sleep, now, confirmWaitMs: settleMs, primeWaitMs }); }
  catch (e) { return { ok: false, published: 0, readLive: 0, replayed: 0, idsMatch: 0, n, why: String(e?.message || e).slice(0, 160) }; }
  // REPLAY: the same reader, from the start of the topic.
  const replay = await runReader(reader, desc, { run, since: 'all', settleMs, sleep, now });
  const published = pub.rows.filter((r) => r.sentAt !== null).length;
  const readLive = pub.rows.filter((r) => r.confirmedAt !== null && r.echoes === 1).length;
  const replayed = pub.rows.filter((r) => (replay.counts.get(r.key) || 0) === 1).length;
  const idsMatch = pub.rows.filter((r) => { const a = [...r.msgIds], b = [...(replay.idsAll.get(r.key) ?? [])]; return a.length === 1 && b.length === 1 && a[0] === b[0]; }).length;
  const ok = published === n && readLive === n && replayed === n && idsMatch === n;
  return { ok, published, readLive, replayed, idsMatch, n, ids: pub.rows.map((r) => ({ k: r.k, live: [...r.msgIds], replay: [...(replay.idsAll.get(r.key) ?? [])] })), why: ok ? null : (idsMatch !== n && published === n && readLive === n && replayed === n ? 'message ids differ between the live read and the replay' : 'counts differ') };
}
