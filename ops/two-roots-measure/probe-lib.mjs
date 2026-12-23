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
    r.echoes++; if (r.confirmedAt === null) { r.confirmedAt = now(); r.msgId = idOf(env); }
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
    const row = { key, k, sendAt: now(), sentAt: null, sendError: null, confirmedAt: null, msgId: null, echoes: 0 };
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
  const seen = new Map(); const ids = new Map(); let last = now();
  const sub = await peer.sub(desc, (env) => {
    const key = keyOf(env); if (!key || (run && !key.startsWith(run + ':'))) return;
    seen.set(key, (seen.get(key) || 0) + 1); last = now();
    const id = idOf(env); if (id) ids.set(key, id);
  }, since === 'live' ? {} : { since });   // 'live' = the live tail (the kernel's default); 'all' = from the start of the topic
  const end = now() + settleMs;
  while (now() < end || now() - last < quietMs) { await sleep(50); if (now() > end + 10 * settleMs) break; }
  await endSub(sub);
  return { counts: seen, ids };
}

/**
 * One outcome per message, and the counts. `storedIds` (a Set of message ids the
 * controller read from the root) is optional: without it `stored` is null, which
 * means NOT READ, never "not stored".
 */
export function reconcile(pub, reader, storedIds = null) {
  const out = [];
  for (const r of pub.rows) {
    const fresh = reader.counts.get(r.key) || 0;
    const id = r.msgId ?? reader.ids.get(r.key) ?? null;
    const stored = storedIds ? (id ? storedIds.has(id) : null) : null;
    let outcome;
    if (r.sentAt === null) outcome = fresh > 0 ? 'send-failed-yet-read' : 'send-failed';
    else if (fresh > 1) outcome = 'duplicated';
    else if (r.confirmedAt === null) outcome = fresh === 1 ? 'sent-unconfirmed-read-once' : 'sent-unconfirmed-unread';
    else outcome = fresh === 1 ? 'ok' : 'confirmed-but-unread';
    out.push({ key: r.key, k: r.k, sent: r.sentAt !== null, confirmed: r.confirmedAt !== null, confirmMs: r.confirmedAt !== null && r.sentAt !== null ? r.confirmedAt - r.sentAt : null, stored, freshReads: fresh, outcome, sendError: r.sendError });
  }
  const counts = {}; for (const o of out) counts[o.outcome] = (counts[o.outcome] || 0) + 1;
  const strays = [...reader.counts.keys()].filter((k) => !pub.rows.some((r) => r.key === k)).length;
  return { messages: out, counts, total: out.length, strays, clean: out.every((o) => o.outcome === 'ok') && strays === 0 };
}

/** The service check the rollback runs before it disarms: publish, read back live, and replay from the start, through a given pair of peers. */
export async function serviceCheck(writer, reader, desc, { author, run, n = 3, intervalMs = 200, settleMs = 1500, primeWaitMs = 15000, sleep = sleepReal, now = () => Date.now() } = {}) {
  // LIVE: the reader is the publisher's witness, shown attached by a priming message first.
  let pub;
  try { pub = await runPublisher(writer, desc, { author, witness: reader, run, count: n, intervalMs, sleep, now, confirmWaitMs: settleMs, primeWaitMs }); }
  catch (e) { return { ok: false, published: 0, readLive: 0, replayed: 0, n, why: String(e?.message || e).slice(0, 160) }; }
  // REPLAY: the same reader, from the start of the topic.
  const replay = await runReader(reader, desc, { run, since: 'all', settleMs, sleep, now });
  const published = pub.rows.filter((r) => r.sentAt !== null).length;
  const readLive = pub.rows.filter((r) => r.confirmedAt !== null && r.echoes === 1).length;
  const replayed = pub.rows.filter((r) => (replay.counts.get(r.key) || 0) === 1).length;
  const ok = published === n && readLive === n && replayed === n;
  return { ok, published, readLive, replayed, n, why: ok ? null : 'counts differ' };
}
