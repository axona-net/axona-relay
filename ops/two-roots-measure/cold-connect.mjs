// two-roots-measure / cold-connect.mjs
// =====================================================================
// THE COLD-CONNECTION CAPTURE. A PRECONDITION of a run, never a step of it:
// run 0 dials nothing of its own (Orion 93b02522, Aster 6a11f8ef).
//
// ONE ATTEMPT is the FIRST connection of two peers in fresh state. It is
// timed on a monotonic clock from the dial:
//   connected at each end, the data channel open at each end, and one TAGGED
//   round trip each way (a sends a tag b must receive, and b one a must).
// The verdict tells apart:
//   no-open             an end never reported its channel open inside the window
//   open-zero-delivery  both ends open, and a tag never arrived
//   tag-mismatch        something arrived, and it was not the tag that was sent
//   send-threw          an end said open and its send threw
//   pass                both open and both tags delivered inside the window
// Every time it has is in the record, whatever the verdict.
//
// A SERIES keeps the FIRST attempt's record. A retry that works never turns a
// failed first attempt into a pass: the series passes only if attempt 1 did.
//
// Everything that touches a transport is handed in:
//   ends: { a, b }, each { dial?(), state() -> { connected, open }, send(tag), received() -> [tag] }
// =====================================================================
const realSleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function captureAttempt({ ends, now = () => performance.now(), sleep = realSleep, windowMs, pollMs = 10, tags = null }) {
  if (!Number.isFinite(windowMs) || windowMs <= 0) throw new Error('cold-connect: the window is not stated');
  for (const k of ['a', 'b']) for (const f of ['state', 'send', 'received']) if (typeof ends?.[k]?.[f] !== 'function') throw new Error(`cold-connect: end ${k} has no ${f}`);
  if (typeof ends.a.dial !== 'function') throw new Error('cold-connect: end a has no dial');
  const tag = tags ?? { a: `cold-a-${Math.random().toString(36).slice(2, 10)}`, b: `cold-b-${Math.random().toString(36).slice(2, 10)}` };
  const rec = { windowMs, dialAt: 0, connectedMs: { a: null, b: null }, openMs: { a: null, b: null }, sentMs: { a: null, b: null }, deliveredMs: { aToB: null, bToA: null }, wrong: { aToB: [], bToA: [] }, sendError: { a: null, b: null }, verdict: null, why: null, endedMs: null };
  const t0 = now(), el = () => Math.round((now() - t0) * 1000) / 1000;
  await ends.a.dial(); if (typeof ends.b.dial === 'function') await ends.b.dial();
  const look = () => {
    for (const k of ['a', 'b']) { let s = null; try { s = ends[k].state(); } catch { s = null; } if (s?.connected === true && rec.connectedMs[k] === null) rec.connectedMs[k] = el(); if (s?.open === true && rec.openMs[k] === null) rec.openMs[k] = el(); }
    // a's tag is looked for at b, b's at a; anything else that arrived is kept as wrong
    for (const [dir, from, to] of [['aToB', 'a', 'b'], ['bToA', 'b', 'a']]) { let got = []; try { got = ends[to].received() ?? []; } catch { got = []; } if (rec.deliveredMs[dir] === null && got.includes(tag[from])) rec.deliveredMs[dir] = el(); rec.wrong[dir] = got.filter((x) => x !== tag[from]); }
  };
  const done = (verdict, why) => { rec.verdict = verdict; rec.why = why; rec.endedMs = el(); return rec; };
  for (;;) {
    look();
    // each end sends its tag once, as soon as BOTH ends report open
    if (rec.openMs.a !== null && rec.openMs.b !== null) for (const k of ['a', 'b']) if (rec.sentMs[k] === null && rec.sendError[k] === null) { try { await ends[k].send(tag[k]); rec.sentMs[k] = el(); } catch (e) { rec.sendError[k] = String(e?.message || e).slice(0, 80); } }
    if (rec.sendError.a !== null || rec.sendError.b !== null) { look(); return done('send-threw', `end ${rec.sendError.a !== null ? 'a' : 'b'} reported its channel open and its send threw: ${rec.sendError.a ?? rec.sendError.b}`); }
    if (rec.deliveredMs.aToB !== null && rec.deliveredMs.bToA !== null) return done('pass', null);
    if (el() >= windowMs) break;
    await sleep(pollMs);
  }
  look();
  if (rec.deliveredMs.aToB !== null && rec.deliveredMs.bToA !== null && rec.endedMs === null) { /* arrived at the last look, after the window: it is recorded and it is late */ }
  const notOpen = ['a', 'b'].filter((k) => rec.openMs[k] === null);
  if (notOpen.length) return done('no-open', `end ${notOpen.join(' and ')} did not report its channel open inside ${windowMs} ms${['a', 'b'].some((k) => rec.connectedMs[k] !== null) ? ' (a connection was reported)' : ' (no connection was reported)'}`);
  const lost = [['aToB', 'a to b'], ['bToA', 'b to a']].filter(([d]) => rec.deliveredMs[d] === null || rec.deliveredMs[d] > windowMs);
  const wrong = lost.filter(([d]) => rec.wrong[d].length > 0);
  if (wrong.length) return done('tag-mismatch', `${wrong.map(([, w]) => w).join(' and ')}: something arrived and it was not the tag that was sent`);
  return done('open-zero-delivery', `both ends reported open and the tag from ${lost.map(([, w]) => w).join(' and ')} did not arrive inside ${windowMs} ms`);
}

/**
 * attempt(i) -> a record of captureAttempt, each in FRESH state (the caller's business: a new process, new peers).
 * Returns { pass, firstVerdict, first, attempts, failures, kinds }. `pass` is the FIRST attempt's and nothing else's.
 */
export async function captureSeries(attempt, n) {
  if (!Number.isInteger(n) || n < 1) throw new Error('cold-connect: the number of attempts is not stated');
  const attempts = [];
  for (let i = 1; i <= n; i++) { let r; try { r = await attempt(i); } catch (e) { r = { verdict: 'attempt-threw', why: String(e?.message || e).slice(0, 120) }; } attempts.push({ n: i, ...r }); }
  const failures = attempts.filter((r) => r.verdict !== 'pass'), kinds = {};
  for (const r of failures) kinds[r.verdict] = (kinds[r.verdict] || 0) + 1;
  return { pass: attempts[0].verdict === 'pass', firstVerdict: attempts[0].verdict, first: attempts[0], attempts, failures: failures.length, kinds };
}
