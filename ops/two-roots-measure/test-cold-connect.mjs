// two-roots-measure / test-cold-connect.mjs
// cold-connect.mjs on fakes: two ends whose connection, channel and deliveries happen at stated times on a scheduler clock.
import { captureAttempt, captureSeries } from './cold-connect.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify, TAGS = { a: 'tag-from-a', b: 'tag-from-b' };
// a world: each end connects and opens at a stated time after the dial; a tag sent at t arrives lat ms later unless told otherwise
const world = (o = {}) => {
  const w = { t: 9_000_000, timers: [], dialAt: null, sends: [], dials: 0 };
  w.sleep = (ms) => new Promise((res) => { w.timers.push({ at: w.t + ms, res }); });
  w.step = () => { if (!w.timers.length) return false; w.timers.sort((x, y) => x.at - y.at); const x = w.timers.shift(); w.t = Math.max(w.t, x.at); x.res(); return true; };
  const cfg = { a: { connectAt: 40, openAt: 60, ...(o.a || {}) }, b: { connectAt: 45, openAt: 70, ...(o.b || {}) } }, lat = o.latencyMs ?? 5;
  const inbox = { a: [], b: [] };                                         // [arrivesAt, tag]
  const end = (k, other) => ({
    dial: async () => { w.dials++; if (w.dialAt === null) w.dialAt = w.t; },
    state: () => { if (cfg[k].stateThrows) throw new Error('no state'); const e = w.dialAt === null ? -1 : w.t - w.dialAt; return { connected: cfg[k].connectAt !== null && e >= cfg[k].connectAt, open: cfg[k].openAt !== null && e >= cfg[k].openAt }; },
    send: async (tag) => { w.sends.push([k, tag, w.t - w.dialAt]); if (cfg[k].sendThrows) throw new Error(`mesh.send: peer ${other} not open`); if (cfg[k].lost) return; inbox[other].push([w.t + (cfg[k].latencyMs ?? lat), cfg[k].sendsWrong ? 'something-else' : tag]); },
    received: () => inbox[k].filter(([at]) => at <= w.t).map(([, tag]) => tag) });
  w.ends = { a: end('a', 'b'), b: end('b', 'a') };
  return w;
};
const run = async (o = {}, windowMs = 10_000) => { const w = world(o); let r = null, err = null, done = false;
  const p = captureAttempt({ ends: w.ends, now: () => w.t, sleep: w.sleep, windowMs, tags: TAGS }).then((v) => { r = v; }, (e) => { err = String(e.message); }).finally(() => { done = true; });
  for (let idle = 0; !done && idle < 50;) { for (let i = 0; i < 4; i++) await new Promise((res) => setImmediate(res)); if (done) break; if (w.step()) idle = 0; else idle++; }
  await Promise.race([p, new Promise((res) => setTimeout(res, 50))]); return { w, r, err }; };
console.log('test-cold-connect: the first connection of two peers, timed and told apart (fakes)');

{ // 1 a clean first connection
  const { w, r } = await run();
  check('1 A CLEAN FIRST CONNECTION PASSES WITH EVERY TIME IN ITS RECORD: connected at 40 and 45 ms, open at 60 and 70 ms, each end sends its tag once when BOTH are open (70 ms), both tags arrive 5 ms later, and the attempt ends there. The times are differences from the dial, not clock readings',
    r.verdict === 'pass' && r.connectedMs.a === 40 && r.connectedMs.b === 50 && r.openMs.a === 60 && r.openMs.b === 70 && r.sentMs.a === 70 && r.sentMs.b === 70 && r.deliveredMs.aToB === 80 && r.deliveredMs.bToA === 80 && r.endedMs === 80 && w.sends.length === 2 && w.dials === 2, J(r));
}
{ // 2 no open, told apart from open with nothing delivered
  const neither = await run({ a: { connectAt: null, openAt: null }, b: { connectAt: null, openAt: null } }), oneEnd = await run({ b: { connectAt: 45, openAt: null } }), late = await run({ b: { connectAt: 45, openAt: 10_050 } });
  const lostAB = await run({ a: { lost: true } }), lostBoth = await run({ a: { lost: true }, b: { lost: true } });
  check('2 NO-OPEN IS NOT OPEN-WITH-ZERO-DELIVERY: with neither end ever connected the verdict is no-open and it says no connection was reported; with b connected and its channel never open it is no-open naming b and says a connection WAS reported, and NOTHING was sent; a channel that opens 50 ms after the window is no-open. With both ends open and a\'s tag never arriving it is open-zero-delivery naming a to b; with neither arriving it names both. Each ends at the window with its times kept',
    neither.r.verdict === 'no-open' && neither.r.why.includes('no connection was reported') && oneEnd.r.verdict === 'no-open' && oneEnd.r.why.includes('end b') && oneEnd.r.why.includes('a connection was reported') && oneEnd.w.sends.length === 0 && oneEnd.r.openMs.a === 60 && late.r.verdict === 'no-open'
    && lostAB.r.verdict === 'open-zero-delivery' && lostAB.r.why.includes('a to b') && !lostAB.r.why.includes('b to a') && lostAB.r.deliveredMs.bToA === 80 && lostBoth.r.why.includes('a to b and b to a') && lostAB.r.endedMs >= 10_000 && lostAB.r.endedMs < 10_020,
    J([neither.r.why, oneEnd.r.why, late.r.verdict, lostAB.r.why, lostBoth.r.why, lostAB.r.endedMs]));
}
{ // 3 the other ways to fail
  const wrong = await run({ b: { sendsWrong: true } }), threw = await run({ b: { sendThrows: true } }), slow = await run({ a: { latencyMs: 10_500 } });
  const blind = await run({ a: { stateThrows: true } });
  check('3 A WRONG TAG, A SEND THAT THROWS, A LATE TAG, AN END THAT CANNOT SAY: something that arrives and is not the tag sent is tag-mismatch, not a delivery. An end that reported open and whose send throws is send-threw with the error kept, at once. A tag that arrives after the window is not delivered inside it: open-zero-delivery. An end whose state cannot be read never counts as open: no-open',
    wrong.r.verdict === 'tag-mismatch' && wrong.r.why.includes('b to a') && wrong.r.deliveredMs.bToA === null && J(wrong.r.wrong.bToA) === J(['something-else']) && threw.r.verdict === 'send-threw' && threw.r.sendError.b.includes('not open') && threw.r.endedMs < 200 && slow.r.verdict === 'open-zero-delivery' && slow.r.why.includes('a to b') && blind.r.verdict === 'no-open' && blind.r.why.includes('end a'),
    J([wrong.r.why, threw.r.why, slow.r.why, blind.r.why]));
}
{ // 4 the series
  const verdicts = ['no-open', 'pass', 'pass', 'open-zero-delivery', 'pass'];
  const s = await captureSeries(async (i) => ({ verdict: verdicts[i - 1], why: verdicts[i - 1] === 'pass' ? null : 'x', openMs: { a: i, b: i } }), 5);
  const good = await captureSeries(async () => ({ verdict: 'pass', why: null }), 3), thrower = await captureSeries(async (i) => { if (i === 2) throw new Error('child exited 1'); return { verdict: 'pass', why: null }; }, 3);
  let refused = false; try { await captureSeries(async () => ({ verdict: 'pass' }), 0); } catch { refused = true; }
  check('4 A RETRY THAT WORKS DOES NOT MAKE THE FIRST ATTEMPT PASS: five attempts of which the first is no-open and the next two pass: the series does NOT pass, its first verdict is no-open, the first record is kept whole, two failures are counted by kind. Three passes pass. An attempt that throws is a failure of its own kind and the series goes on. A series of no attempts is refused',
    s.pass === false && s.firstVerdict === 'no-open' && s.first.n === 1 && s.first.openMs.a === 1 && s.attempts.length === 5 && s.failures === 2 && J(s.kinds) === J({ 'no-open': 1, 'open-zero-delivery': 1 }) && good.pass === true && good.failures === 0 && thrower.pass === true && thrower.failures === 1 && thrower.kinds['attempt-threw'] === 1 && thrower.attempts.length === 3 && refused, J([s.pass, s.firstVerdict, s.kinds, good.pass, thrower.kinds, refused]));
}
{ // 5 what it refuses
  const bad = async (o) => { try { await captureAttempt({ ends: world().ends, windowMs: 1000, ...o }); return false; } catch (e) { return String(e.message); } };
  const noWindow = await bad({ windowMs: undefined }), noSend = await bad({ ends: { a: { dial: async () => {}, state: () => ({}), received: () => [] }, b: world().ends.b } }), noDial = await bad({ ends: { a: { state: () => ({}), send: async () => {}, received: () => [] }, b: world().ends.b } });
  check('5 NOTHING IS GUESSED: an attempt with no window is refused; so are an end that cannot send and a first end that cannot dial', /window/.test(noWindow) && /end a has no send/.test(noSend) && /no dial/.test(noDial), J([noWindow, noSend, noDial]));
}
{ // 6 a tag first seen at a look that falls AFTER the window is late, whatever the poll's step
  const edge = await run({ a: { latencyMs: 9_938 } }, 10_005), inTime = await run({ a: { latencyMs: 9_928 } }, 10_005);
  check('6 SEEN AFTER THE WINDOW IS LATE: with a window of 10,005 ms and a look every 10 ms, a tag that arrives at 10,008 ms is first seen at the look of 10,010 ms: the verdict is open-zero-delivery naming a to b, with the late time kept in the record. The same tag arriving at 9,998 ms is seen at 10,000 ms and passes',
    edge.r.verdict === 'open-zero-delivery' && edge.r.why.includes('a to b') && !edge.r.why.includes('b to a') && edge.r.deliveredMs.aToB === 10_010 && inTime.r.verdict === 'pass' && inTime.r.deliveredMs.aToB === 10_000,
    J([edge.r.verdict, edge.r.why, edge.r.deliveredMs, inTime.r.verdict, inTime.r.deliveredMs]));
}
console.log(`\ntest-cold-connect: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
