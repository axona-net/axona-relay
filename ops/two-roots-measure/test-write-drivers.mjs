// two-roots-measure / test-write-drivers.mjs
// write-drivers.mjs on fakes: two sides, each a publish and a seat that record what they were asked.
import { makeWriters } from './write-drivers.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify, RID = 'r'.repeat(24);
const mid = (s, i) => (s === 'A' ? 'a' : 'b') + String(i).padStart(3, '0') + 'e'.repeat(60);
// a world: every call recorded in order; `answer(side, n)` may replace what a publish returns
const world = ({ answer = null, liveFor = Infinity, seatOk = { A: true, B: true }, gate = null } = {}) => {
  const w = { calls: [], inFlight: 0, maxInFlight: 0, asked: 0 };
  w.tok = { live: () => { w.asked++; return w.calls.length < liveFor; } };
  const side = (s) => ({
    publish: async (body) => { w.calls.push(['publish', s, body]); w.inFlight++; w.maxInFlight = Math.max(w.maxInFlight, w.inFlight); if (gate) await gate(s, body.n); else await null; w.inFlight--; const a = answer ? answer(s, body.n) : undefined; if (a instanceof Error) throw a; return a !== undefined ? a : { msgId: mid(s, body.n), confirmed: true }; },
    seat: async () => { w.calls.push(['seat', s]); const v = seatOk[s]; if (v instanceof Error) throw v; return v; } });
  w.d = makeWriters({ sides: { A: side('A'), B: side('B') } });
  return w;
};
const fails = async (f, ...words) => { try { await f(); return false; } catch (e) { return words.every((x) => String(e.message).includes(x)); } };
const order = (w) => w.calls.map((c) => (c[0] === 'publish' ? `${c[1]}${c[2].n}` : `seat${c[1]}`)).join(' ');
console.log('test-write-drivers: the two drivers that write, on fakes');

{ // 1 the writes
  const w = world(), r = await w.d.writeEachSide({ runId: RID, writesPerSide: 3 }, w.tok);
  check('1 THREE WRITES ON EACH SIDE, IN TURN: A1 B1 A2 B2 A3 B3, one in flight at a time; the keys are the six confirmed ids, side by side; each body names the run, the side and the write\'s number and carries no node id; the token was asked before every write',
    order(w) === 'A1 B1 A2 B2 A3 B3' && w.maxInFlight === 1 && J(r.bySide) === J({ A: [1, 2, 3].map((i) => mid('A', i)), B: [1, 2, 3].map((i) => mid('B', i)) }) && J(r.keys) === J([...r.bySide.A, ...r.bySide.B]) && r.stoppedEarly === false && w.calls.every((c) => c[2].runId === RID && c[2].side === c[1] && !/[0-9a-f]{40}/.test(J(c[2]))) && w.asked === 6, order(w) + ' asked ' + w.asked);
}
{ // 2 the token
  const mid3 = world({ liveFor: 3 }), r = await mid3.d.writeEachSide({ runId: RID, writesPerSide: 3 }, mid3.tok);
  const dead = world({ liveFor: 0 }), r0 = await dead.d.writeEachSide({ runId: RID, writesPerSide: 3 }, dead.tok);
  const none = world(), rn = await none.d.writeEachSide({ runId: RID, writesPerSide: 2 }, null);
  check('2 NOTHING IS SENT AFTER THE TOKEN SAYS NO: a token that dies after three writes leaves exactly A1 B1 A2 sent and those three ids returned, marked stopped early; a token dead from the start, and no token at all, send nothing',
    order(mid3) === 'A1 B1 A2' && J(r.keys) === J([mid('A', 1), mid('A', 2), mid('B', 1)]) && r.stoppedEarly === true && dead.calls.length === 0 && r0.keys.length === 0 && r0.stoppedEarly === true && none.calls.length === 0 && rn.stoppedEarly === true, order(mid3) + ' | ' + J(r.keys));
}
{ // 3 the promise stays open through the last write
  let release; const held = new Promise((res) => { release = res; });
  const w = world({ gate: async (s, n) => { if (s === 'B' && n === 2) await held; } });
  let settled = false; const p = w.d.writeEachSide({ runId: RID, writesPerSide: 2 }, w.tok).then((r) => { settled = true; return r; });
  for (let i = 0; i < 20; i++) await null; await new Promise((res) => setImmediate(res));
  const before = { settled, inFlight: w.inFlight, sent: order(w) };
  release(); const r = await p;
  check('3 THE DRIVER IS NOT FINISHED WHILE A WRITE OF ITS IS ON ITS WAY: with the last write held, the driver\'s promise stays open and one write is in flight; it settles only after that write does, with all four ids',
    before.settled === false && before.inFlight === 1 && before.sent === 'A1 B1 A2 B2' && settled === true && r.keys.length === 4 && w.inFlight === 0, J(before));
}
{ // 4 a write that is not a key
  const cases = [['not confirmed', (s, n) => (s === 'B' && n === 2 ? { msgId: mid(s, n), confirmed: false } : undefined), ['write 2', 'side B', 'not confirmed']],
    ['short id', (s, n) => (s === 'A' && n === 2 ? { msgId: 'abcd1234', confirmed: true } : undefined), ['write 2', 'side A', 'no full message id']],
    ['repeated id', (s, n) => (s === 'B' && n === 2 ? { msgId: mid('B', 1), confirmed: true } : undefined), ['write 2', 'side B', 'earlier write']],
    ['no answer', (s, n) => (s === 'A' && n === 2 ? null : undefined), ['write 2', 'side A', 'no full message id']],
    ['threw', (s, n) => (s === 'B' && n === 1 ? new Error('socket closed') : undefined), ['write 1', 'side B', 'threw', 'socket closed']]];
  const ok = [], sent = [];
  for (const [, answer, words] of cases) { const w = world({ answer }); ok.push(await fails(() => w.d.writeEachSide({ runId: RID, writesPerSide: 3 }, w.tok), ...words)); sent.push(order(w)); }
  check('4 A WRITE THAT IS NOT CONFIRMED, HAS NO FULL ID, REPEATS AN ID, ANSWERS NOTHING OR THROWS is thrown with its side and number, and no write is sent after it. It is never left out of the list in silence',
    ok.every((x) => x === true) && J(sent) === J(['A1 B1 A2 B2', 'A1 B1 A2', 'A1 B1 A2 B2', 'A1 B1 A2', 'A1 B1']), J(ok) + J(sent));
}
{ // 5 the run must say
  const w = world();
  const a = await fails(() => w.d.writeEachSide({ runId: RID }, w.tok), 'how many'), b = await fails(() => w.d.writeEachSide({ runId: RID, writesPerSide: 0 }, w.tok), 'how many'), c = await fails(() => w.d.writeEachSide({ runId: RID, writesPerSide: 1.5 }, w.tok), 'how many'), e = await fails(() => w.d.writeEachSide({ writesPerSide: 2 }, w.tok), 'no id');
  let built = true; try { makeWriters({ sides: { A: { publish: async () => {}, seat: async () => {} } } }); built = false; } catch { /* refused */ }
  check('5 THE DRIVER GUESSES NOTHING: a run that does not say its writes per side (absent, zero, a fraction) or has no id is refused before any write; a driver with one side is not built',
    a && b && c && e && w.calls.length === 0 && built === true, J([a, b, c, e, w.calls.length, built]));
}
{ // 6 the seats
  const w = world(), r = await w.d.seatEachSide({ runId: RID, empty: true }, w.tok);
  const dead = world({ liveFor: 0 }), r0 = await dead.d.seatEachSide({ runId: RID, empty: true }, dead.tok);
  const half = world({ liveFor: 1 }), r1 = await half.d.seatEachSide({ runId: RID, empty: true }, half.tok);
  const refused = world({ seatOk: { A: true, B: false } }), threw = world({ seatOk: { A: new Error('no route'), B: true } });
  const f1 = await fails(() => refused.d.seatEachSide({}, refused.tok), 'side B', 'not taken'), f2 = await fails(() => threw.d.seatEachSide({}, threw.tok), 'side A', 'threw');
  check('6 THE EMPTY RUN SEATS ONE SUBSCRIBER ON EACH SIDE AND WRITES NOTHING: both seated, no publish call; a dead token seats none; a token that dies after the first seat leaves B unseated and says stopped early; a seat refused or thrown is thrown with its side, and a throw on A never reaches B',
    order(w) === 'seatA seatB' && J(r.seated) === J({ A: true, B: true }) && r.stoppedEarly === false && dead.calls.length === 0 && r0.stoppedEarly === true && order(half) === 'seatA' && J(r1.seated) === J({ A: true, B: false }) && r1.stoppedEarly === true && f1 && f2 && order(threw) === 'seatA', order(w) + ' | ' + order(half) + ' | ' + order(threw));
}
{ // 7 the token's three answers, each honoured on its own (revision 26)
  const mk = (tokOf) => { const w = world(); w.tok = tokOf(w); return w; };
  // the check says clear, and by the time it has answered the token is no longer live
  const flipped = mk((w) => { let live = true; return { live: () => live, check: async () => { live = false; return true; } }; }), rf = await flipped.d.writeEachSide({ runId: RID, writesPerSide: 2 }, flipped.tok), sf = await flipped.d.seatEachSide({}, flipped.tok);
  // live and clear, and began() refuses
  const refused = mk(() => ({ live: () => true, check: async () => true, began: () => false })), rr = await refused.d.writeEachSide({ runId: RID, writesPerSide: 2 }, refused.tok), sr = await refused.d.seatEachSide({}, refused.tok);
  const ok = mk(() => { let n = 0; const t = { live: () => true, check: async () => true, began: () => { n++; return true; }, n: () => n }; return t; }), ro = await ok.d.writeEachSide({ runId: RID, writesPerSide: 2 }, ok.tok);
  check('7 A CHECK THAT SAYS CLEAR IS NOT ENOUGH BY ITSELF: if the token stops being live while the check is being answered, nothing is published and nobody is seated. If began() refuses, nothing is published and nobody is seated. With all three saying yes, four writes go out and began() was called four times',
    flipped.calls.length === 0 && rf.stoppedEarly === true && sf.stoppedEarly === true && refused.calls.length === 0 && rr.stoppedEarly === true && sr.stoppedEarly === true && order(ok) === 'A1 B1 A2 B2' && ok.tok.n() === 4 && ro.stoppedEarly === false,
    J([flipped.calls.length, rf.stoppedEarly, refused.calls.length, rr.stoppedEarly, order(ok), ok.tok.n()]));
}
console.log(`\ntest-write-drivers: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
