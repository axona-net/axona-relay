// two-roots-measure / test-reader-driver.mjs
// reader-driver.mjs on fakes: a reader, a census and a winner's store that record what they were asked, on a manual clock.
import { makeReconcile } from './reader-driver.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify, mid = (i) => String(i).padStart(4, '0') + 'e'.repeat(60), W = 'b2'.repeat(33), X = 'a1'.repeat(33);
const EXP = Array.from({ length: 30 }, (_, i) => mid(i)), RUN = { reader: { rank: 7, serves: false, sameRegion: true, fullMesh: true, replayBudgetMs: 30_000 } };
// a world: time moves only by sleep; `deliver` is [[atMs, id], ...] after the subscribe; rootsAt(ms since join) -> ids or throws
const world = (o = {}) => {
  const w = { t: 7_000_000, calls: [], live: o.live ?? (() => true), subAt: null, sent: 0, left: false, joined: false, timers: [], ...o };
  w.sleep = (ms) => new Promise((res) => { w.timers.push({ at: w.t + Math.max(0, ms), res }); });
  w.step = () => { if (!w.timers.length) return false; w.timers.sort((a, b) => a.at - b.at); const x = w.timers.shift(); w.t = Math.max(w.t, x.at); pump(); x.res(); return true; };
  const deliver = o.deliver ?? EXP.map((id) => [1200, id]);
  w.tok = { live: () => w.live(w), ...(o.check ? { check: async () => { w.calls.push('check'); return o.check(w); }, began: () => { w.began = (w.began ?? 0) + 1; } } : {}) };
  let on = null;
  function pump() { if (on && w.subAt !== null && !w.left) for (const [at, id] of deliver.slice(w.sent)) { if (w.t - w.subAt >= at) { on(id); w.sent++; } else break; } }
  w.reader = { describe: async () => { w.calls.push('describe'); return 'describe' in o ? o.describe : { rank: 7, serves: false, sameRegion: true, fullMesh: true }; },
    join: async () => { w.calls.push('join'); w.joined = true; w.joinAt = w.t; if (o.joinThrows) throw new Error('join failed after attaching'); return o.joinOk ?? true; },
    firstLink: async () => { w.calls.push('firstLink'); return 'firstLink' in o ? o.firstLink : { roleEvidence: true }; },
    subscribe: async (f) => { w.calls.push('subscribe'); if (o.subscribeThrows) throw new Error('subscribe refused'); on = f; w.subAt = w.t; pump(); if (o.subscribeMs) await w.sleep(o.subscribeMs); },
    holdsRoot: async () => (o.readerRootAt !== undefined && w.t - w.joinAt >= o.readerRootAt ? true : (o.holdsRoot === undefined ? false : o.holdsRoot)),
    leave: async () => { w.calls.push('leave'); if (o.leaveThrows) throw new Error('stuck'); if (o.dupAtLeave && on) on(o.dupAtLeave); if (o.leaveMs) await w.sleep(o.leaveMs); w.left = o.leaveOk ?? true; if (o.dupAfterLeft && on) w.sleep(100).then(() => on(o.dupAfterLeft)); return w.left; } };
  w.roots = async () => { const ms = w.joined ? w.t - w.joinAt : -1; if (o.rootsMs) { const d = o.rootsMs(ms, w); if (d > 0) await w.sleep(d); } const r = (o.rootsAt ?? (() => [W]))(ms, w); if (r === 'throw') throw new Error('census unknown'); return r.map((id) => ({ id })); };
  w.winnerIds = async (id) => { w.calls.push('winnerIds'); w.askedWinner = id; if (o.heldMs) await w.sleep(o.heldMs); if (o.heldThrows) throw new Error('not readable'); return 'held' in o ? o.held : [...EXP]; };
  w.rec = makeReconcile({ reader: w.reader, roots: w.roots, winnerIds: w.winnerIds, now: () => w.t, sleep: w.sleep, ...(o.recOpts ?? {}) });
  return w;
};
const run = async (o, expected = EXP, runObj = RUN, known = { survivor: W }) => { const w = world(o); let r = null, err = null, done = false, e0 = null;
  const p = w.rec(runObj, expected, w.tok, known).then((v) => { r = v; }, (e) => { err = String(e.message); e0 = e; }).finally(() => { done = true; });
  // every task runs until it waits; only then does time move to the earliest waker
  for (let idle = 0; !done && idle < 50;) { for (let i = 0; i < 6; i++) await new Promise((res) => setImmediate(res)); if (done) break; if (w.step()) idle = 0; else idle++; }
  await Promise.race([p, new Promise((res) => setTimeout(res, 50))]);
  return { w, r, err, e0, hung: !done }; };
// what the controller's gate reads of a reconciliation
const gate = (r, sole = W) => r !== null && r.exactUnion === true && r.unionSource === 'winner' && r.freshReplayFull === true && r.readerRank === 7 && r.readerServes === false && r.readerSameRegion === true && r.readerFullMesh === true && Number.isFinite(r.replayMs) && r.replayMs <= 30_000 && r.winnerAtJoin === sole && r.winnerAtExit === sole && r.fullIds === true && r.roleEvidence === true && r.readerHeldRoot === false && r.rootsDuringReplay === 1 && r.rootsAfterReader === 1 && r.winnerSteady === true;
console.log('test-reader-driver: the reader\'s reconciliation, on fakes');

{ // 1 the clean reconciliation
  const { w, r } = await run({});
  check('1 A CLEAN RECONCILIATION OPENS EVERY ITEM THE GATE READS OF IT: thirty full ids replayed once each 1.2 s after the subscribe, the winner holds exactly those thirty, one root from the join to after the reader left, the reader as stated. The reader joined, was asked for its first link, subscribed, was watched for 2.5 s at least, LEFT, and the roots were read again half a second later',
    gate(r) && r.replayMs >= 1200 && r.replayMs <= 1300 && r.left === true && r.joined === true && J(w.calls.filter((c) => c !== 'winnerIds')) === J(['describe', 'join', 'firstLink', 'subscribe', 'leave']) && w.askedWinner === W && w.t - 7_000_000 >= 3000 && r.received === 30 && r.missing.length === 0, J([r && { replayMs: r.replayMs, left: r.left, roots: r.rootsDuringReplay, after: r.rootsAfterReader }, w.calls, w.t]));
}
{ // 2 the token, and the reader always leaves
  const dead = await run({ live: () => false }), afterDescribe = await run({ live: (w) => !w.calls.includes('describe') });
  const thrown = await run({ subscribeThrows: true }), noJoin = await run({ joinOk: false });
  const stuck = await run({ leaveOk: false }), stuckThrow = await run({ leaveThrows: true });
  check('2 THE JOIN IS A WRITE, AND A READER THAT JOINED ALWAYS LEAVES: a dead token, and one that dies while the reader is being described, join nothing and open nothing. A subscribe that throws after the join still ends with the reader asked to leave, and the error is passed on. A join that is refused is thrown. A reader that answers "not left", or throws when asked to leave, is THROWN with the reason: no result is returned beside a reader still in the mesh',
    dead.r.joined === false && dead.r.stoppedEarly === true && dead.w.calls.length === 0 && !gate(dead.r) && afterDescribe.r.joined === false && !afterDescribe.w.calls.includes('join') && afterDescribe.r.readerRank === 7
    && thrown.r === null && thrown.err.includes('subscribe refused') && thrown.w.calls.includes('leave') && noJoin.r === null && noJoin.err.includes('did not join')
    && stuck.r === null && stuck.err.includes('did not leave') && stuckThrow.r === null && stuckThrow.err.includes('did not leave'), J([dead.r, afterDescribe.r, thrown.err, thrown.w.calls, noJoin.err, stuck.err, stuckThrow.err]));
}
{ // 3 the replay
  const late = await run({ deliver: EXP.map((id) => [id === mid(29) ? 31_000 : 1000, id]) });
  const dup = await run({ deliver: [...EXP.map((id) => [1000, id]), [1100, mid(3)]] }), extra = await run({ deliver: [...EXP.map((id) => [1000, id]), [1100, mid(99)]] });
  const slow = await run({ deliver: EXP.map((id) => [29_000, id]) });
  check('3 EVERY ID ONCE, INSIDE THE BUDGET: one id that arrives after the 30 s budget leaves the replay unfinished (no replay time, one missing): the watch ends at the budget, the reader leaves, and the roots are read for 5 s more; an id delivered twice and an id nobody expected each make the replay not full; a replay that completes at 29 s is full and reports its time',
    late.r.replayMs === null && late.r.missing.length === 1 && late.r.freshReplayFull === false && late.w.t - 7_000_000 >= 35_000 && late.w.t - 7_000_000 < 35_600 && !gate(late.r) && dup.r.freshReplayFull === false && J(dup.r.duplicated) === J([mid(3)]) && extra.r.freshReplayFull === false && J(extra.r.unexpected) === J([mid(99)]) && gate(slow.r) && slow.r.replayMs >= 29_000, J([late.r.replayMs, late.r.missing.length, late.w.t, dup.r.duplicated, extra.r.unexpected, slow.r.replayMs]));
}
{ // 4 the union, read from the winner itself
  const fewer = await run({ held: EXP.slice(1) }), more = await run({ held: [...EXP, mid(77)] }), twice = await run({ held: [...EXP.slice(1), EXP[1]] }), other = await run({ held: [...EXP.slice(1), mid(77)] });
  const notRead = await run({ held: null }), threw = await run({ heldThrows: true }), noWinner = await run({ rootsAt: (ms) => (ms > 2000 ? [W, X] : [W]) });
  check('4 THE WINNER HOLDS EXACTLY THE UNION, AND IT WAS READ FROM THE WINNER: one id fewer, one more, the right count with one id twice, and the right count with one id replaced are each not the union. A store that could not be read, or threw, is reported "not-read" and is not the union. With two roots at the end there is no winner to read, and none is asked',
    [fewer, more, twice, other].every((x) => x.r.exactUnion === false && x.r.unionSource === 'winner' && !gate(x.r)) && [notRead, threw].every((x) => x.r.exactUnion === false && x.r.unionSource === 'not-read' && x.r.winnerHolds === null) && noWinner.r.winnerAtExit === null && noWinner.r.unionSource === 'not-read' && !noWinner.w.calls.includes('winnerIds'), J([fewer, more, twice, other, notRead, threw, noWinner].map((x) => [x.r.exactUnion, x.r.unionSource])));
}
{ // 5 the roots while the reader is there, and after
  const second = await run({ rootsAt: (ms) => (ms >= 1000 && ms < 1500 ? [W, X] : [W]) }), none = await run({ rootsAt: (ms) => (ms >= 1000 && ms < 1500 ? [] : [W]) });
  const readerRoot = await run({ readerRootAt: 800 }), changed = await run({ rootsAt: (ms) => (ms >= 1500 ? [X] : [W]) });
  const blind = await run({ rootsAt: (ms) => (ms >= 1000 && ms < 1500 ? 'throw' : [W]) }), blindReader = await run({ holdsRoot: null });
  const afterTwo = await run({ rootsAt: (ms, w) => (w.left ? [W, X] : [W]) }), afterBlind = await run({ rootsAt: (ms, w) => (w.left ? 'throw' : [W]) });
  check('5 ONE ROOT, THE SAME ONE, THE WHOLE TIME, AND WHAT COULD NOT BE READ IS NULL: a second root for half a second of the replay reads 2; no root for half a second reads 0; a reader that holds a root at any sample is reported; a winner that is one node at the join and another at the exit is reported as two different ids. A census that cannot answer for half a second, and a reader that cannot say whether it holds a root, read NULL, not 1 and not false. Two roots after the reader left read 2; a census that cannot answer then reads null',
    second.r.rootsDuringReplay === 2 && none.r.rootsDuringReplay === 0 && readerRoot.r.readerHeldRoot === true && changed.r.winnerAtJoin === W && changed.r.winnerAtExit === X && !gate(changed.r) && blind.r.rootsDuringReplay === null && blindReader.r.readerHeldRoot === null && blindReader.r.rootsDuringReplay === null
    && afterTwo.r.rootsAfterReader === 2 && afterBlind.r.rootsAfterReader === null && [second, none, readerRoot, blind, blindReader, afterTwo, afterBlind].every((x) => !gate(x.r)), J([second.r.rootsDuringReplay, none.r.rootsDuringReplay, readerRoot.r.readerHeldRoot, [changed.r.winnerAtJoin === W, changed.r.winnerAtExit === X], blind.r.rootsDuringReplay, blindReader.r.readerHeldRoot, afterTwo.r.rootsAfterReader, afterBlind.r.rootsAfterReader]));
}
{ // 6 the reader's own facts, full ids and role evidence
  const facts = [[{ rank: 2, serves: false, sameRegion: true, fullMesh: true }, 'readerRank', 2], [{ rank: 7, serves: true, sameRegion: true, fullMesh: true }, 'readerServes', true], [{ rank: 7, serves: false, sameRegion: false, fullMesh: true }, 'readerSameRegion', false], [{ rank: 7, serves: false, sameRegion: true, fullMesh: false }, 'readerFullMesh', false],
    [{ rank: 7, serves: false, sameRegion: true }, 'readerFullMesh', null], [{ rank: '7', serves: 'no', sameRegion: 1, fullMesh: 'yes' }, 'readerRank', null], [null, 'readerSameRegion', null]];
  const got = []; for (const [describe, field, val] of facts) { const x = await run({ describe }); got.push(x.r[field] === val && !gate(x.r)); }
  const shortIds = await run({ deliver: EXP.map((id) => [1000, id.slice(0, 12)]), held: EXP.map((id) => id.slice(0, 12)) }, EXP.map((id) => id.slice(0, 12)));
  const noRoles = await run({ firstLink: { roleEvidence: false } }), noLinkFact = await run({ firstLink: null });
  check('6 THE READER IS REPORTED AS IT IS: a reader at rank 2, one that serves, one outside the region, one not on a full mesh are each reported so and open nothing; a fact the reader does not give, or gives as a string or a number where a yes or no is due, is null. A reconciliation on 12-hex ids is clean in every other way and reports fullIds false. Role evidence that the first link did not give, or did not report, is false',
    got.every((x) => x === true) && shortIds.r.freshReplayFull === true && shortIds.r.exactUnion === true && shortIds.r.fullIds === false && !gate(shortIds.r) && noRoles.r.roleEvidence === false && noLinkFact.r.roleEvidence === false, J([got, shortIds.r.fullIds, noRoles.r.roleEvidence, noLinkFact.r.roleEvidence]));
}
{ // 7 what it refuses to start on
  const noBudget = await run({}, EXP, { reader: { rank: 7 } }), nothing = await run({}, []);
  let built = true; try { makeReconcile({ reader: { join: async () => true }, roots: async () => [], winnerIds: async () => [] }); built = false; } catch { /* refused */ }
  check('7 NOTHING IS GUESSED: a run that states no replay budget, and a reconciliation with nothing expected, are thrown before the reader is described or joined; a reader that lacks any of its six calls is not built',
    noBudget.err?.includes('replay budget') && noBudget.w.calls.length === 0 && nothing.err?.includes('nothing is expected') && nothing.w.calls.length === 0 && built === true, J([noBudget.err, nothing.err, built]));
}
{ // 8 the winner, at every sample (Aster f2f17427, 1)
  const flip = await run({ rootsAt: (ms) => (ms >= 500 && ms < 1500 ? [X] : [W]) });                              // B at the join, A ALONE for a second, B at the exit
  const hidden = await run({ subscribeMs: 2000, deliver: EXP.map((id) => [2100, id]), rootsAt: (ms) => (ms >= 300 && ms < 1700 ? [X] : [W]) });   // the same, wholly inside the subscribe's own wait
  const hiddenHeld = await run({ heldMs: 2000, rootsAt: (ms, w) => (w.calls.includes('winnerIds') && !w.left && ms % 2000 > 300 && ms % 2000 < 1700 ? [X] : [W]) });
  const noSurvivor = await run({}, EXP, RUN, {});
  const blind = await run({ rootsAt: (ms) => (ms >= 1000 && ms < 1500 ? 'throw' : [W]) }), afterLeft = await run({ rootsAt: (ms, w) => (w.left ? [X] : [W]) });
  check('8 THE WINNER IS COMPARED AT EVERY SAMPLE, AND THE SAMPLING DOES NOT STOP FOR AN AWAIT: B is the survivor. With B at the join, A alone for one second and B again at the exit the reconciliation reports the winner NOT steady and opens nothing. The same when A stands only while the subscribe is still resolving, and only while the winner\'s store is being read. A reconciliation that was told no survivor reports steady as unknown, not as true; so does one whose census could not answer for half a second. Another node standing as the one root AFTER the reader has left is not steady either, though the count still reads one',
    flip.r?.winnerSteady === false && !gate(flip.r) && hidden.r?.winnerSteady === false && !gate(hidden.r) && hiddenHeld.r?.winnerSteady === false && noSurvivor.r?.winnerSteady === null && !gate(noSurvivor.r) && blind.r?.winnerSteady === null && afterLeft.r?.winnerSteady === false && afterLeft.r?.rootsAfterReader === 1 && !gate(afterLeft.r),
    J([flip, hidden, hiddenHeld, noSurvivor].map((x) => [x.r?.winnerSteady ?? 'unsaid', gate(x.r), x.r?.rootsDuringReplay, x.err, x.hung])));
}
{ // 9 the replay time (finding 2)
  const lateByAwait = await run({ deliver: EXP.map((id) => [id === mid(29) ? 30_050 : 1000, id]), rootsMs: (ms) => (ms >= 29_950 && ms < 30_050 ? 100 : 0) });   // the census is slow just as the last id arrives late
  const slowSubscribe = await run({ deliver: EXP.map((id) => [0, id]), subscribeMs: 30_001 });                    // every id at once; the subscribe call itself resolves after the budget
  const dupAtLeave = await run({ dupAtLeave: mid(3) }), dupAfterLeft = await run({ dupAfterLeft: mid(3) }), strayAfterLeft = await run({ dupAfterLeft: 'abcd' });
  check('9 THE REPLAY TIME IS THE TIME OF THE LAST REQUIRED FIRST DELIVERY, STAMPED WHEN IT ARRIVES: an id that arrives 30,050 ms after the subscribe is over the 30 s budget whatever the census was doing at the time: the replay is not inside the budget and nothing opens. Thirty ids delivered at once are a full replay at about 0 ms even when the subscribe call itself resolves after 30 s. A duplicate that arrives while the reader is leaving is counted: the replay is not full. One that arrives after the reader has left is not this reader\'s replay and is not counted',
    (lateByAwait.r?.replayMs === null || lateByAwait.r?.replayMs > 30_000) && !gate(lateByAwait.r) && slowSubscribe.r?.freshReplayFull === true && slowSubscribe.r?.replayMs !== null && slowSubscribe.r?.replayMs <= 100 && dupAtLeave.r?.freshReplayFull === false && J(dupAtLeave.r?.duplicated) === J([mid(3)]) && dupAfterLeft.r?.freshReplayFull === true && dupAfterLeft.r?.duplicated.length === 0 && strayAfterLeft.r?.received === 30 && strayAfterLeft.r?.fullIds === true && gate(strayAfterLeft.r),
    J([[lateByAwait.r?.replayMs, gate(lateByAwait.r)], [slowSubscribe.r?.replayMs, slowSubscribe.r?.freshReplayFull], [dupAtLeave.r?.freshReplayFull, dupAtLeave.r?.duplicated], [lateByAwait.err, slowSubscribe.err, dupAtLeave.err]]));
}
{ // 10 teardown (finding 3)
  const partial = await run({ joinThrows: true }), both = await run({ subscribeThrows: true, leaveOk: false }), bothThrow = await run({ joinThrows: true, leaveThrows: true });
  check('10 EVERY JOIN ATTEMPT IS TORN DOWN, AND TWO FAILURES ARE TWO FAILURES: a join that attaches and then throws is followed by a leave, and the error carries that the reader left. A subscribe that fails with a reader that then will not leave reports BOTH, and carries that the reader did NOT leave. The same when the join and the leave both throw',
    partial.r === null && partial.w.calls.includes('leave') && partial.err.includes('join failed') && partial.e0?.readerLeft === true && both.err.includes('subscribe refused') && both.err.includes('did not leave') && both.e0?.readerLeft === false && bothThrow.err.includes('join failed') && bothThrow.err.includes('did not leave') && bothThrow.e0?.readerLeft === false,
    J([[partial.w.calls, partial.err, partial.e0?.readerLeft], [both.err, both.e0?.readerLeft], [bothThrow.err, bothThrow.e0?.readerLeft]]));
}
{ // 11 the reader's own full id, for the controller's rank
  const ID = 'C3'.repeat(33), base = { rank: 7, serves: false, sameRegion: true, fullMesh: true };
  const ok = await run({ describe: { ...base, id: ID } }), short = await run({ describe: { ...base, id: ID.slice(0, 64) } }), notHex = await run({ describe: { ...base, id: 'zz' + ID.slice(2) } }), none = await run({ describe: base }), num = await run({ describe: { ...base, id: 7 } });
  check('11 THE READER REPORTS ITS OWN FULL ID OR NONE: a 66-hex id from the reader\'s own description is reported lower-cased as readerId; a 64-hex id, one that is not hex, a number, and no id at all are each reported as null, never as a shorter or a guessed id',
    ok.r.readerId === ID.toLowerCase() && [short, notHex, none, num].every((x) => x.r.readerId === null), JSON.stringify([ok.r.readerId, short.r.readerId, notHex.r.readerId, none.r.readerId, num.r.readerId]));
}
{ // 12 after the departure: two answers that span the window, or unknown (Aster 4fbab659)
  const slowAfter = await run({ rootsMs: (t, w) => (w.left ? 5100 : 0) }), control = await run({});
  let n = 0; const oneGap = await run({ rootsMs: (t, w) => (w.left && ++n === 3 ? 3500 : 0) });           // the third census after the departure takes 3.5 s, the others answer at once
  const deaf = await run({ rootsMs: (t, w) => (w.left ? 10_000_000 : 0) });                              // the census stops answering once the reader has left
  const unknown = (x) => x.r !== null && !gate(x.r) && x.r.rootsAfterReader === null && x.r.winnerSteady === null && x.r.afterSufficient === false;
  // each rule alone, with the other bounds set wide: ONE answer inside a patient census bound; and every census answering, 1.5 s apart, under a 1 s gap bound
  const oneAnswer = await run({ rootsMs: (t, w) => (w.left ? 5100 : 0), recOpts: { censusMs: 60_000, maxGapMs: 60_000 } }), wideGaps = await run({ rootsMs: (t, w) => (w.left ? 1500 : 0), recOpts: { maxGapMs: 1000 } });
  let k = 0; const firstLate = await run({ rootsMs: (t, w) => (w.left && ++k === 1 ? 4000 : 0), recOpts: { censusMs: 60_000 } });   // the FIRST census after the departure answers after 4 s, then all at once: nobody watched those 4 s
  const sameWide = await run({ rootsMs: (t, w) => (w.left ? 1500 : 0) });                                 // the same slow census under the default 2.5 s gap bound: watched
  check('12 ONE ANSWER AFTER THE DEPARTURE IS NOT A WATCH: with a census that takes 5.1 s once the reader has left, nothing is known of the roots after it: the count is null, steadiness is null, the gate stays shut. The same when a single census in the window takes 3.5 s (a gap nobody watched), and when the census stops answering altogether, which returns and does not hang. With the bounds set wide, a single answer is still not a watch; with every census answering 1.5 s apart under a 1 s gap bound, it is not one either, and under the default 2.5 s bound it is. A first answer that takes 4 s, followed by prompt ones, leaves the first 4 s unwatched: unknown. The control, answering at once, has many answers across the window and opens',
    unknown(slowAfter) && unknown(oneGap) && !deaf.hung && unknown(deaf) && unknown(oneAnswer) && oneAnswer.r.samplesAfterOk === 1 && unknown(wideGaps) && wideGaps.r.samplesAfterOk >= 2 && unknown(firstLate) && firstLate.r.samplesAfterOk >= 2 && gate(sameWide.r) && gate(control.r) && control.r.afterSufficient === true && control.r.samplesAfterOk >= 2 && control.r.afterSpanMs >= 4000 && control.r.afterMaxGapMs <= 2500,
    J([slowAfter, oneGap, deaf, oneAnswer, wideGaps, firstLate, sameWide, control].map((x) => x.r && [gate(x.r), x.r.rootsAfterReader, x.r.winnerSteady, x.r.samplesAfter, x.r.samplesAfterOk ?? null, x.r.afterSpanMs ?? null, x.r.afterMaxGapMs ?? null, x.hung])));
}
{ // 13 a root the reader held for a moment, said by its first link
  const flash = await run({ firstLink: { roleEvidence: true, roleEvents: [{ isRoot: true }, { isRoot: false }] } }), quiet = await run({ firstLink: { roleEvidence: true, roleEvents: [{ isRoot: false }, { isRoot: false }] } });
  const odd = await run({ firstLink: { roleEvidence: true, roleEvents: [{ isRoot: false }, { nature: 'root' }] } }), noList = await run({ firstLink: { roleEvidence: true } });
  check('13 A ROOT THE READER HELD AND GAVE UP IS STILL A ROOT IT HELD: role events from the first link that say root and then not root latch readerHeldRoot true, though every later question to the reader says it holds none, and the gate stays shut. Events that never say root leave it false and the gate open. An event that does not say either way makes it null. A first link with no event list changes nothing',
    flash.r.readerHeldRoot === true && !gate(flash.r) && flash.r.readerRootEvent === true && quiet.r.readerHeldRoot === false && gate(quiet.r) && odd.r.readerHeldRoot === null && !gate(odd.r) && noList.r.readerHeldRoot === false && gate(noList.r),
    J([flash, quiet, odd, noList].map((x) => x.r && [x.r.readerHeldRoot, x.r.readerRootEvent ?? null, gate(x.r)])));
}
{ // 14 a stop that arrives while the reader is joining
  const inJoin = await run({ live: (w) => !w.calls.includes('join') }), inLink = await run({ live: (w) => !w.calls.includes('firstLink') }), stuck = await run({ live: (w) => !w.calls.includes('join'), leaveOk: false });
  check('14 A STOP DURING THE JOIN IS HEEDED BEFORE THE SUBSCRIBE, AND THE READER STILL LEAVES: a token that dies while the reader joins, or while its first link is read, means no subscribe is made (and, when it died during the join, the first link is not asked for either); the reader is asked to leave and the result says joined, stopped early, left. If it will not leave, that is thrown as before',
    [inJoin, inLink].every((x) => x.r !== null && x.r.joined === true && x.r.stoppedEarly === true && x.r.left === true && !x.w.calls.includes('subscribe') && x.w.calls.includes('leave') && !gate(x.r)) && !inJoin.w.calls.includes('firstLink') && inLink.w.calls.includes('firstLink') && stuck.r === null && /did not leave/.test(String(stuck.err)) && stuck.e0?.readerLeft === false,
    J([[inJoin.r, inJoin.w.calls], [inLink.r, inLink.w.calls], [stuck.err]]));
}
{ // 15 malformed role evidence (Aster 830bcfcd)
  const str = await run({ firstLink: { roleEvidence: true, roleEvents: 'none' } }), obj = await run({ firstLink: { roleEvidence: true, roleEvents: { isRoot: false } } }), nul = await run({ firstLink: { roleEvidence: true, roleEvents: null } });
  const inner = await run({ firstLink: { roleEvidence: true, roleEvents: [{ isRoot: false }, 'x'] } }), absent = await run({ firstLink: { roleEvidence: true } });
  const shut = (x) => x.r !== null && !gate(x.r) && x.r.roleEvidence === false && x.r.readerHeldRoot === null && x.r.roleEventsMalformed === true;
  check('15 ROLE EVIDENCE THAT IS NOT A LIST IS NOT EVIDENCE: a first link that says it has role evidence and gives a string, an object or null where the event list should be is reported with roleEvidence false, the reader\'s root unknown, and the gate shut. A list with an entry that is not an event leaves the root unknown too. A first link with NO event field at all is unchanged: the gate opens',
    shut(str) && shut(obj) && shut(nul) && inner.r.readerHeldRoot === null && !gate(inner.r) && gate(absent.r) && absent.r.roleEventsMalformed === false,
    J([str, obj, nul, inner, absent].map((x) => x.r && [x.r.roleEvidence, x.r.readerHeldRoot, x.r.roleEventsMalformed ?? null, gate(x.r)])));
}
{ // 16 the latch, where the token can ask it (revision 24)
  const clearAll = await run({ check: () => true }), beforeJoin = await run({ check: () => false }), beforeSub = await run({ check: (w) => !w.calls.includes('join') });
  check('16 THE RELEASE IS ASKED IMMEDIATELY BEFORE THE JOIN AND BEFORE THE SUBSCRIBE: with a token that can ask the latch and is answered "clear" both times, the reconciliation opens as before and reports two operations begun. Answered "released" before the join, the reader never joins and nothing is left to leave. Answered "released" before the subscribe, the reader has joined, does not subscribe, and LEAVES',
    gate(clearAll.r) && clearAll.w.began === 2 && clearAll.w.calls.filter((c) => c === 'check').length === 2 && clearAll.w.calls.indexOf('check') < clearAll.w.calls.indexOf('join')
      && beforeJoin.r?.joined === false && beforeJoin.r?.stoppedEarly === true && !beforeJoin.w.calls.includes('join') && !beforeJoin.w.calls.includes('leave') && (beforeJoin.w.began ?? 0) === 0
      && beforeSub.r?.joined === true && beforeSub.r?.stoppedEarly === true && beforeSub.r?.left === true && !beforeSub.w.calls.includes('subscribe') && beforeSub.w.calls.includes('leave') && beforeSub.w.began === 1,
    J([[clearAll.w.calls, clearAll.w.began], [beforeJoin.r, beforeJoin.w.calls, beforeJoin.err], [beforeSub.r, beforeSub.w.calls]]));
}
console.log(`\ntest-reader-driver: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
