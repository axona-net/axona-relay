// two-roots-measure / test-reader-driver.mjs
// reader-driver.mjs on fakes: a reader, a census and a winner's store that record what they were asked, on a manual clock.
import { makeReconcile } from './reader-driver.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify, mid = (i) => String(i).padStart(4, '0') + 'e'.repeat(60), W = 'b2'.repeat(33), X = 'a1'.repeat(33);
const EXP = Array.from({ length: 30 }, (_, i) => mid(i)), RUN = { reader: { rank: 7, serves: false, sameRegion: true, fullMesh: true, replayBudgetMs: 30_000 } };
// a world: time moves only by sleep; `deliver` is [[atMs, id], ...] after the subscribe; rootsAt(ms since join) -> ids or throws
const world = (o = {}) => {
  const w = { t: 0, calls: [], live: o.live ?? (() => true), subAt: null, sent: 0, left: false, joined: false, ...o };
  const deliver = o.deliver ?? EXP.map((id) => [1200, id]);
  w.tok = { live: () => w.live(w) };
  let on = null;
  const pump = () => { if (on && w.subAt !== null) for (const [at, id] of deliver.slice(w.sent)) { if (w.t - w.subAt >= at) { on(id); w.sent++; } else break; } };
  w.reader = { describe: async () => { w.calls.push('describe'); return 'describe' in o ? o.describe : { rank: 7, serves: false, sameRegion: true, fullMesh: true }; },
    join: async () => { w.calls.push('join'); w.joined = true; w.joinAt = w.t; return o.joinOk ?? true; },
    firstLink: async () => { w.calls.push('firstLink'); return 'firstLink' in o ? o.firstLink : { roleEvidence: true }; },
    subscribe: async (f) => { w.calls.push('subscribe'); if (o.subscribeThrows) throw new Error('subscribe refused'); on = f; w.subAt = w.t; },
    holdsRoot: async () => (o.readerRootAt !== undefined && w.t - w.joinAt >= o.readerRootAt ? true : (o.holdsRoot === undefined ? false : o.holdsRoot)),
    leave: async () => { w.calls.push('leave'); if (o.leaveThrows) throw new Error('stuck'); w.left = o.leaveOk ?? true; return w.left; } };
  w.roots = async () => { const r = (o.rootsAt ?? (() => [W]))(w.joined ? w.t - w.joinAt : -1, w); if (r === 'throw') throw new Error('census unknown'); return r.map((id) => ({ id })); };
  w.winnerIds = async (id) => { w.calls.push('winnerIds'); w.askedWinner = id; if (o.heldThrows) throw new Error('not readable'); return 'held' in o ? o.held : [...EXP]; };
  w.rec = makeReconcile({ reader: w.reader, roots: w.roots, winnerIds: w.winnerIds, now: () => w.t, sleep: async (ms) => { w.t += ms; pump(); } });
  return w;
};
const run = async (o, expected = EXP, runObj = RUN) => { const w = world(o); let r = null, err = null; try { r = await w.rec(runObj, expected, w.tok); } catch (e) { err = String(e.message); } return { w, r, err }; };
// what the controller's gate reads of a reconciliation
const gate = (r, sole = W) => r !== null && r.exactUnion === true && r.unionSource === 'winner' && r.freshReplayFull === true && r.readerRank === 7 && r.readerServes === false && r.readerSameRegion === true && r.readerFullMesh === true && Number.isFinite(r.replayMs) && r.replayMs <= 30_000 && r.winnerAtJoin === sole && r.winnerAtExit === sole && r.fullIds === true && r.roleEvidence === true && r.readerHeldRoot === false && r.rootsDuringReplay === 1 && r.rootsAfterReader === 1;
console.log('test-reader-driver: the reader\'s reconciliation, on fakes');

{ // 1 the clean reconciliation
  const { w, r } = await run({});
  check('1 A CLEAN RECONCILIATION OPENS EVERY ITEM THE GATE READS OF IT: thirty full ids replayed once each 1.2 s after the subscribe, the winner holds exactly those thirty, one root from the join to after the reader left, the reader as stated. The reader joined, was asked for its first link, subscribed, was watched for 2.5 s at least, LEFT, and the roots were read again half a second later',
    gate(r) && r.replayMs >= 1200 && r.replayMs <= 1300 && r.left === true && r.joined === true && J(w.calls.filter((c) => c !== 'winnerIds')) === J(['describe', 'join', 'firstLink', 'subscribe', 'leave']) && w.askedWinner === W && w.t >= 3000 && r.received === 30 && r.missing.length === 0, J([r && { replayMs: r.replayMs, left: r.left, roots: r.rootsDuringReplay, after: r.rootsAfterReader }, w.calls, w.t]));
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
  check('3 EVERY ID ONCE, INSIDE THE BUDGET: one id that arrives after the 30 s budget leaves the replay unfinished (no replay time, one missing) and the watch ends at the budget; an id delivered twice and an id nobody expected each make the replay not full; a replay that completes at 29 s is full and reports its time',
    late.r.replayMs === null && late.r.missing.length === 1 && late.r.freshReplayFull === false && late.w.t >= 30_000 && late.w.t < 31_000 + 600 && !gate(late.r) && dup.r.freshReplayFull === false && J(dup.r.duplicated) === J([mid(3)]) && extra.r.freshReplayFull === false && J(extra.r.unexpected) === J([mid(99)]) && gate(slow.r) && slow.r.replayMs >= 29_000, J([late.r.replayMs, late.r.missing.length, late.w.t, dup.r.duplicated, extra.r.unexpected, slow.r.replayMs]));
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
console.log(`\ntest-reader-driver: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
