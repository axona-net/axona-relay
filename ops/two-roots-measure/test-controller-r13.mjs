// two-roots-measure / test-controller-r13.mjs
// R30: the controller computes the reader's rank itself, from seven distinct full ids against the frozen topic
// (Orion 7746a08b, Aster f2f17427). RED against f03e3af.
import { world, PRE, ROSTER, GOOD_READER, READER_ID } from './test-world.mjs';
import { runSheet, RUN0, SHEET0, baselineDigest } from './controller.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); if (ok) passed++; else failed++; };
const J = JSON.stringify, APPROVAL = { run: '0', runId: PRE.runId, by: 'David', baseline: baselineDigest(PRE) };
const base = { exactUnion: true, unionSource: 'winner', freshReplayFull: true, readerHeldRoot: false, rootsDuringReplay: 1, rootsAfterReader: 1, joined: true, left: true };
const real = async (reader) => { const x = world({}); x.w.reconcile = { ...base, ...GOOD_READER, ...reader };
  const out = await runSheet({ runs: [{ ...RUN0 }], ...SHEET0, approval: APPROVAL }, x.d, { now: x.now, mono: x.now, sleep: x.sleep, pre: PRE }); return { out, r: out.runs[0], x }; };
const ITEM = 'the reader was the one the run states: its rank, not serving, its region, its mesh';
const shut = (t) => t.out.clearance.ok === false && t.r.gate.ok === false && t.r.gate.missing.includes(ITEM);
// the world's topic is its prefix and 54 zeros; an id one bit from it is the NEAREST of any seven
const topicOf = async () => { const x = world({}); return (await x.d.topic()).full; };
console.log('test-controller-r13: the reader\'s rank, computed');

{
  const full = await topicOf(), nearest = full.slice(0, 65) + (full[65] === '0' ? '1' : '0');
  const good = await real({}), liar = await real({ readerId: nearest });
  check('A [A] A READER THAT SAYS RANK 7 AND SITS NEAREST THE TOPIC IS RANK 1: with the reader\'s full id the farthest of the seven from the topic, the controller computes 7 and the run clears. With a reader that reports rank 7 and whose full id is one bit from the topic, the controller computes 1, says so, and the reader item is shut',
    good.out.clearance.ok === true && good.r.readerRankComputed === 7 && shut(liar) && liar.r.readerRankComputed === 1 && /computed 1/.test(String(liar.r.readerRankProblem)),
    J([good.out.clearance.ok, good.r.readerRankComputed ?? null, liar.out.clearance.ok, liar.r.readerRankComputed ?? null, liar.r.readerRankProblem ?? null]));
}
{
  const none = await real({ readerId: undefined }), short = await real({ readerId: READER_ID.slice(0, 64) }), notHex = await real({ readerId: 'z' + READER_ID.slice(1) }), relay = await real({ readerId: ROSTER[4].id });
  const all = [none, short, notHex, relay];
  check('B [A] SEVEN DISTINCT FULL IDS OR NO RANK: a reader that reports no id, a 64-hex id, an id that is not hex, or the id of one of the six relays has no computed rank, the reason is said without printing an id, and the reader item is shut',
    all.every((t) => shut(t) && t.r.readerRankComputed === null && typeof t.r.readerRankProblem === 'string' && !/[0-9a-f]{20}/.test(t.r.readerRankProblem)) && /one of the six/.test(relay.r.readerRankProblem),
    J(all.map((t) => [t.out.clearance.ok, t.r.readerRankComputed ?? 'unset', t.r.readerRankProblem ?? null])));
}
{
  const says6 = await real({ readerRank: 6 });
  const full = await topicOf(), agrees1 = await real({ readerRank: 1, readerId: full.slice(0, 65) + (full[65] === '0' ? '1' : '0') });
  check('C [A] WHAT THE READER SAYS OF ITS RANK MUST BE WHAT WAS COMPUTED: a reader whose id computes to 7 and which reports 6 is shut, with both numbers kept. A reader nearest the topic that reports rank 1, as computed, is shut because the run states 7, and that is the reason given',
    shut(says6) && says6.r.readerRankComputed === 7 && /reports 6/.test(String(says6.r.readerRankProblem)) && shut(agrees1) && agrees1.r.readerRankComputed === 1 && /run states 7/.test(String(agrees1.r.readerRankProblem)), J([says6.out.clearance.ok, says6.r.readerRankComputed ?? null, says6.r.readerRankProblem ?? null]));
}
console.log(`\ntest-controller-r13: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
