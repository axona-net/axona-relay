// two-roots-measure / test-census.mjs
// testnet-drivers.mjs makeCensus on fakes: six dumps handed in, no relay, no network.
import { makeCensus } from './testnet-drivers.mjs';

let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify, TOPIC = 'aaaaaaaaaaaa', OTHER = 'ffffffffffff';
const SLOTS = ['b1-1', 'b1-2', 'b1-3', 'b2-1', 'b2-2', 'b2-3'];
const roster = SLOTS.map((name, i) => ({ name, id: (name.startsWith('b1') ? 'a' : 'b') + String(i + 1) + 'c'.repeat(64), side: name.startsWith('b1') ? 'A' : 'B' }));
const id = (n) => roster.find((r) => r.name === n).id, OUTSIDER = 'e9' + 'd'.repeat(64);
// a world: who lists whom, and who holds which role
const world = ({ edges = [], roots = [], roles = {}, mut = {}, epochs = {} } = {}) => {
  const w = { calls: [] };
  w.dump = async (name) => { w.calls.push(name); if (mut[name] === 'throw') throw Object.assign(new Error('refused'), { code: 'ECONNREFUSED' }); if (mut[name] === 'null') return null;
    const sameSide = roster.filter((r) => r.name !== name && r.side === roster.find((x) => x.name === name).side).map((r) => ({ nodeId: r.id }));
    const d = { nodeId: id(name), peers: [...sameSide, { nodeId: OUTSIDER }, ...edges.filter(([a]) => a === name).map(([, b]) => ({ nodeId: id(b) }))], roles: [...(roots.includes(name) ? [{ topic: TOPIC + '0'.repeat(52), isRoot: true, ...(epochs[name] !== undefined ? { epoch: epochs[name] } : {}) }] : []), ...(roles[name] ?? [])] };
    if (mut[name] === 'restarted') d.nodeId = 'a9' + 'e'.repeat(64); if (mut[name] === 'no-peers') delete d.peers; if (mut[name] === 'no-roles') delete d.roles; return d; };
  w.c = makeCensus({ roster, topic: { prefix: TOPIC, full: TOPIC + '0'.repeat(54) }, dump: w.dump });
  return w;
};
const throws = async (f, ...words) => { try { await f(); return false; } catch (e) { return words.every((x) => String(e.message).includes(x)); } };
console.log('test-census: the root census and the separation read, from six dumps (fakes)');

{ // 1 two roots, one per side
  const w = world({ roots: ['b1-2', 'b2-1'], roles: { 'b1-1': [{ topic: OTHER + '0'.repeat(52), isRoot: true }, { topic: TOPIC + '0'.repeat(52), nature: 'standby' }], 'b2-3': [{ topic: TOPIC + '0'.repeat(52), nature: 'Root (empty)' }] } });
  const r = await w.c.roots();
  check('1 THE ROOTS OF THIS TOPIC, EACH WITH THE ROSTER\'S SIDE: a root by flag and a root by its nature word are both named with slot, id and side; a root of another topic and a standby of this one are not; all six were read',
    J(r.map((x) => [x.name, x.side, x.id === id(x.name)])) === J([['b1-2', 'A', true], ['b2-1', 'B', true], ['b2-3', 'B', true]]) && w.calls.length === 6 && w.c.counts().read === 6 && w.c.counts().roots === 3, J(r.map((x) => x.name)));
}
{ // 2 separation
  const cut = world(), oneSided = world({ edges: [['b2-2', 'b1-1']] });
  check('2 SEPARATED MEANS NO LISTING ACROSS: with each group listing only its own members and an outsider, the groups read separated and no edge restored; ONE relay listing one member of the other side, unreturned, is NOT separated and is not yet a restored edge',
    (await cut.c.separated()) === true && (await cut.c.edgeRestored()) === false && cut.c.counts().crossListings === 0 && (await oneSided.c.separated()) === false && (await oneSided.c.edgeRestored()) === false && oneSided.c.counts().crossListings === 1 && oneSided.c.counts().mutualCrossEdges === 0, J([cut.c.counts(), oneSided.c.counts()]));
}
{ // 3 a restored edge is listed by both ends
  const w = world({ edges: [['b1-3', 'b2-2'], ['b2-2', 'b1-3'], ['b2-1', 'b1-1'], ['b1-2', 'b2-3']] });
  check('3 AN EDGE IS RESTORED WHEN BOTH ENDS LIST IT: one pair listed from both sides and two listings unreturned (one from each side) count as four listings and ONE edge',
    (await w.c.edgeRestored()) === true && w.c.counts().crossListings === 4 && w.c.counts().mutualCrossEdges === 1 && (await w.c.separated()) === false, J(w.c.counts()));
}
{ // 4 unknown is thrown
  const ok = [];
  for (const [how, word] of [['throw', 'could not be read'], ['null', 'gave no dump'], ['no-peers', 'no peer list'], ['no-roles', 'no role list']]) {
    const w = world({ roots: ['b1-1'], mut: { 'b2-3': how } });
    ok.push(await throws(() => w.c.roots(), 'b2-3', word), await throws(() => w.c.separated(), 'b2-3', word), await throws(() => w.c.edgeRestored(), 'b2-3', word));
  }
  check('4 FIVE DUMPS OF SIX IS UNKNOWN, AND UNKNOWN IS THROWN: a relay that refuses, answers nothing, or answers without its peer list or its role list makes all three reads throw, naming the slot and the reason. None returns "no root", "separated" or "no edge"',
    ok.length === 12 && ok.every((x) => x === true), J(ok));
}
{ // 5 a restarted relay
  const w = world({ roots: ['b1-1', 'b2-1'], mut: { 'b2-1': 'restarted' } });
  let msg = ''; try { await w.c.roots(); } catch (e) { msg = String(e.message); }
  check('5 A RELAY THAT ANSWERS WITH ANOTHER NODE ID THAN THE ROSTER\'S IS UNKNOWN: the read throws, names the slot, and prints no id',
    msg.includes('b2-1') && msg.includes('not the roster') && !/[0-9a-f]{10}/.test(msg), msg);
}
{ // 6 construction
  const bad = (o) => { try { makeCensus({ roster, topic: { prefix: TOPIC, full: TOPIC + '0'.repeat(54) }, dump: async () => ({}), ...o }); return false; } catch { return true; } };
  check('6 THE DRIVER REFUSES TO BE BUILT WRONG: a roster member with no side, two members with one id, an empty roster, and a topic prefix that is not 12 hex',
    bad({ roster: roster.map((r, i) => (i ? r : { ...r, side: 'C' })) }) && bad({ roster: roster.map((r, i) => (i === 1 ? { ...r, id: roster[0].id } : r)) }) && bad({ roster: [] }) && bad({ topic: { prefix: 'aaaa', full: 'aaaa' + '0'.repeat(62) } }) && !bad({}));
}
{ // 7 the epoch of each root's claim
  const w = world({ roots: ['b1-1', 'b2-1', 'b2-2', 'b1-3'], epochs: { 'b1-1': 4, 'b2-1': 0, 'b2-2': 2.5 } });
  const r = await w.c.roots(), by = Object.fromEntries(r.map((x) => [x.name, x]));
  check('7 EACH ROOT CARRIES THE EPOCH ITS OWN ROLE ROW STATES, AND AN EPOCH NOBODY STATED IS ABSENT, NOT ZERO: epoch 4 is carried; an explicit 0 is carried as 0; a root whose row states no epoch, and one whose row states a fraction, have no epoch field at all',
    by['b1-1'].epoch === 4 && by['b2-1'].epoch === 0 && 'epoch' in by['b2-1'] && !('epoch' in by['b1-3']) && !('epoch' in by['b2-2']), J(r.map((x) => [x.name, x.epoch])));
}
const FULL = TOPIC + '0'.repeat(54), SAME_PREFIX = TOPIC + '0'.repeat(10) + '7'.repeat(44);
{ // 8 the census reads the controller's ONE frozen topic, by its full id
  const rolesOf = { 'b1-1': [{ topic: SAME_PREFIX, isRoot: true, epoch: 9 }], 'b1-3': [{ topic: 'aaaa', isRoot: true }, { topic: '', isRoot: true }, { isRoot: true }], 'b2-2': [{ topic: TOPIC, isRoot: true, epoch: 2 }], 'b2-3': [{ topic: FULL, isRoot: true, epoch: 3 }] };
  const w = world({ roots: ['b1-2'], roles: rolesOf });
  const c = makeCensus({ roster, topicPrefix: TOPIC, topic: { prefix: TOPIC, full: FULL }, dump: w.dump });
  const r = await c.roots();
  const refusals = [];
  for (const bad of [{ prefix: TOPIC }, { prefix: TOPIC, full: FULL.slice(0, 64) }, { prefix: OTHER, full: FULL }, { prefix: TOPIC, full: FULL.replace(/0$/, 'g') }, null]) { try { makeCensus({ roster, topic: bad, dump: w.dump }); refusals.push('made'); } catch (e) { refusals.push(/topic/.test(e.message) ? 'refused' : 'other'); } }
  let disagree = 'made'; try { makeCensus({ roster, topicPrefix: OTHER, topic: { prefix: TOPIC, full: FULL }, dump: w.dump }); } catch (e) { disagree = /topic/.test(e.message) ? 'refused' : 'other'; }
  check('8 ONE FROZEN TOPIC, BY ITS FULL ID: handed the 12-hex prefix and the 66-hex full id, a root row counts when its topic is the full id, a 64-hex cut of it, or the bare 12-hex prefix; a root row of ANOTHER topic that shares the 12 hex is not this topic\'s root, and neither is a row that writes 4 hex of the topic, an empty topic or none. A census with no full id, a 64-hex one, a non-hex one, one that does not begin with its prefix, or a second prefix that disagrees, is not made',
    J(r.map((x) => x.name)) === J(['b1-2', 'b2-2', 'b2-3']) && J(refusals) === J(['refused', 'refused', 'refused', 'refused', 'refused']) && disagree === 'refused', J([r.map((x) => x.name), refusals, disagree]));
}
{ // 9 the mesh before the cut: every cross-group pair, from both ends
  const all = []; for (const a of SLOTS.slice(0, 3)) for (const b of SLOTS.slice(3)) all.push([a, b], [b, a]);
  const mk = (edges, mut = {}) => { const w = world({ edges, mut }); return makeCensus({ roster, topic: { prefix: TOPIC, full: FULL }, dump: w.dump }); };
  const full = await mk(all).baselineMesh();
  const holed = await mk(all.filter(([a, b]) => !(a === 'b1-2' && b === 'b2-3') && !(a === 'b2-3' && b === 'b1-2') && !(a === 'b2-1' && b === 'b1-1'))).baselineMesh();
  const none = await mk([]).baselineMesh();
  const unknown = await throws(() => mk(all, { 'b2-2': 'throw' }).baselineMesh(), 'census unknown', 'b2-2');
  const oneGroup = await makeCensus({ roster: roster.filter((r) => r.side === 'A'), topic: { prefix: TOPIC, full: FULL }, dump: world().dump }).baselineMesh();
  check('9 THE MESH BEFORE THE CUT IS NINE PAIRS LISTED FROM BOTH ENDS: with every cross-group pair listed by both ends it is complete, 9 of 9. With one pair listed by neither end and one listed by one end only it is NOT complete, 7 of 9, and both are named by slot, the one-sided pair with the end that does not list. With no cross listing at all nine are missing. A roster of one group has no pair and is NOT complete. Five dumps of six is unknown and is thrown. No id appears in the answer',
    full.complete === true && full.crossPairs === 9 && full.mutual === 9 && full.missing.length === 0 && full.oneSided.length === 0
    && holed.complete === false && holed.mutual === 7 && J(holed.missing) === J([['b1-2', 'b2-3']]) && J(holed.oneSided) === J([{ pair: ['b1-1', 'b2-1'], notListedBy: 'b2-1' }])
    && none.complete === false && none.mutual === 0 && none.missing.length === 9 && oneGroup.complete === false && oneGroup.crossPairs === 0 && unknown && !/[0-9a-f]{40}/.test(J([full, holed, none])), J([full, holed, none.mutual, unknown]));
}
{ // 10 the pair observations (revision 22)
  const all2 = roster.filter((r) => r.side === 'A').flatMap((a) => roster.filter((r) => r.side === 'B').flatMap((b) => [[a.name, b.name], [b.name, a.name]]));
  const mk2 = (edges) => world({ edges }).c;
  const full = await mk2(all2).baselineMesh(), holed = await mk2(all2.filter(([a, b]) => !(a === 'b1-2' && b === 'b2-3') && !(a === 'b2-3' && b === 'b1-2') && !(a === 'b2-1' && b === 'b1-1'))).baselineMesh();
  const of = (m, a, b) => m.pairs.find((p) => p.a === a && p.b === b);
  check('10 EVERY PAIR IS REPORTED AS IT WAS SEEN: the mesh answer carries one observation per cross-group pair, by slot, saying whether each end lists the other. Fully meshed: nine, all true both ways. With one pair listed by neither end and one by one end only, those two observations say so and the other seven are true both ways',
    full.pairs.length === 9 && new Set(full.pairs.map((p) => p.a + '|' + p.b)).size === 9 && full.pairs.every((p) => p.aListsB === true && p.bListsA === true)
      && holed.pairs.length === 9 && of(holed, 'b1-2', 'b2-3').aListsB === false && of(holed, 'b1-2', 'b2-3').bListsA === false && of(holed, 'b1-1', 'b2-1').aListsB === true && of(holed, 'b1-1', 'b2-1').bListsA === false && holed.pairs.filter((p) => p.aListsB && p.bListsA).length === 7,
    JSON.stringify([full.pairs.length, holed.pairs.filter((p) => !(p.aListsB && p.bListsA))]));
}
console.log(`\ntest-census: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
