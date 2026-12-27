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
  w.c = makeCensus({ roster, topicPrefix: TOPIC, dump: w.dump });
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
  const bad = (o) => { try { makeCensus({ roster, topicPrefix: TOPIC, dump: async () => ({}), ...o }); return false; } catch { return true; } };
  check('6 THE DRIVER REFUSES TO BE BUILT WRONG: a roster member with no side, two members with one id, an empty roster, and a topic prefix that is not 12 hex',
    bad({ roster: roster.map((r, i) => (i ? r : { ...r, side: 'C' })) }) && bad({ roster: roster.map((r, i) => (i === 1 ? { ...r, id: roster[0].id } : r)) }) && bad({ roster: [] }) && bad({ topicPrefix: 'aaaa' }) && !bad({}));
}
{ // 7 the epoch of each root's claim
  const w = world({ roots: ['b1-1', 'b2-1', 'b2-2', 'b1-3'], epochs: { 'b1-1': 4, 'b2-1': 0, 'b2-2': 2.5 } });
  const r = await w.c.roots(), by = Object.fromEntries(r.map((x) => [x.name, x]));
  check('7 EACH ROOT CARRIES THE EPOCH ITS OWN ROLE ROW STATES, AND AN EPOCH NOBODY STATED IS ABSENT, NOT ZERO: epoch 4 is carried; an explicit 0 is carried as 0; a root whose row states no epoch, and one whose row states a fraction, have no epoch field at all',
    by['b1-1'].epoch === 4 && by['b2-1'].epoch === 0 && 'epoch' in by['b2-1'] && !('epoch' in by['b1-3']) && !('epoch' in by['b2-2']), J(r.map((x) => [x.name, x.epoch])));
}
console.log(`\ntest-census: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
