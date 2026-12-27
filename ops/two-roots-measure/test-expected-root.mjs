// two-roots-measure / test-expected-root.mjs
// expected-root.mjs beside the KERNEL'S OWN RootClaim.claimWins, and its refusals.
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { predictRoot } from './expected-root.mjs';

const K = process.argv[2];
if (!K) { console.error('usage: test-expected-root.mjs <kernel worktree>'); process.exit(2); }
const { RootClaim } = await import(pathToFileURL(join(K, 'src/pubsub/rootClaim.js')).href);
let passed = 0, failed = 0;
const check = (label, ok, extra = '') => { console.log(`  ${ok ? '✓' : '✗'} ${label}${ok ? '' : ' ' + extra}`); ok ? passed++ : failed++; };
const J = JSON.stringify;
let s = 12345; const rnd = () => { s ^= s << 13; s >>>= 0; s ^= s >>> 17; s ^= s << 5; s >>>= 0; return s / 4294967296; };
const hex = (n) => Array.from({ length: n }, () => Math.floor(rnd() * 16).toString(16)).join('');
const id = (region) => region + hex(64), TOPIC = '89' + hex(64);
const kernel = (a, b, regionRoles) => (RootClaim.claimWins(BigInt('0x' + TOPIC), a, b, regionRoles) ? a.id : b.id);
console.log('test-expected-root: the expected root, beside the kernel\'s own claim order');

{ // 1 the same answer as the kernel, on random pairs
  let n = 0, differ = 0; const rules = { region: 0, epoch: 0, distance: 0 };
  for (let i = 0; i < 6000; i++) {
    const a = { id: id(rnd() < 0.6 ? '89' : '80'), epoch: Math.floor(rnd() * 4) }, b = { id: id(rnd() < 0.6 ? '89' : '80'), epoch: Math.floor(rnd() * 4) }, rr = rnd() < 0.5;
    const p = predictRoot({ topicId: TOPIC, claims: [a, b], regionRoles: rr }); n++;
    if (!p.proven || p.winner !== kernel(a, b, rr) || p.winner !== predictRoot({ topicId: TOPIC, claims: [b, a], regionRoles: rr }).winner) differ++; else rules[p.rule]++;
  }
  check('1 THE KERNEL\'S ANSWER, 6,000 TIMES: on random pairs (in and out of the topic\'s region, epochs 0 to 3, region roles on and off) this module names the node the kernel\'s own RootClaim.claimWins names, whichever claim is given first; and each of the three rules decided some of them',
    n === 6000 && differ === 0 && rules.region > 100 && rules.epoch > 100 && rules.distance > 100, J({ n, differ, rules }));
}
{ // 2 the named cases (Aster 1f121db7)
  const near = { id: '89' + '00'.repeat(32), epoch: 2 }, far = { id: '89' + 'ff'.repeat(32), epoch: 5 }, T = '89' + '00'.repeat(31) + '01';
  const p = (a, b, rr = false) => predictRoot({ topicId: T, claims: [a, b], regionRoles: rr });
  const fartherHigher = p(near, far), equal = p({ ...near, epoch: 4 }, { ...far, epoch: 4 });
  const out = { id: '80' + '00'.repeat(31) + '01', epoch: 9 }, inn = { id: '89' + 'ff'.repeat(32), epoch: 1 };
  const flagOff = p(out, inn, false), flagOn = p(out, inn, true), bothIn = p(near, far, true);
  const zero = p({ ...near, epoch: 0 }, far), zeroFar = p(near, { ...far, epoch: 0 });
  check('2 THE NAMED CASES: the FARTHER claim with the HIGHER epoch wins, by epoch; equal epochs fall to distance and the nearer wins; with region roles OFF an out-of-region claim at epoch 9 beats an in-region one at epoch 1, with them ON the in-region one wins by region; two in-region claims are untouched by the flag; an explicit epoch 0 on either side falls to distance and is marked not versioned',
    fartherHigher.winner === far.id && fartherHigher.rule === 'epoch' && fartherHigher.versioned === true && equal.winner === near.id && equal.rule === 'distance' && flagOff.winner === out.id && flagOff.rule === 'epoch' && flagOn.winner === inn.id && flagOn.rule === 'region' && bothIn.winner === far.id && bothIn.rule === 'epoch'
    && zero.proven === true && zero.winner === near.id && zero.rule === 'distance' && zero.versioned === false && zeroFar.winner === near.id && zeroFar.versioned === false, J([fartherHigher, equal, flagOff, flagOn, bothIn, zero, zeroFar].map((x) => [x.rule, x.versioned, x.winner?.slice(0, 4)])));
}
{ // 3 unproven
  const a = { id: id('89'), epoch: 2 }, b = { id: id('89'), epoch: 3 };
  const cases = [[{ topicId: TOPIC, claims: [{ id: a.id }, b], regionRoles: false }, 'no epoch'], [{ topicId: TOPIC, claims: [{ ...a, epoch: null }, b], regionRoles: false }, 'no epoch'], [{ topicId: TOPIC, claims: [{ ...a, epoch: -1 }, b], regionRoles: false }, 'no epoch'], [{ topicId: TOPIC, claims: [{ ...a, epoch: 1.5 }, b], regionRoles: false }, 'no epoch'],
    [{ topicId: TOPIC.slice(0, 12), claims: [a, b], regionRoles: false }, 'topic id'], [{ topicId: TOPIC, claims: [a, b] }, 'region-roles'], [{ topicId: TOPIC, claims: [a, b], regionRoles: 'yes' }, 'region-roles'], [{ topicId: TOPIC, claims: [a], regionRoles: false }, 'two claims'], [{ topicId: TOPIC, claims: [a, b, b], regionRoles: false }, 'two claims'],
    [{ topicId: TOPIC, claims: [{ ...a, id: a.id.slice(0, 10) }, b], regionRoles: false }, 'full node id'], [{ topicId: TOPIC, claims: [a, { ...a, epoch: 9 }], regionRoles: false }, 'one node'], [undefined, 'topic id']];
  const got = cases.map(([arg, word]) => { const p = predictRoot(arg); return p.proven === false && p.winner === null && String(p.why).includes(word); });
  check('3 WHAT NOBODY READ IS UNPROVEN, NOT ZERO: a claim with no epoch, a null, a negative or a fractional one; a topic id of 12 hex; no region-roles setting, or one that is not a boolean; one claim or three; a node id of 10 hex; two claims of one node; no argument at all. Each returns no winner and says why',
    got.every((x) => x === true), J(got));
}
console.log(`\ntest-expected-root: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
