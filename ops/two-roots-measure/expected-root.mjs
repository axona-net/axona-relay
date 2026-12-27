// two-roots-measure / expected-root.mjs
// =====================================================================
// THE EXPECTED ROOT of a run: which of the two roots that stood under the
// cut the kernel's own rule says must remain (run sheet item 13).
//
// The rule is the kernel's pairwise claim order, RootClaim.claimWins
// (axona-protocol src/pubsub/rootClaim.js), restated here with no kernel
// import so that the controller computes it INDEPENDENTLY. test-expected-root.mjs
// runs this beside the kernel's own function on thousands of pairs.
//   1. With region roles ON, a claim from a node in the topic's region wins
//      over one from outside it. Only when the two DIFFER on that test.
//   2. Both epochs positive and unequal: the higher wins.
//   3. Otherwise the lesser unsigned XOR distance to the FULL topic id wins.
//
// WHAT IS REFUSED. The kernel reads a missing epoch as 0. This module does
// not: a claim with no epoch stated is UNPROVEN, because nobody read it. An
// explicit 0 is an unversioned claim: the kernel's distance fallback applies
// and the answer is given, marked `versioned: false`, since it does not show
// the versioned merge a trial needs. Ids that are not full, a region-roles
// setting that is not stated, and two claims of one id are UNPROVEN too.
//
// predictRoot({ topicId, claims: [{ id, epoch }, { id, epoch }], regionRoles })
//   -> { proven, winner, rule, versioned, why }
// =====================================================================
const ID = /^[0-9a-f]{66}$/;
const REGION_SHIFT = 256n;                      // an id is 264 bits: the region code is its first byte (hexid.js S2_SHIFT)
const big = (hex) => BigInt('0x' + hex);
const regionOf = (hex) => Number(big(hex) >> REGION_SHIFT);

export function predictRoot({ topicId, claims, regionRoles } = {}) {
  const no = (why) => ({ proven: false, winner: null, rule: null, versioned: null, why });
  if (typeof topicId !== 'string' || !ID.test(topicId)) return no('the full topic id is not stated');
  if (regionRoles !== true && regionRoles !== false) return no('the region-roles setting is not stated');
  if (!Array.isArray(claims) || claims.length !== 2) return no('there are not exactly two claims');
  const [a, b] = claims;
  for (const c of claims) { if (typeof c?.id !== 'string' || !ID.test(c.id)) return no('a claim has no full node id'); if (!Number.isInteger(c.epoch) || c.epoch < 0) return no('a claim states no epoch'); }
  if (a.id === b.id) return no('the two claims are one node');
  const versioned = a.epoch > 0 && b.epoch > 0, done = (winner, rule) => ({ proven: true, winner: winner.id, rule, versioned, why: null });
  if (regionRoles) { const t = regionOf(topicId), ra = regionOf(a.id) === t, rb = regionOf(b.id) === t; if (ra !== rb) return done(ra ? a : b, 'region'); }
  if (versioned && a.epoch !== b.epoch) return done(a.epoch > b.epoch ? a : b, 'epoch');
  const t = big(topicId), da = big(a.id) ^ t, db = big(b.id) ^ t;
  return done(da < db ? a : b, 'distance');
}
