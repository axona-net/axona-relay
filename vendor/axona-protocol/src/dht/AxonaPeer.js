// =====================================================================
// AxonaPeer — per-node DHT contract implementation for NH-1.
//
// ── Migration status (Phase 1 of NH1-PerNode-Refactor-Plan-v0.71.md) ──
//
// Phase 1 — Skeleton + co-existence.
//
// This class exists to implement the per-node DHT contract at
// `src/contracts/DHT.js` against the existing multi-node
// `AxonaEngine` (the simulator's NH-1 engine).  In Phase 1 every
// method is a thin delegation to the engine, with the per-node
// `NeuronNode` reference passed through where the engine expects it.
//
// The intent is to validate the per-node API shape (matches the
// contract, can be constructed cleanly, can be observed via getMetrics
// and onEvent) before moving any actual protocol logic out of the
// engine.  Subsequent phases (2 → 3) progressively move read-only and
// then write operations into this class; Phase 4 then renames today's
// engine to `NHOneEngine` and finalises the split.
//
// During Phase 1 the simulator's behaviour is unchanged: the engine
// still owns all the routing logic; AxonaPeer is just an alternative
// API surface that production peers can use to exercise NH-1 through
// the contract.
//
// ── What this class IS ───────────────────────────────────────────────
//   - The DHT contract (src/contracts/DHT.js) implementation for one peer
//   - One instance per running node (in both sim and production)
//   - Owns: a reference to its NeuronNode (per-node state), a reference
//     to the engine (during Phase 1; later phases move logic here), a
//     reference to its transport, and a set of per-peer event listeners.
//
// ── What this class IS NOT ───────────────────────────────────────────
//   - A multi-node manager (that's the engine's job)
//   - A wrapper that hides the engine's existence from the simulator
//     (Phase 1 keeps the engine reachable so the simulator's tests and
//     Engine-cycle code continue to work)
// =====================================================================

import { DHT }            from '../contracts/DHT.js';
import { Synapse }        from './Synapse.js';
import { DeadPeers }      from './DeadPeers.js';
import { Subscription }   from './Subscription.js';
import { clz264, toHex, fromHex, isHexId, extractS2Prefix, asId, BAD_ID_CODE } from '../utils/hexid.js';
import { buildPresenceRecord, verifyPresenceRecord } from './presence.js';
import { AttemptGuard, DeficitBackoff, identitySuffix } from './attemptGuard.js';
import { BRIDGE_RETURN_DEFAULTS, drawPhase, nextTickAt, BridgeReturnPlan, RecentAttempts, chooseExploratory, ReturnStats, keepsBridge } from '../bridgeReturn.js';
import { resolveTopic, deriveTopicId, deriveTopicIdBig } from '../pubsub/post.js';

/**
 * Sentinel for an intentionally UNSIGNED (anonymous) publish:
 *   peer.pub(topic, msg, { signWith: ANONYMOUS })
 * Anonymity must be explicit — omitting a signer is an error, never silent
 * anonymity (design v0.3 §6). Importable from '@axona/protocol'.
 */
export const ANONYMOUS = Symbol.for('axona.publish.anonymous');
import { buildEnvelope }  from '../pubsub/envelope.js';
import { buildKill }      from '../pubsub/kill.js';
import { buildTouch }     from '../pubsub/touch.js';
import { AxonaManager, MAX_PUBLISH_BYTES } from '../pubsub/AxonaManager.js';
import { wireBodyBytes, WIRE_BODY_MAX, WIRE_FRAME_CEILING, WIRE_FRAME_RESERVE } from '../transport/wire.js';
import { metricTopic, isMetricTopicName, dataTopicIdOf } from '../pubsub/metrics.js';
import { authorClassTopic, buildAuthorClass, verifyAuthorClass } from '../pubsub/authorClass.js';
import { AxonaError, PublishError, SubscribeError, KillError, TouchError, PullError, MetricsError, ErrorCodes } from '../errors.js';
// REF-1.1 E2.3: the canonical registration DOOR + runtime shadow flag, and the
// Boundary-3 registry. The routed mesh:signal handler registers through registerFrame
// (transportKind 'routed' resolved from the B3 row) instead of the raw onRoutedMessage
// primitive; observation is default-off, so flag-off dispatch is byte-identical.
import { registerFrame, registerDirectFrame, depositDispatchCapability, readDispatchCapability, shadowEnabled } from '../registry/index.js';
import { buildBoundary3Registry } from '../transport/boundary3Registry.js';
import { buildBoundary6Registry } from './boundary6Registry.js';
import { buildBoundary5Registry } from './boundary5Registry.js';

/** The emit-side lookahead counters. One definition, used by the lazy init in
 *  _findCloserInTwoHops and by _resetLookaheadStats, so the two cannot drift. */
function newLookaheadStats() {
  return {
    since: Date.now(),
    calls: 0, bypassedAtDestination: 0, probingCalls: 0,
    probesEmitted: 0, probesFulfilled: 0, probesRejected: 0, probesTerminal: 0,
    probesCloserThanMe: 0,
    answeredByProbe: 0, answeredByIncoming: 0, answeredNull: 0,
    // Per-XOR-rank accounting. RANK_BINS-1 buckets: ranks 0-7 individually,
    // then 8-15, 16-31, 32+. The question is whether informative replies
    // CONCENTRATE in the nearest targets. If they do, top-K keeps them and the
    // 67-wide fan-out can shrink; if the rate is flat across rank, top-K cannot
    // work and the redundancy needs a different mechanism.
    rankSent:      new Array(RANK_BINS).fill(0),
    rankCloser:    new Array(RANK_BINS).fill(0),
    // OUTCOME PARTITION PER RANK (Aster, council 938e4162). closer/sent alone
    // cannot tell "every probe was REJECTED" from "every reply was non-closer",
    // and those have opposite meanings: the first says the target was dead, the
    // second says it was alive and unhelpful. Rank 0 read as a structural blind
    // spot on the unpartitioned data; it may simply be an unreachable entry.
    rankRejected:  new Array(RANK_BINS).fill(0),
    rankTerminal:  new Array(RANK_BINS).fill(0),
    rankNonCloser: new Array(RANK_BINS).fill(0),
    // PER-CALL top-K viability. Counting closer REPLIES lost to a cut-off
    // overstates the damage, because a call needs only ONE closer reply and may
    // receive several — discarding surplus costs nothing. What decides top-K is
    // whether the NEAREST closer reply of each call falls inside K.
    callsWithAnyCloser: 0,
    answeredWithinK: Object.fromEntries(K_PROBES.map(k => [k, 0])),
    // Does the raw synaptome contain peers GREEDY would have taken? Greedy
    // filters CONNECTED/dead/bridge; probeTargets does not. If this is ever
    // non-zero, "greedy failed, so every probe target is farther than self" is
    // false, and rank 0 is not what I claimed it was.
    targetsNearerThanSelf: 0,
    // Could the free incoming pass have answered ON ITS OWN? The old
    // answeredByIncoming only fired when probes returned NOTHING, so its zero
    // proved only that probes always found something.
    // UNITS ARE IN THE NAMES (Aster fc8146ed, ratified Orion 3d723228). The
    // previous `incomingCouldAnswer` incremented once PER QUALIFYING SYNAPSE,
    // so it could exceed `calls` and could not be divided by them — while
    // `incomingWonFinal` was per call. Two different units under names that
    // implied one. Anything ending in Links counts links; anything ending in
    // Calls counts calls.
    incomingCandidateLinks: 0,   // qualifying reverse links, summed over calls
    incomingCouldAnswerCalls: 0, // calls where >=1 incoming link beat MY distance
    incomingWonFinalCalls: 0,    // calls where incoming beat the probes' best
    // R2 (Routed-Walk-Terminals v0.5). probeTargets now passes the SAME filter
    // greedy applies, so `probesEmitted` is not comparable with the unfiltered
    // census unless the skips are counted beside it. `targetsNearerThanSelf`
    // must trend to zero from here on; if it does not, the filter is wrong.
    probesSkippedUnconnected: 0,
    probesSkippedDead: 0,
    probesSkippedOnPath: 0,        // R3: synapses on the walk's path are never probed
    roundsTimedOut: 0,             // rounds that ended at LOOKAHEAD_MS with nothing
    lookaheadRoundMs: new Array(ROUND_BINS).fill(0),   // wall-clock per round, bucketed
    // The two-hop forwarding commitment: the lookahead reply names the two-hop
    // node; the forward carries it as `via`; the receiving hop forwards there
    // when it is connected and not on the path, before its own selection.
    viaHonoured: 0,
    viaUnavailable: 0,
  };
}

/** R2 round-time buckets (ms): <50, <100, <250, <500, <1000, <1500, 1500+. */
const ROUND_EDGES  = [50, 100, 250, 500, 1000, 1500];
const ROUND_LABELS = ['<50', '<100', '<250', '<500', '<1000', '<1500', '1500+'];
const ROUND_BINS   = ROUND_LABELS.length;
function roundBin(ms) { for (let i = 0; i < ROUND_EDGES.length; i++) if (ms < ROUND_EDGES[i]) return i; return ROUND_BINS - 1; }

/** Cut-offs evaluated for top-K viability. */
const K_PROBES = [1, 2, 4, 8, 16, 32];

/** ranks 0..7 map to bins 0..7; then 8-15 -> 8, 16-31 -> 9, 32+ -> 10. */
const RANK_BINS = 11;
const RANK_LABELS = ['0', '1', '2', '3', '4', '5', '6', '7', '8-15', '16-31', '32+'];
function rankBin(r) {
  if (r < 8) return r;
  if (r < 16) return 8;
  if (r < 32) return 9;
  return 10;
}

// REF-1.1 E3: a transport can receive dispatch either through the legacy
// public primitive (unsealed transport) OR through a deposited capability
// (sealed transport, read via the module-private channel). The old install
// guards keyed on `typeof transport.onRequest === 'function'`; after E3 seals
// a transport that predicate is false even though registerFrame binds the
// handler fine via the capability channel — so the guard must accept both.
function _canReceiveDispatch(recv) {
  if (!recv) return false;
  return typeof recv.onRequest === 'function' || readDispatchCapability(recv) !== undefined;
}

// ── B-3 (eclipse prevention) tunables ───────────────────────────────
// Max concurrent verification probes triggered by gossip introductions —
// bounds the connection load a flood of triadic/hop_cache/lateral_spread
// notifications can induce.
const MAX_VERIFY_PROBES = 8;
// Bootstrap Sample Dial (4.135.0): bounds. A bridge's sample is 16 by default.
// Region check (regionRoles): how long a walk's verdict on a region is reused.
// One value for both answers since 4.143.0: a "populated" kept for 30 s hid a
// region's death from the app for that long.
const REGION_SEEN_TTL_MS      = 5_000;
const BOOTSTRAP_SAMPLE_MAX    = 16;      // ids kept from one offered list
const BOOTSTRAP_SAMPLE_TRIES  = 2;       // dials per id, per offer
const BOOTSTRAP_SAMPLE_TTL_MS = 60_000;  // an offer older than this is dropped undialed
const BOOTSTRAP_HEX66 = /^[0-9a-f]{66}$/;
// Max peers disclosed by a single local_probe reply (D-4): enough for an
// honest annealing/dead-replace pick, too few to cheaply map the mesh.
const LOCAL_PROBE_MAX   = 8;
// Peer-relayed signaling: how long a "target is reachable over the mesh"
// verdict (from the iterative lookup, per Peer-Relayed-Signaling §8b
// finding 6) stays cached, so per-ICE-candidate signal frames within one
// negotiation don't each pay a full lookup.
const RELAY_REACH_TTL_MS = 5000;
// Signal return route: how long a received offer's reversed hops stay usable
// for the answer and candidates, how many breadcrumbs a node keeps, and the
// longest reverse path honoured (the R3 path memory bounds what arrives).
const SIGNAL_RETURN_TTL_MS = 60_000;
const SIGNAL_RETURN_CAP    = 256;
// Pub/sub requests whose reply returns by their route (RETURN_ROUTE).
const RETURN_ROUTE_REQUESTS = new Set(['pubsub:sub', 'pubsub:mergeoffer', 'pubsub:pullup', 'pubsub:replayup', 'pubsub:pull']);
const SIGNAL_RPATH_MAX     = 16;
// 4.123.0 acked lookup walk: _lookupStep's return when it handed the walk on.
const WALK_FORWARDED = Symbol('lookup-walk-forwarded');
// B1: a send failure that says the EDGE is gone (no route, no channel, peer
// died), as against a hop that is there and slow (a timeout) or old (no
// handler). Only the first kind earns a re-selection; the others keep today's
// outcome, so a slow mesh is never charged twice.
function isEdgeLoss(err) {
  const m = String(err?.message || err);
  if (/no handler/i.test(m)) return false;
  return /no route|not connected|no open channel|not registered|died|unreachable|channel closed/i.test(m);
}
// Node ids travel the wire as hex (the codec) or stay BigInt in-process.
function asWalkId(v) {
  if (typeof v === 'bigint') return v;
  try { return BigInt('0x' + String(v)); } catch { return null; }
}
// The node before `self` on a walk's path, or null.
function walkPrev(path, self) {
  if (!Array.isArray(path)) return null;
  for (let i = path.length - 1; i > 0; i--) {
    if (asWalkId(path[i]) === self) return asWalkId(path[i - 1]);
  }
  return null;
}
// Memory bounds for two caches that the TTL/threshold logic alone does NOT
// bound by entry COUNT: the relay-reachability verdict cache keeps one entry
// per distinct peer-id ever checked (TTL only gates freshness, never evicts),
// and the triadic transit cache keeps one entry per (origin,next) pair that
// never reaches TRIADIC_THRESHOLD. Both leak slowly on a churny/large mesh.
const RELAY_REACH_CAP   = 1024;
const TRANSIT_CACHE_CAP = 4096;

/** Evict the oldest-inserted half of a Map once it exceeds `cap` (cheap FIFO
 *  bound for caches whose entries are individually cheap to recompute). */
function capOldest(map, cap) {
  if (map.size <= cap) return;
  const drop = cap / 2;
  let i = 0;
  for (const k of map.keys()) {
    if (i++ >= drop) break;
    map.delete(k);
  }
}

export class AxonaPeer extends DHT {
  /**
   * @param {object} opts
   * @param {import('./AxonaEngine.js').AxonaEngine} opts.engine
   *        The legacy multi-node engine (Phase 1: delegate target).
   * @param {import('./NeuronNode.js').NeuronNode} opts.node
   *        The NeuronNode this peer wraps.
   * @param {object} [opts.axonaManager]
   *        Optional explicit AxonaManager instance to use for the
   *        unified pub()/sub() API.  When omitted, pub/sub fall back
   *        to the engine's per-node AxonaManager (engine.axonaManagerFor
   *        if present, else throws).
   * @param {object} [opts.identity]
   *        Identity envelope from `deriveIdentity()` — required for
   *        signed publishes (the default).  Apps that only call
   *        `peer.pub(topic, message, { sign: false })` can omit it.
   */
  constructor({ engine = null, domain = null, node, axonaManager = null, nodeIdentity = null, transport = null, persist = null, maxPublishBytes = null, synaptomeMaintain = null, admissionGate = null, presence = null, attemptGuard = null, rootReplicas = null, frameRegistry = false, mergeCapable = null, directMessageTypes = undefined, enforceDirectMessageTypes = false, bootstrapSample = true, bridgeReturn = null }) {
    super();
    if (!node) throw new Error('AxonaPeer: node is required');
    // Singleton-root replication fan-out (kernel v4.9.2). null → kernel default (2).
    // Set 0 to disable (A/B diagnostics, or deployments that don't want backup roots).
    this._rootReplicas = rootReplicas;
    // findKClosest hop/density telemetry (diagnostic, David 2026-08-30). No-op
    // unless ROUTE_TRACE=1. Emits one route-lookup summary per findKClosest:
    // seed-pool density, closer-in-seed, rounds, probes, fulfilled/rejected
    // (dead-peer waits), elapsed, terminus — to separate "sparse table → 0ms
    // self" from "slow convergence → timeout" local minima.
    this._routeTrace = (typeof process !== 'undefined' && process.env && process.env.ROUTE_TRACE === '1');
    // findKClosest dead-peer skip (routing fix, David 2026-08-30). ROLLOUT GATE,
    // default OFF. ON: findKClosest never PROBES a known-dead or unconnected peer
    // (exactly the guard _greedyNextHopToward already applies), so a round can no
    // longer stall on a dead peer's transport timeout — the 4-5s lookup that
    // blocked synchronous terminal verification. Candidates are unaffected; only
    // the outbound probe set is filtered. Remove the gate once armed + validated.
    this._findkSkipDead = (typeof process !== 'undefined' && process.env && process.env.FINDK_SKIP_DEAD === '1');
    // REF-1.1 M1: DEFAULT-OFF Boundary-1 frame-contract registry. When true, the
    // default AxonaManager arms the shadow registry over its 19 routed handlers
    // (observe-only; byte-identical flag-off; the runtime AXONA_REGISTRY_SHADOW env
    // then gates whether the wrap observes or runs the handler verbatim). The M1
    // telemetry-only canary sets this so a relay peer can report the shadow invariant.
    this._armFrameRegistry = frameRegistry === true;
    this._mergeCapable = mergeCapable;   // dual-root reconciliation (axona-docs 14a6bd8): null = the manager reads env MERGE_CAPABLE, else MERGE_CAPABLE_DEFAULT (on since 4.118.0)
    // REF-1.1 E2.3: the Boundary-3 door for the routed mesh:signal handler (built
    // unconditionally, same discipline as the transport's _b2door/_b3door). The B3
    // row keys mesh:signal on transportKind 'routed', so registerFrame binds it to
    // this.onRoutedMessage; flag-off the wrap runs the handler verbatim (byte-identical).
    this._b3door = buildBoundary3Registry({ enabled: shadowEnabled });
    // REF-1.1 E2.4: the Boundary-6 door for the direct-messaging frames. B6 is the SOLE
    // composite registry — axona:direct binds TWO primitives (onRequest + onNotification)
    // on one wire, plus the routed __tunneled_direct__ leg — so its migration sites NAME
    // the primitive via transportKind (bare lookup would refuse). Flag-off the wrap runs
    // each handler verbatim (byte-identical). Reachable at both direct-handler sites
    // (this._b6door) and the tunneled site in _buildDefaultAxonaManager (peer === this).
    this._b6door = buildBoundary6Registry({ enabled: shadowEnabled });
    // REF-1.1 E2.5: the Boundary-5 door for the ten dht:transport routing frames
    // (built unconditionally, same discipline as _b3door/_b6door). B5 is BARE-KEYED
    // single-primitive — each row keys on the plain wire and carries its own
    // transportKind — so the 10 migration sites OMIT transportKind (the row selects
    // onRequest vs onNotification). Reachable in _installRoutingHandlers on this._b5door,
    // alongside the B3 mesh:signal door (this._b3door), disambiguated by the registry.
    this._b5door = buildBoundary5Registry({ enabled: shadowEnabled });
    // REF-1.1 E1 direct_* admissible-type fence (council-cleared design; David:
    // registration-time allowlist; Vega ffdba957 hardening). The construction-time
    // admissible set for direct-message `type`s. OMITTED (undefined/null) = dormant
    // (no allowlist to check). An explicit Set — INCLUDING an empty Set (= this
    // deployment admits ZERO direct types) — is an active policy. Copy at construct
    // [R1]: new Set() snapshots the caller's iterable so later caller mutation cannot
    // change the peer's admissible set. Immutable for the peer's lifetime; no hot-swap.
    this._directMessageTypes = (directMessageTypes == null) ? null : new Set(directMessageTypes);
    // Phased like the cutover: OBSERVE at E1-E3 (record would-refuse, allow), ENFORCE
    // at E4 (throw = fail closed). Default OBSERVE. Malformed types are refused in
    // BOTH phases (a corrupt wire is not an allowlist question).
    this._enforceDirectMessageTypes = enforceDirectMessageTypes === true;
    // Synaptome maintenance (Synaptome-Maintenance-v0.1): continuously refill the
    // K_NEAR XOR-nearest "successor" quota so greedy routing's last-mile descent
    // always completes through churn. OPT-IN (default off) — when omitted the peer
    // behaves exactly as before. `{ kNear, intervalMs, maxPerTick }` overrides.
    // Row 12 (Hold-and-Fill v0.15, axona-docs e4809d2, Rule 2): the same option
    // also carries the FILL's parameters — `kCache` (K_cache 64, the candidate
    // cache bound), `pPending` (P_pending 8, outbound attempts in flight), and
    // `directoryMs` (the re-contact period T, 10 min, drawn in [T/2, 3T/2]).
    // The fill itself is ARMED only with the attempt guard and the admission
    // gate present (see _fillArmed); with maintenance on and either missing
    // the tick is the legacy near-quota refill, unchanged.
    this._maintainCfg = (synaptomeMaintain && typeof synaptomeMaintain === 'object')
      ? { kNear: synaptomeMaintain.kNear ?? 5, intervalMs: synaptomeMaintain.intervalMs ?? 15000, maxPerTick: synaptomeMaintain.maxPerTick ?? 3,
          kCache: synaptomeMaintain.kCache ?? 64, pPending: synaptomeMaintain.pPending ?? 8, directoryMs: synaptomeMaintain.directoryMs ?? 600000,
          // P2 (Mesh Partition Self-Heal v0.2): T_pex, S_pex, C_pex; P3: the PATH cooldown. Read only with the flags on.
          pexMs: synaptomeMaintain.pexMs ?? 60000, pexSample: synaptomeMaintain.pexSample ?? 16, pexCooldownMs: synaptomeMaintain.pexCooldownMs ?? 30000,
          noPathMs: synaptomeMaintain.noPathMs ?? 30000, noPathMaxMs: synaptomeMaintain.noPathMaxMs ?? 600000,
          pexIncapableMs: synaptomeMaintain.pexIncapableMs ?? 600000,
          /* No-Channel Sweep (council eb305550, Vega 56751848): N consecutive maintain ticks a table member may be reported neither connected nor in flight before the missing death is raised. 0 = OFF (default). */
          noChannelTicks: Number.isInteger(synaptomeMaintain.noChannelTicks) && synaptomeMaintain.noChannelTicks > 0 ? synaptomeMaintain.noChannelTicks : 0 }
      : (synaptomeMaintain === true)
        ? { kNear: 5, intervalMs: 15000, maxPerTick: 3, kCache: 64, pPending: 8, directoryMs: 600000, pexMs: 60000, pexSample: 16, pexCooldownMs: 30000, noPathMs: 30000, noPathMaxMs: 600000, pexIncapableMs: 600000, noChannelTicks: 0 }
        : null;
    this._maintainTimer = null;
    this._maintainInflight = false;
    /** Row 12: NOMINATED identities (the candidate cache), bigint → { src, at }. */
    this._fillCache = new Map();
    // Bootstrap Sample Dial (4.135.0): a node WITHOUT the fill still dials the
    // ids a bridge offers in a peer-list's `graduated` field. Not the fill: no
    // cache, no target, no retry schedule. One bounded pass per offered list,
    // each id dialed at most BOOTSTRAP_SAMPLE_TRIES times, through the same
    // verified path gossip takes (_considerCandidate). Inert until a bridge
    // sends the field. `bootstrapSample: false` turns it off.
    this._bootSampleOn = bootstrapSample !== false;
    /** bigint → { at, tries } — the ids of the newest offer not yet dialed. */
    this._bootSample = new Map();

    // ── 4.163.0: THE PERIODIC BRIDGE RETURN (axona-docs Bridge-Return v0.4,
    // item 5). A mesh that splits in two reports health in each half, so
    // nothing looks outside. Armed, this peer goes back to a bridge on a
    // fixed period with one stable phase, whatever its peer count, takes
    // that bridge's sample and tries ONE name from it. Opt-in by option: a
    // relay arms it with its operator's seeds; a tab never does (5.1).
    //   seeds           ws(s) addresses the timer may dial (David 2026-12-07:
    //                   seeds only for the first run; no directory entry)
    //   firstBridgeUrl  the bridge this node entered through; picked only as
    //                   the fallback or when it is the only seed
    //   periodMs, sessionMs, trialBindMs, reserve — see BRIDGE_RETURN_DEFAULTS
    //   decide          async ({ cand, bridgeId }) => 'promote' | 'release';
    //                   the reach trial, asked ONLY when keeping the candidate
    //                   would retire an incumbent. A candidate that fits a free
    //                   slot is kept without it; with no free slot and no
    //                   `decide` it is released (5.6).
    //   now, rnd, phaseMs — injected by fences
    // 4.168.0 EVERY NODE CHECKS IN (David 2026-12-08: "All nodes should
    // participate in checking in regularly"). Until now only a caller that
    // passed `bridgeReturn` returned to a bridge, and only the relay did: a
    // browser tab, the portal and every app built on connect() never did. A
    // node whose transport names its first bridge and can run a return session
    // is now armed with that bridge as its one address. `bridgeReturn: false`
    // turns it off. A transport with no bridge (the simulator, mesh-only) is
    // not armed, as before.
    if (bridgeReturn === undefined || bridgeReturn === null) {
      let u = null; try { u = transport?.bridgeUrl ?? null; } catch { u = null; }
      if (typeof u === 'string' && /^wss?:\/\/[^\s]+$/.test(u) && typeof transport?.bridgeReturn === 'function') bridgeReturn = { firstBridgeUrl: u };
    }
    this._brCfg = (bridgeReturn && typeof bridgeReturn === 'object') ? {
      periodMs:    bridgeReturn.periodMs    ?? BRIDGE_RETURN_DEFAULTS.periodMs,
      sessionMs:   bridgeReturn.sessionMs   ?? BRIDGE_RETURN_DEFAULTS.sessionMs,
      trialBindMs: bridgeReturn.trialBindMs ?? 30_000,
      maxCandidates: bridgeReturn.maxCandidates ?? BRIDGE_RETURN_DEFAULTS.maxCandidates,
      keepOneIn:   bridgeReturn.keepOneIn   ?? BRIDGE_RETURN_DEFAULTS.keepOneIn,   // 4.166.0: the standing bridge (bridgeReturn.js keepsBridge)
      reserve:     bridgeReturn.reserve     ?? 2,
      decide:      typeof bridgeReturn.decide === 'function' ? bridgeReturn.decide : null,
      now:         typeof bridgeReturn.now === 'function' ? bridgeReturn.now : () => Date.now(),
      rnd:         typeof bridgeReturn.rnd === 'function' ? bridgeReturn.rnd : Math.random,
      phaseMs:     Number.isSafeInteger(bridgeReturn.phaseMs) ? bridgeReturn.phaseMs : null,
      // 4.171.0 THE EARLY RETURN (David 2026-12-09: "Build the early return
      // when a node loses its bridge, but make it staggered so that we don't
      // have all nodes reconnecting at once"). See _brOnBridgeLost.
      early:       bridgeReturn.early === false ? null : {
        minMs:      bridgeReturn.early?.minMs      ?? BRIDGE_RETURN_DEFAULTS.earlyMinMs,
        spreadMs:   bridgeReturn.early?.spreadMs   ?? BRIDGE_RETURN_DEFAULTS.earlySpreadMs,
        cooldownMs: bridgeReturn.early?.cooldownMs ?? BRIDGE_RETURN_DEFAULTS.earlyCooldownMs,
      },
    } : null;
    if (this._brCfg) {
      const c = this._brCfg;
      for (const k of ['periodMs', 'sessionMs', 'trialBindMs']) if (!(Number.isSafeInteger(c[k]) && c[k] > 0)) throw new TypeError(`AxonaPeer: bridgeReturn.${k} must be a positive integer`);
      if (!(Number.isSafeInteger(c.reserve) && c.reserve >= 0 && c.reserve <= 8)) throw new TypeError('AxonaPeer: bridgeReturn.reserve must be an integer in 0..8');
      if (!(Number.isSafeInteger(c.maxCandidates) && c.maxCandidates >= 1 && c.maxCandidates <= 8)) throw new TypeError('AxonaPeer: bridgeReturn.maxCandidates must be an integer in 1..8');
      if (!(Number.isSafeInteger(c.keepOneIn) && c.keepOneIn >= 0 && c.keepOneIn <= 4096)) throw new TypeError('AxonaPeer: bridgeReturn.keepOneIn must be an integer in 0..4096');
      if (c.early) {
        const e = c.early;
        if (!(Number.isSafeInteger(e.minMs) && e.minMs >= 0)) throw new TypeError('AxonaPeer: bridgeReturn.early.minMs must be a non-negative integer');
        if (!(Number.isSafeInteger(e.spreadMs) && e.spreadMs >= 1)) throw new TypeError('AxonaPeer: bridgeReturn.early.spreadMs must be a positive integer');
        if (!(Number.isSafeInteger(e.cooldownMs) && e.cooldownMs >= 0)) throw new TypeError('AxonaPeer: bridgeReturn.early.cooldownMs must be a non-negative integer');
      }
    }
    /** Seeds are validated here: a seed that is not an address refuses construction. */
    this._brPlan = this._brCfg ? new BridgeReturnPlan({ seeds: bridgeReturn.seeds ?? [], firstBridgeUrl: bridgeReturn.firstBridgeUrl ?? null, periodMs: this._brCfg.periodMs }) : null;
    this._brRecent = this._brCfg ? new RecentAttempts() : null;
    this._brStats  = this._brCfg ? new ReturnStats() : null;
    this._brTrial = null; this._brRunning = false; this._brTimer = null; this._brStopped = false;
    this._brStanding = new Set();   // 4.166.0: bridges this node keeps after a return (keepsBridge)
    this._brUrlId = new Map();      // 4.167.0: bridge address -> the node id it last answered with
    this._brOrigin = null; this._brPhase = null;
    this._brEarlyTimer = null; this._brEarlyLast = null;   // 4.171.0: the one pending early return, and when the last was drawn
    this._brEarlyStats = { lost: 0, scheduled: 0, ran: 0, coalesced: 0, cooledDown: 0, regularSooner: 0 };
    /** candidate hex → { via: bigint, exp } — the bridge that named it carries the offer (v0.1 item 3, this one case). */
    this._brVia = new Map();
    this._bootSampleDraining = false;
    this._bootSampleStats = { offers: 0, offered: 0, kept: 0, dialed: 0, bound: 0, failed: 0, expired: 0, skipped: 0 };
    this._fillStats = { ticks: 0, nominated: 0, nominateRefusedFull: 0, nominateIneligible: 0, dialed: 0, dialDeferred: 0, directoryRequests: 0, directoryUnavailable: 0 };
    this._fillLast = null;             // the last tick's report
    this._fillState = null;            // the last REPORTED liveness state (logged on change only)
    this._fillDirectoryNextAt = 0;     // the re-contact timer
    /** Row 12 (R12-3): the directory's observed state — 'none' (never asked), 'unavailable' (the request could not be sent),
     *  'sent' (sent, no answer observed yet), 'answered' (a peer-list arrived after the request; `offered` may be 0). */
    this._fillDirectory = { state: 'none', askedAt: 0, answeredAt: 0, offered: 0 };
    this._fillDisarmedLogged = false;
    // P2 PEER EXCHANGE (Mesh Partition Self-Heal v0.2, axona-docs 87a608a; flag
    // PEER_EXCHANGE, default OFF). Asker side: when the next ask is due, which
    // bound channel was asked when (unasked first, then least recently). The
    // map is pruned to the usable set at every ask, so it is bounded by degree.
    this._pexNextAt = 0;
    this._pexAskedAt = new Map();      // bigint → ts of our last ask on that channel
    // Responder side: the per-asker cooldown (one answer per channel per C_pex).
    this._pexServedAt = new Map();     // bigint → ts of our last answer; pruned past the window
    this._pexStats = { asks: 0, askFailed: 0, noChannel: 0, offered: 0, nominated: 0, evicted: 0, invalid: 0, served: 0, servedRefused: 0, servedOff: 0, incapable: 0 };
    // 4.127.0: channels that answered "no handler" (a peer that predates the
    // frame) are skipped for pexIncapableMs and the same tick asks another.
    // First reading of 4.126.0: 46 of 56 asks on Air went to such peers, the
    // bridge first, one per T_pex, so no armed relay was asked for four minutes.
    this._pexIncapable = new Map();    // bigint → ts marked
    // P3 NO-PATH DEFERRAL (flag NO_PATH_DEFER, default OFF). The source a
    // candidate carried when its dial went out, so a requeue after confirmed
    // non-delivery keeps it (band stays band); cleared on bind, deadline or
    // requeue, and bounded by the pending-slot count the dials run under.
    this._heldSrc = new Map();         // bigint → src
    this._noPathStats = { deferred: 0, aborted: 0, requeued: 0, requeueRefused: 0, cooling: 0, bareExhausted: 0, answersSkipped: 0 };
    // Hold-or-improve admission gate (Connection-Quality definition v0.6,
    // axona-docs 0e4d75a; council-closed 2026-08-24). Governs the binding-
    // transport admission path (_seedSynaptomeWithSponsor): below the synaptome
    // cap every distinct live peer is admitted (hold-all); at the cap a
    // candidate is admitted only by id-derivable structural improvement, paired
    // with the eviction of the weakest evictable edge in the densest band, and
    // a refused candidate's channel is closed (a channel outside the budget
    // defeats the budget). OPT-IN (default off) — when omitted the peer behaves
    // exactly as before, including the historical over-cap direct insert.
    // `{ kNear, sparseFloor }` overrides; constants are matrix parameters.
    this._gateCfg = (admissionGate && typeof admissionGate === 'object')
      ? { kNear: admissionGate.kNear ?? 5, sparseFloor: admissionGate.sparseFloor ?? 2,
          // Join lane (slice 3; v0.6 finding 2, reserve-from-cap per finding 4):
          // kJoin > 0 reserves the table's LAST kJoin slots for qualified
          // newcomers — hold-all stops at cap − kJoin, the lane fills the rest,
          // nothing ever exceeds cap. kJoin 0 (the default) = slice-1 behavior
          // exactly. Qualification: first-seen per window + a per-lane cooldown
          // (the sponsor-attested path is defined in the spec and arrives with
          // an attestation object; not implemented here).
          kJoin: admissionGate.kJoin ?? 0,
          laneCooldownMs: admissionGate.laneCooldownMs ?? 1000,
          laneWindowMs: admissionGate.laneWindowMs ?? 60000,
          // Deferred refusal-close (v4.68.0, opt-in; default 0 = immediate
          // close, byte-identical to v4.67.1). closeGraceMs > 0 defers the
          // gate's refusal-time channel close by that window; at fire time
          // the close is SKIPPED if the peer was admitted meanwhile (the
          // rescue — bilateral by construction when both ends run the
          // policy; against an older peer the far end still closes
          // immediately, degrading safely to current behavior). Grounded in
          // the four-arm/grace evidence: immediate closes during the
          // admission window starve later admissible edges (dht-sim
          // v0.112.2–5, council record). graceMaxPending bounds the
          // per-peer pending-close MAP under adversarial churn — overflow
          // closes OLDEST immediately. The PHYSICAL channel bound is
          // separate and enforced at defer time (v4.68.1, Aster review
          // 1c11a94e finding 1): a deferred close keeps a channel open, so
          // deferral capacity derives from live headroom against
          // node.maxConnections — no headroom, no deferral. Simultaneous-
          // expiry races are safe because closeConnection is idempotent.
          closeGraceMs: admissionGate.closeGraceMs ?? 0,
          graceMaxPending: admissionGate.graceMaxPending ?? 64 }
      : (admissionGate === true)
        ? { kNear: 5, sparseFloor: 2, kJoin: 0, laneCooldownMs: 1000, laneWindowMs: 60000,
            closeGraceMs: 0, graceMaxPending: 64 }
        : null;
    // v4.68.1 (Aster review 1c11a94e finding 3): normalize grace config
    // BEFORE use — the dormant path must be correct, not merely unarmed.
    // closeGraceMs: finite and > 0 or the feature is OFF; fractional floors.
    // graceMaxPending: positive integer or 0; anything else (negative,
    // fractional, non-finite, non-numeric) fails safe to 0. Zero deferral
    // capacity means grace OFF (immediate close, 4.67.1 behavior) — the
    // overflow loop is never entered with an empty map.
    if (this._gateCfg) {
      const g = this._gateCfg;
      g.closeGraceMs = (Number.isFinite(g.closeGraceMs) && g.closeGraceMs > 0)
        ? Math.floor(g.closeGraceMs) : 0;
      g.graceMaxPending = (Number.isInteger(g.graceMaxPending) && g.graceMaxPending > 0)
        ? g.graceMaxPending : 0;
      if (g.graceMaxPending === 0) g.closeGraceMs = 0;
    }
    this._laneSeen = new Map();     // identity suffix -> ts of its one lane admission this window
    this._laneLastAt = 0;           // last lane admission (cooldown)
    this._gracePending = new Map(); // sponsor(BigInt) -> timeout handle (deferred refusal-closes; bounded by graceMaxPending)
    // Candidate attempt guard + deficit backoff (slice 3; v0.7 "Attempt guard,
    // candidate reset, deficit backoff"). OPT-IN, default off — when omitted,
    // candidate probing behaves exactly as before (including the storm the
    // guard exists to kill; arming is a deployment decision). When armed, the
    // dht:presence hook (slice 2) is the guard's refill valve, paced to one
    // refill per identity per window, and any verified record resets the
    // deficit backoff.
    // Perimeter v0.3 §2 (Aster fd1ff07b): ONE K for every consumer. The gate
    // protects the kNear nearest and the maintenance/fill nominates the kNear
    // nearest; two values let the fill nominate ten while the gate protects
    // five. Refused at construction, in the shape of the arming refusals.
    if (this._gateCfg && this._maintainCfg && this._gateCfg.kNear !== this._maintainCfg.kNear) {
      throw new TypeError(
        `AxonaPeer: admissionGate.kNear (${this._gateCfg.kNear}) !== synaptomeMaintain.kNear (${this._maintainCfg.kNear}) — ` +
        'one K for the gate, the maintenance and the fill (Perimeter v0.3 §2)');
    }
    /** Perimeter counters, surfaced in health().perimeter. */
    this._perimeterStats = { nearImproves: 0, nearImproveRefused: 0, improveDials: 0, bandProbes: 0, bandNominated: 0 };
    this._bandProbeAt = new Map();      // band group → fill tick of the last probe
    // TWO POOLS (G6 of the two-pool packet, axona-docs ca52384). Promotion
    // I→M is a transaction; while it runs the identity is PROMOTION_PENDING
    // (id → epoch ms the window ends) and exempt from elective I eviction.
    // The window is bounded by the profile's promoteMs; an entry past its
    // bound is dropped on the next read as a deficit. Counters surface in
    // health().degree.
    this._promotionPending = new Map();
    this._poolStats = { promoted: 0, promotionDeficit: 0, promotionExpired: 0, incomingKept: 0, rejectsDeferred: 0, transfersDeferred: 0, promotionInconsistent: 0 };
    this._attemptGuard = attemptGuard
      ? new AttemptGuard(typeof attemptGuard === 'object' ? attemptGuard : {})
      : null;
    this._deficitBackoff = attemptGuard
      ? new DeficitBackoff(typeof attemptGuard === 'object' ? attemptGuard : {})
      : null;
    // dht:presence (Connection-Quality v0.7 "The reset record"; slice 2).
    // RECEIVER side is always live and inert: verify + per-identity watermark
    // + hooks for the slice-3 attempt-guard/deficit machinery. It emits
    // nothing. SENDER + RELAY behavior is OPT-IN (default off): announce on
    // start and relay received origin-sent records one hop, rate-limited per
    // origin identity. All presence state keys on the 256-bit identity
    // suffix, never the full nodeId string. `gen` is never persisted.
    this._presenceCfg = (presence && typeof presence === 'object')
      ? { announceOnStart: presence.announceOnStart !== false, relayRateMs: presence.relayRateMs ?? 5000 }
      : (presence === true)
        ? { announceOnStart: true, relayRateMs: 5000 }
        : null;
    this._presenceGen = 0;
    this._presenceWatermarks = new Map();   // identity suffix (64-hex) -> highest gen seen
    this._presenceRelayAt = new Map();      // identity suffix -> last relay ts (armed only)
    this._presenceHooks = new Set();
    // O-5: a publish must be RECEIVABLE by any peer on any browser across any
    // path → default the per-publish limit to the WebRTC-interop floor (16 KiB),
    // never above the absolute ingress cap. Override only for controlled,
    // known-homogeneous deployments (e.g. node-only relay fleets).
    // 4.164.0: the publish limit is the FRAME (wire.js WIRE_FRAME_CEILING), checked
    // in peer.pub. `maxPublishBytes` is now only an app's own TIGHTER cap on the
    // envelope's length; unset means no cap beyond the frame. It cannot raise
    // the frame limit.
    this._maxPublishBytes = maxPublishBytes == null ? null : Math.min(maxPublishBytes, MAX_PUBLISH_BYTES);

    // Phase 5d (kernel cleanup): engine is optional now.  A peer can
    // be constructed against:
    //
    //   · { engine }                  — legacy simulator path.  The
    //                                   engine doubles as the domain
    //                                   (it carries simEpoch, _emaHops,
    //                                   the config constants, etc.).
    //                                   `this._domain = engine`.
    //
    //   · { engine, domain }          — explicit dual handle.  Useful
    //                                   for tests that want to swap
    //                                   the domain without rebuilding
    //                                   the engine.
    //
    //   · { domain }                  — standalone.  No engine; the
    //                                   peer runs on Transport.sim
    //                                   (or another transport) and
    //                                   shares state with sibling
    //                                   peers via this AxonaDomain.
    //                                   Engine-specific calls
    //                                   (legacy `subscribe`/`publish`
    //                                   /`unsubscribe`, sponsor-
    //                                   bootstrap fallback) throw if
    //                                   reached in this mode.
    //
    //   · {}                          — invalid.  We need at least
    //                                   one of engine or domain to
    //                                   know where to read simEpoch
    //                                   etc. from.
    //
    if (!engine && !domain) {
      throw new Error('AxonaPeer: engine or domain is required');
    }
    this._engine = engine;
    this._domain = domain ?? engine;
    // P3 (MPSH-1): with the flag on, the guard's exhaustion ends at its refill
    // window (the mark table's R_refill rule), not at process death.
    // 4.162.0: ALWAYS. It was tied to NO_PATH_DEFER, which the bridges do not
    // carry: an exhausted identity was never dialed again for the life of the
    // process, and a cache of them stopped both production bridges' fills.
    if (this._attemptGuard) this._attemptGuard.expiryRefill = true;
    this._node   = node;
    this._axonaManager = axonaManager;
    // The NODE identity — the connection/transport keypair (its pubkey forms the
    // nodeId). Used for the handshake, routing, subscribing, and signing kill/unpub
    // of the node's OWN node-level actions. It NEVER signs a publish (key
    // separation): authorship is supplied per-publish via { signWith } (an author
    // identity), and a peer holds no default author.
    this._identity = nodeIdentity;
    this._transport = transport;
    this._persist  = persist;
    this._started = false;

    // ─── Persistence state ────────────────────────────────────────
    this._persistDirty   = new Set();  // namespaces with pending writes
    this._persistTimer   = null;
    this._persistFlushMs = 5000;
    /** @type {Set<(event: object) => void>} */
    this._eventListeners = new Set();
    this._resetLookaheadStats();   // emit-side lookahead census — see lookaheadStats()
    // Console accessor. axona.chat publishes neither its peer nor its transport,
    // and that is the tab this measures, so the reader is put where devtools can
    // reach it. Counts only — no ids, no targets, no payloads. Never clobbers an
    // existing global: a page can host two peers, and replacing another's
    // accessor would make the reading describe a different node than the reader
    // believes.
    try {
      const g = typeof globalThis !== 'undefined' ? globalThis : null;
      if (g && !g.__axonaLookaheadStats) {
        g.__axonaLookaheadStats = (o) => { try { return this.lookaheadStats(o); } catch { return null; } };
      }
    } catch { /* frozen global / sealed realm — the accessor is a convenience */ }
    /** @type {(event: object) => void | null} */
    this._engineListenerUnsub = null;

    // ─── Unified pub/sub state ────────────────────────────────────
    /** @type {Map<bigint, Set<Subscription>>} topicId(BigInt) → handles */
    this._subscriptions = new Map();
    /** True once we've installed the AxonaManager-side delivery hook. */
    this._deliveryHookInstalled = false;

    // ─── Direct messaging state ───────────────────────────────────
    /** Application handler set by peer.onMessage().  At most one. */
    this._directMessageHandler = null;
    /** True once we've installed the transport-side req/ntf handlers. */
    this._directHandlersInstalled = false;

    // ─── Wire-handler tables (Phase 5a — own them) ────────────────
    // Before Phase 5a these lived as engine-keyed-by-node Maps in
    // `engine._routedHandlers` / `engine._directHandlers`.  They never
    // had any cross-peer relevance — every read site looked up the
    // entry for THIS peer's own node.  Owning them on the peer
    // shrinks the engine API surface and is a step toward letting
    // peers run without an engine at all (see Phase 5 plan).
    /** @type {Map<string, Function>} routed-message type → handler */
    this._routedHandlers = new Map();
    /** @type {Map<string, Function>} direct-message type → handler */
    this._directHandlers = new Map();

    // REF-1.1 E3b.2c (SEAL): the AxonaPeer IS the routed-dispatch receiver —
    // registerFrame(this, 'mesh:signal' | '__tunneled_direct__' | the B1 pub/sub
    // wires) binds through this deposited `routed` closure, keyed by dispatch KIND,
    // never the public onRoutedMessage name. The peer receives only routed frames,
    // so it deposits only the routed slot. Body is byte-identical to the former
    // onRoutedMessage method; registerFrame is the one door.
    depositDispatchCapability(this, {
      routed: (type, handler) => { this._routedHandlers.set(type, handler); },
    });

    // ─── Routing-handler install flag (Phase 5e follow-up) ───────
    /** True once start() has called transport.onRequest('lookup_step') etc. */
    this._routingHandlersInstalled = false;

    // ─── Per-peer lookup stats (Phase 5b — own them) ──────────────
    // Before Phase 5b these lived as engine._nodeStats — one entry per
    // node, keyed by the NeuronNode.  Read sites (peer.getMetrics) and
    // write sites (peer's _bumpLookupStats at the end of lookup()) all
    // resolve to THIS peer's own entry — nothing cross-peer.  Moving
    // it onto the peer matches where the data conceptually belongs
    // and gets us one step closer to peer.lookup() running without an
    // engine.
    this._stats = { attempted: 0, succeeded: 0, sumHops: 0, sumLatency: 0 };
  }

  // ─── Lifecycle ─────────────────────────────────────────────────────
  //
  // Phase 1: start/stop are mostly bookkeeping.  The underlying node
  // was already created and registered with the engine via
  // `engine.addNode()` before this AxonaPeer instance came into
  // existence.  We just need to wire up event forwarding so that
  // `onEvent` listeners on this peer receive events that the engine
  // emits about this node.
  //
  // In later phases, start() will move into the real lifecycle:
  // allocate the synaptome, register transport handlers, spin up the
  // decay tick.  For Phase 1 it's idempotent and lightweight.

  async start() {
    if (this._started) return;

    // ─── Persistence load (P4) ──────────────────────────────────────
    // If a PersistenceAdapter was provided AND we don't already have
    // an identity, try to load one.  Same for the synaptome seed and
    // the subscriptions list (which becomes pendingSubscriptions for
    // the app to re-register handlers).
    if (this._persist) {
      await this._loadFromPersist();
    }

    // Engine emits events to a single global listener set today
    // (domain._eventListeners).  We subscribe and filter to events
    // about THIS node, then forward to our per-peer listeners.  This
    // lets the production peer subscribe via AxonaPeer.onEvent without
    // seeing other nodes' events (which it can't, since production
    // only has one node).
    this._engineListenerUnsub = this._domain.onEvent((ev) => {
      // Most events carry a node identifier in one of several fields:
      //   nodeId, peerId, observerId, sourceId, …
      // The current set of event types and their id fields is
      // documented in src/contracts/types.js (ProtocolEvent union).
      // Phase 1 forwards events that mention this._node.id in any of
      // the documented locations; refinement happens when start() owns
      // the event-emit sites in Phase 3.
      if (this._eventMentionsSelf(ev)) {
        for (const cb of this._eventListeners) {
          try { cb(ev); }
          catch (err) {
            console.error(`AxonaPeer ${this._node.id} listener threw:`, err);
          }
        }
      }
    });

    // Phase 5e follow-up: wire the receiver-side routing handlers
    // when a transport is available.  Standalone peers (constructed
    // with just { domain, node, transport }) need this so the
    // kernel's _lookupStep recursion through transport.send finds
    // a registered handler on each forwarder.
    //
    // In the simulator path the engine wires these via
    // _registerNH1Handlers BEFORE we get here.  Re-registering is
    // safe — transport handler maps overwrite by `type`, and the
    // handler we install delegates to the same peer._lookupStep
    // method the engine's wrapper would call.  Skipped entirely
    // when no transport is attached (the legacy engine-driven path
    // in dht-sim sets node.transport from network.makeTransport
    // before constructing the peer, so the receive path is wired
    // either way).
    if (this._node?.transport && _canReceiveDispatch(this._node.transport)) {
      this._installRoutingHandlers();
    }

    // Peer-relayed signaling (bridgeless connect): if the transport exposes
    // a signal-relay hook (the web transport, when meshRelay is enabled),
    // register our routed delivery as the relay sink.  The transport's
    // sendSignal then prefers routing SDP/ICE through the mesh over the
    // bridge.  Transports without this hook (sim/node) are unaffected.
    const relayTransport = this._node?.transport;
    if (relayTransport && typeof relayTransport.setSignalRelay === 'function') {
      relayTransport.setSignalRelay((toHexId, signal) => this._relaySignalSink(toHexId, signal));
    }

    // Auto-admit any peers the transport has already bound for us
    // (e.g., the bridge from webTransport's autoHandshake).  Sub-
    // transports that don't expose boundPeers() (SimTransport,
    // dht-sim's engine-driven path) contribute nothing here — the
    // existing synaptome-seeding flow stays intact for them.
    //
    // boundPeers() is contractually BigInt[] now — the web transport
    // (composite + bridge + webrtc) speaks BigInt throughout.
    const transport = this._node?.transport;
    if (transport && typeof transport.boundPeers === 'function') {
      try {
        for (const peerBig of transport.boundPeers()) {
          this._seedSynaptomeWithSponsor(peerBig);
        }
      } catch (err) {
        if (typeof console !== 'undefined') {
          console.warn('AxonaPeer.start: auto-admit failed', err);
        }
      }
    }
    // Subscribe to ongoing bind events so peers admitted to the
    // transport AFTER start() — typically other browser peers that
    // join the mesh — are also auto-admitted to the synaptome.
    // This mirrors axona-peer/src/axona_node.js's _completeHandshake:
    // admit-to-synaptome only.  Pub/sub state (K-closest cache,
    // subscription targets) is left alone — applications subscribe
    // after the mesh has stabilised, so the K-closest computed at
    // sub time is already wide.  Subscribing before mesh
    // stabilisation is an application-level mistake (the demo waits
    // for synaptome convergence via a "ready" gate before calling
    // peer.sub), not a kernel bug to paper over here.
    //
    // OBLIGATION PROVIDER (4.97.0). The WebRTC mesh's bounded degree retires
    // channels, and the mesh layer holds channels — it cannot tell the link
    // carrying a topic's root from a spare. The manager is the only thing that
    // knows, so hand the transport a reader for it. Installed here because this
    // is where the peer already owns both halves: the transport and the axon.
    //
    // A READER, NOT A SNAPSHOT — and the reader is called ONCE PER ENFORCEMENT
    // PASS, which 4.97.0 claimed here and did not do. The enforcement loop asks
    // per candidate, so every resolved channel used to trigger a full walk of
    // every upstream and every role; Aster found it by reading the source.
    // makeProtectionResolver now caches on the pass id the mesh supplies, so
    // the walk happens once and a duty acquired between passes is still seen on
    // the next. Handing over a frozen copy instead is how this goes stale and
    // starts retiring live duties.
    //
    // Inert for every transport that does not take one (sim, node, tests) and
    // for every node that never configures a degree cap, which is all of them
    // except a bridge.
    if (transport && typeof transport.setObligedPeers === 'function') {
      try {
        transport.setObligedPeers(() => {
          // Perimeter v0.2 §E (Aster 541a178f): the mesh's two elective close
          // sites, degree-cap and make-room, read the ONE retention policy —
          // NEAR, BAND, SERVICE and DUTY — through protectedPeers(), not the
          // duty set alone (4.97.0–4.111.0 read duties only, so a bridge could
          // retire one of its nearest peers that the gate would have held).
          try { return this.protectedPeers(); }
          catch { return null; }   // null = "cannot say", which the caller must
                                   // NOT read as "no obligations"
        });
      } catch { /* a transport that refuses the hook is not a startup failure */ }
    }

    // onPeerBound handler receives BigInt (contract).
    if (transport && typeof transport.onPeerBound === 'function') {
      this._onPeerBoundUnsub = transport.onPeerBound((peerBig, _meshId, inc) => {
        if (this._bootSample.size) queueMicrotask(() => { this._bootstrapSampleDrain(); });   // a bound peer is a path to relay through
        // Row 8: BIND ends the attempt's guard token (expiry-on-bind). A bind
        // of an identity this guard never dialed is ignored by the guard; a
        // bind on another incarnation than the one the attempt started is
        // ignored too (R8-2). Transports that cannot name the incarnation
        // pass none and the token ends by identity alone.
        const g = this._attemptGuard;
        this._heldSrc.delete(peerBig);   // P3: the dial that carried this src is over
        if (g) {
          let ended = false;
          try { ended = g.end(peerBig, true, Date.now(), undefined, inc ?? undefined) === true; } catch { ended = false; }
          // R8-2 residual (Aster 20904613): when the guard rejected the event
          // and an attempt to this identity is still live, this bind is the
          // OLD channel's. It ends nothing, and it also deletes no mark and
          // admits nothing here: the identity's record stays with the live
          // attempt, whose own bind or deadline resolves it; if the old
          // channel survives beside it, the duplicate rule and row 7's
          // reconcile take it. `false` tells the composite's dedup that this
          // peer was not seen bound, so the current channel's bind still fires.
          if (!ended && g.inflightOf?.(peerBig)) {
            this._peerBoundStaleInc = (this._peerBoundStaleInc ?? 0) + 1;
            this._emitLog?.('info', 'peer-bound-stale-incarnation', { inc: inc ?? null });
            return false;
          }
        }
        // A (re)bound peer is alive — clear any dead-mark from a prior drop,
        // or it would stay shadow-banned: routing skips _deadPeers, and the
        // synaptome-seed below would re-add a synapse the router then ignores.
        // Symmetric counterpart to the onPeerDied eviction.
        this._node?._deadPeers?.delete(peerBig);
        try { this._seedSynaptomeWithSponsor(peerBig); }
        catch (err) {
          if (typeof console !== 'undefined') {
            console.warn('AxonaPeer.onPeerBound: admission failed', err);
          }
        }
        return true;
      });
    }

    // Row 12: the DIRECTORY sample. A bridge peer-list reaching the transport
    // is nominated into the candidate cache (the transport's own bootstrap
    // dialing of that list is unchanged). Inert unless the fill is armed.
    if (transport && typeof transport.onPeerList === 'function') {
      this._onPeerListUnsub = transport.onPeerList((peers) => {
        if (!Array.isArray(peers)) return;
        if (!this._fillArmed()) { this._bootstrapSampleOffer(peers); return; }
        // R12-3: the ANSWER is recorded here, by the handler that receives it
        // — an empty list is an answer too. The request step records only
        // that it sent; silence after a sent request stays 'sent'.
        const d = this._fillDirectory;
        d.state = 'answered'; d.answeredAt = Date.now(); d.offered = peers.length;
        let nominated = 0;
        for (const p of peers) {
          let big = null;
          try { big = typeof p === 'bigint' ? p : fromHex(String(p)); } catch { big = null; }
          if (big != null && this._nominateCandidate(big, 'directory')) nominated++;
        }
        if (nominated) this._emitLog?.('info', 'fill-directory-sample', { offered: peers.length, nominated });
      });
    }

    // Row 13 (Hold-and-Fill v0.5/v0.7): class A's signal. A negotiation that
    // never opened ended; onPeerDied never fires for it (the channel never
    // had a user), so until this row the kernel could not mark the identity
    // and the next tick could dial it again. The mark is written ONLY when
    // no OPEN channel to the identity exists (Vega 79ccdf05): a failed
    // SECOND negotiation to a peer we already reach must not punch a hole in
    // a live route, because routing and candidate selection skip marked ids.
    if (transport && typeof transport.onNegotiationFailed === 'function') {
      this._onNegotiationFailedUnsub = transport.onNegotiationFailed((peerBig, reason, inc) => {
        try {
          if (typeof peerBig !== 'bigint') return;
          if (this._isReturnCandidate(peerBig)) { try { this._brTrial.onBound?.(false); } catch { /* trial ended */ } }   // 4.163.0: the return's candidate did not bind
          this._heldSrc.delete(peerBig);   // P3: the dial that carried this src is over
          // P3: a negotiation the kernel itself aborted for want of a path is
          // not a failure of the identity; its books were kept in _onNoPath.
          // The mesh does not report this reason as a failure; this is the fence.
          if (reason === 'no-path') return;
          const node = this._node;
          if (!node) return;
          let open = false;
          try { open = typeof transport.isConnected === 'function' && transport.isConnected(peerBig); } catch { open = false; }
          // Row 8: DEADLINE ends the attempt's guard token. Beside a live
          // channel the identity is bound (the duplicate row): the token ends
          // as a bind and counts no failure; otherwise it ends as a failure
          // and the guard's backoff runs. Exactly once, by token state, and
          // only for the channel incarnation the attempt started (R8-2): an
          // old channel's deadline after a newer dial ends nothing, and the
          // mark below is not advanced for it either.
          // G5: a CAPACITY REJECT from the far end is a deferral, not a
          // failure of the identity: the token is RELEASED (no attempt
          // counted, no mark advanced) and the candidate stays eligible.
          // 4.162.0: 'not-sent' — the transport had no path for the offer, so
          // nothing reached the far node. Like a capacity reject it is NOT a
          // failure of the identity: the token is released and no attempt is
          // counted. The guard's PATH backoff (30 s doubling to 10 min, reset
          // by a delivered offer or a bind) spaces the retries, so a node with
          // no signalling path neither exhausts its candidates nor hammers.
          if (reason === 'not-sent' && !open) {
            this._poolStats.notSentDeferred = (this._poolStats.notSentDeferred ?? 0) + 1;
            try { this._attemptGuard?.release?.(peerBig); } catch { /* bookkeeping only */ }
            let coolMs = 0;
            try { coolMs = this._attemptGuard?.deferPath?.(peerBig) ?? 0; } catch { coolMs = 0; }
            this._emitLog?.('info', 'negotiation-not-sent-deferred', { peer: toHex(peerBig), coolMs });
            return;
          }
          if (reason === 'rejected' && !open) {
            let rej = null;
            try { rej = transport.lastRejectFor?.(peerBig) ?? null; } catch { rej = null; }
            this._poolStats.rejectsDeferred++;
            try { this._attemptGuard?.release?.(peerBig); } catch { /* bookkeeping only */ }
            // 4.161.0: the far end's retryAfterMs becomes a passive not-before
            // time in the dial guard. With the guard disabled it is ignored:
            // no other owner records it and no timer is started.
            if (Number.isFinite(rej?.retryAfterMs)) { try { this._attemptGuard?.notBefore?.(peerBig, rej.retryAfterMs); } catch { /* bookkeeping only */ } }
            this._emitLog?.('info', 'negotiation-rejected-deferred', { peer: toHex(peerBig), reason: rej?.reason ?? null, retryAfterMs: rej?.retryAfterMs ?? null });
            return;
          }
          let ended = true;
          try { ended = this._attemptGuard ? this._attemptGuard.end(peerBig, open, Date.now(), undefined, inc ?? undefined) : true; } catch { ended = true; }
          if (this._attemptGuard && !ended && this._attemptGuard.inflightOf?.(peerBig)) {
            this._emitLog?.('info', 'negotiation-failed-stale-incarnation', { peer: toHex(peerBig), reason: reason ?? 'unknown' });
            return;   // a newer attempt to this identity is in flight; this event is not its deadline
          }
          if (open) { this._emitLog?.('info', 'negotiation-failed-beside-live', { peer: toHex(peerBig), reason: reason ?? 'unknown' }); return; }
          const marks = (node._deadPeers ??= new DeadPeers());
          if (typeof marks.fail === 'function') marks.fail(peerBig, reason ?? 'unknown');
          else marks.add(peerBig);
          this._emitLog?.('info', 'negotiation-failed-marked', { peer: toHex(peerBig), reason: reason ?? 'unknown' });
        } catch (err) {
          if (typeof console !== 'undefined') console.warn('AxonaPeer.onNegotiationFailed: mark failed', err);
        }
      });
    }

    // Symmetric counterpart to onPeerBound: when a peer's channel dies
    // (heartbeat timeout / send-fail eviction at the transport, or a bridge
    // socket close), EVICT it from the synaptome immediately.  Until this
    // existed, AxonaPeer only ever *admitted* peers; a dead synapse lingered
    // until lazy anneal cleanup, and routing (greedy lookup_step / route_msg)
    // would still pick that dead peer when it was XOR-near a target — the send
    // failed and the route died one hop short.  This is acutely fatal for
    // bridgeless peer-relay right after the central bridge drops: the dead
    // bridge synapse poisons lookup()/routeMessage toward many targets, so a
    // relayed answer/ICE never finds its way back.  Eager eviction keeps the
    // routing table honest (every synapse is a live channel) the moment a peer
    // goes; the synapse re-admits via onPeerBound if the channel re-forms.
    if (transport && typeof transport.onPeerDied === 'function') {
      this._onPeerDiedUnsub = transport.onPeerDied((peerBig, reason) => {
        try {
          const dead = (typeof peerBig === 'bigint') ? peerBig
            : (typeof peerBig === 'string' && isHexId(peerBig)) ? fromHex(peerBig) : null;
          if (dead === null) return;
          this._peerDeath(dead, reason);   // the ONE death body (4.132.0): the transport's event and the no-channel sweep both end here
        } catch (err) {
          if (typeof console !== 'undefined') console.warn('AxonaPeer.onPeerDied: eviction failed', err);
        }
      });
    }

    // A RESTART BRINGS THE MANAGER BACK. stop() retires it; since 337b3f1 a
    // retired manager refuses every routed frame, so a peer restarted with
    // start() alone could publish and never receive (found by scenario D of
    // smoke_interloper_convergence: a fresh subscription replayed nothing).
    if (this._managerRetiredByStop && this._axonaManager) {
      const was = this._managerRetiredByStop;
      this._managerRetiredByStop = null;
      try { if (was.ticking) this._axonaManager.start?.(); else this._axonaManager._stopped = false; } catch { /* */ }
    }
    this._started = true;
    this._halted = false;

    // Presence announce-on-start (opt-in; v0.7 "gen increments at transport
    // start"). Fire-and-forget: neighbours bound later hear on the next
    // announce (recovery, restart).
    if (this._presenceCfg?.announceOnStart) {
      this.announcePresence().catch(() => { /* best-effort */ });
    }

    // Slice 3: wire the presence valve into the guard. The hook fires only
    // on a FRESH gen (watermark enforced upstream in the handler); the guard
    // paces refills to one per identity per window, and a verified record is
    // fresh routing evidence — reset the deficit backoff too.
    if (this._attemptGuard) {
      this.onPresence((res) => {
        this._attemptGuard.onFreshRecord(res.identityHex);
        this._deficitBackoff?.reset();
      });
    }

    // Synaptome-maintenance tick (opt-in): a deterministic cadence to refill the
    // near-quota, independent of routing traffic (anneal only fires on activity,
    // so an idle node would never refresh). No-op when the flag is off.
    if (this._maintainCfg && !this._maintainTimer) {
      this._maintainTimer = setInterval(() => {
        this._maintainSynaptome().catch(() => { /* best-effort */ });
      }, this._maintainCfg.intervalMs);
      if (this._maintainTimer && typeof this._maintainTimer.unref === 'function') this._maintainTimer.unref();
    }
    // 4.163.0: the periodic bridge return (no-op unless armed by option).
    this._brStopped = false;
    this._brSchedule();
  }

  /**
   * Install transport-side handlers for routed messages the peer
   * understands.  Phase 6 wires the LEARN/FORGET handlers so a
   * group of peers driving lookups through Transport.sim converge
   * to NH-1-quality success rate without an engine.
   *
   * Wired today:
   *   · lookup_step       — the per-hop routing tick
   *   · lookahead_probe   — answers "what's your AP-best forward
   *                          synapse to target X?"
   *   · reinforce         — LTP weight bump on a used synapse
   *   · triadic_introduce — install a new synapse based on a
   *                          transit-observer's recommendation
   *   · hop_cache /
   *     lateral_spread    — install a direct hop-cache synapse
   *                          to a peer that just completed a
   *                          successful lookup through us
   *
   * Not yet wired (low-impact for cold lookup success, queued):
   *   · local_probe       — serves _localCandidate for dead-synapse
   *                          replacement (the kernel anneal is gone, row 6)
   *   · route_msg         — needed by peer.routeMessage()
   *   · find_closest_set  — needed by AxonaManager K-closest queries
   *
   * Bodies are 1:1 mirrors of dht-sim/.../AxonaEngine.js's
   * _registerNH1Handlers — the engine version uses
   * `_addByVitality(node, syn)` (2 args); the peer version uses
   * `this._addByVitality(syn)` (1 arg — node is self).
   */
  _installRoutingHandlers() {
    const node      = this._node;
    const transport = node.transport;
    const domain    = this._domain;
    if (this._routingHandlersInstalled) return;

    // ── lookup_step — chain forward ─────────────────────────────────
    //
    // The wire codec serialises Set → array (see transport/wire.js);
    // the receiver is responsible for re-coercing payload.queried
    // back to a Set before passing it through _lookupStep, which
    // does ctx.queried.add(nextId) on every hop.  Without this
    // coercion the second hop in any multi-hop walk throws
    // "ctx.queried.add is not a function" and the lookup short-
    // circuits to found=false.
    registerFrame(transport, 'lookup_step', async (_fromId, payload) => {
      const queried = payload?.queried instanceof Set
        ? payload.queried
        : Array.isArray(payload?.queried)
            ? new Set(payload.queried)
            : new Set();
      return await this._lookupStep({
        sourceId:    payload.sourceId,
        targetKey:   payload.targetKey,
        hops:        payload.hops,
        path:        payload.path,
        trace:       payload.trace,
        queried,
        totalTimeMs: payload.totalTimeMs,
        noCache:     payload.noCache === true,
      });
    }, { registry: this._b5door });

    // ── lookup_walk / lookup_done — 4.123.0 acked lookup walk ──────
    // lookup_walk: take the walk, ACK at once, then run this node's step on
    // our own time; the caller's request timeout covers only this ack.
    // lookup_done: the walk's result on its way back to the originator —
    // hand it to the waiting lookup, or pass it to our predecessor on the path.
    registerFrame(transport, 'lookup_walk', async (_fromId, payload) => {
      const queried = payload?.queried instanceof Set ? payload.queried
        : Array.isArray(payload?.queried) ? new Set(payload.queried) : new Set();
      const ctx = {
        sourceId:    payload.sourceId,
        targetKey:   payload.targetKey,
        hops:        payload.hops,
        path:        payload.path,
        trace:       payload.trace,
        queried,
        totalTimeMs: payload.totalTimeMs,
        noCache:     payload.noCache === true,
      };
      const walkId = payload.walkId;
      setTimeout(() => {
        this._lookupStep(ctx, { walkId })
          .then((r) => { if (r !== WALK_FORWARDED) this._lookupWalkFinish(r, walkId, ctx.sourceId); })
          .catch((err) => this._lookupWalkFinish(this._lookupResult(ctx, false, { reason: 'step-threw', fail: { at: toHex(node.id).slice(0, 12), err: String(err?.message || err).slice(0, 60) } }), walkId, ctx.sourceId));
      }, 0);
      return { ack: true };
    }, { registry: this._b5door });
    registerFrame(transport, 'lookup_done', (_fromId, payload) => {
      if (!payload || typeof payload.walkId !== 'string') return;
      this._lookupWalkFinish(payload.result, payload.walkId, payload.sourceId);
    }, { registry: this._b5door });

    // ── lookahead_probe — AP-best forward synapse to target ─────────
    registerFrame(transport, 'lookahead_probe', async (_fromId, payload) => {
      const target   = payload.target;
      const fromDist = payload.fromDist;
      // LOOKAHEAD ANSWER LIVE (4.147.0; David 2026-11-15 "Build the lookahead-
      // answer liveness check first"). The asker filters the peers it probes
      // (dead, connected, on the path); until now the ANSWERER filtered
      // nothing and named any table entry closer than fromDist. A table that
      // still holds a dead member then names it, the asker forwards toward
      // it, and the walk leaves the true closest node (testnet 2026-11-14/15:
      // the topics that missed their closest host were exactly those XOR-
      // closer to one dead host id). ON: a node names only a peer it could
      // send to itself (_lookaheadNameable). OFF: the 4.146.0 answer.
      const liveOnly = !!domain.LOOKAHEAD_ANSWER_LIVE;
      const AS = liveOnly ? (this._lookaheadAnswerStats ??= { answers: 0, skipped: 0, terminalAfterSkip: 0 }) : null;
      if (AS) AS.answers++;
      const fwd = [];
      let skipped = 0;
      for (const syn of node.synaptome.values()) {
        if (!((syn.peerId ^ target) < fromDist)) continue;
        if (liveOnly && !this._lookaheadNameable(syn.peerId)) { skipped++; continue; }
        fwd.push(syn);
      }
      if (AS) AS.skipped += skipped;
      if (fwd.length === 0) {
        if (AS && skipped) AS.terminalAfterSkip++;
        return { peerId: node.id, latency: 0, terminal: true };
      }
      const best = node.bestByAP(fwd, target, 0);
      return { peerId: best.peerId, latency: best.latency, terminal: false };
    }, { registry: this._b5door });

    // ── reinforce — LTP weight bump on a used synapse ───────────────
    registerFrame(transport, 'reinforce', (_fromId, payload) => {
      const syn = node.synaptome.get(payload.synapsePeerId);
      if (!syn) return;
      // B-3: on identity-binding transports, only reinforce a synapse whose
      // peer is currently bound (identity-verified).  Otherwise an
      // unauthenticated `reinforce` could refresh the eviction-protection
      // (inertia) of a stale / unverified entry to keep it pinned in the
      // table (eclipse persistence).  Weight itself is already clamped to
      // ≤1.0 in Synapse.reinforce, so inertia is the only lever to gate.
      if (typeof transport.boundPeers === 'function') {
        let bound = false;
        try { bound = transport.boundPeers().some(p => p === payload.synapsePeerId); } catch { /* ignore */ }
        if (!bound) return;
      }
      // INERTIA_DURATION lives on the engine in the simulator path;
      // the kernel uses simEpoch alone (Synapse.reinforce reads
      // currentEpoch + inertiaDuration to set syn.inertia).  Pass
      // a small inertia window so the synapse becomes immediately
      // eligible for vitality-based eviction protection.
      syn.reinforce(domain.simEpoch, domain.INERTIA_DURATION ?? 8);
      syn.useCount = (syn.useCount ?? 0) + 1;
    }, { registry: this._b5door });

    // ── triadic_introduce — observer-driven candidate ──────────────
    // B-3: an introduced peer is a *candidate*, not a table entry.  On
    // identity-binding transports it is admitted only after first-party
    // verification (see _considerCandidate); a forged introduction can no
    // longer poison the synaptome.
    registerFrame(transport, 'triadic_introduce', async (_fromId, payload) => {
      await this._considerCandidate(payload.peerId, 'triadic');
    }, { registry: this._b5door });

    // ── hop_cache + lateral_spread — observed-path candidates ──────
    const hopCacheHandler = async (_fromId, payload) => {
      const source = (payload.depth ?? 0) === 0 ? 'hopCache' : 'lateralSpread';
      await this._considerCandidate(payload.target, source);
    };
    registerFrame(transport, 'hop_cache',      hopCacheHandler, { registry: this._b5door });
    registerFrame(transport, 'lateral_spread', hopCacheHandler, { registry: this._b5door });

    // ── presence — self-signed candidate-reset record (v0.7, slice 2) ──
    // Receiver side always live: verify (binding + signature), enforce the
    // per-identity monotonic watermark keyed by the 256-bit suffix, fire
    // hooks (slice-3 guard/deficit machinery consumes them). NOT a
    // nomination — nothing here touches the synaptome. Relay is armed-only:
    // at most one hop — only origin-sent records (hop 0) forward, marked
    // hop 1, rate-limited per origin identity. `hop` is a SIBLING field
    // outside the signed transcript (the hello's pow-field pattern), so a
    // relay forwards the signed record unchanged.
    registerFrame(transport, 'presence', async (_fromId, payload) => {
      const res = await verifyPresenceRecord(payload);
      if (!res.ok) return;
      const key = res.identityHex;
      const seen = this._presenceWatermarks.get(key) ?? -1;
      if (!(res.gen > seen)) return;                 // stale or replay: nothing, watermark untouched
      this._presenceWatermarks.set(key, res.gen);
      for (const cb of this._presenceHooks) { try { cb(res); } catch { /* hook errors are not ours */ } }
      if (this._presenceCfg && (payload.hop ?? 0) === 0) {
        const now = Date.now();
        const last = this._presenceRelayAt.get(key) ?? -Infinity;
        if (now - last >= this._presenceCfg.relayRateMs) {
          this._presenceRelayAt.set(key, now);
          const fwd = { proto: payload.proto, nodeId: payload.nodeId, pubkey: payload.pubkey,
                        gen: payload.gen, nonce: payload.nonce, sig: payload.sig, hop: 1 };
          for (const peerId of this._node?.synaptome?.keys() ?? []) {
            transport.notify(peerId, 'presence', fwd).catch(() => { /* opportunistic */ });
          }
        }
      }
    }, { registry: this._b5door });

    // ── peer-leaving — graceful-departure fast path ─────────────────
    // A peer (e.g. the bridge on a `systemctl restart`) announces that
    // it is shutting down cleanly.  Today recovery from any departure is
    // purely *reactive*: the transport close is detected, the synapse is
    // evicted, the K-closest cache is invalidated — but existing
    // subscriptions only re-anchor on the next refreshTick (≤10 s).  For
    // a super-central node like the bridge (in every synaptome, root for
    // every us-east/* topic) that 10 s window is when pub/sub visibly
    // stalls across the mesh.
    //
    // Acting on the announcement turns that into a *proactive* sub-second
    // handoff: drop the departing peer now and immediately re-anchor our
    // subscriptions/roles onto the converged set that excludes it, a beat
    // before its socket actually closes.
    //
    // Security: the subject of the eviction is `fromId` — the
    // transport-AUTHENTICATED origin of the notification (the bridge
    // transport delivers its bound nodeId; mesh delivers the bound peer
    // id).  A peer can therefore only announce *its own* departure; it
    // cannot spoof `peer-leaving` for a third party to force-evict it
    // (payload.from is advisory and deliberately ignored).  The handler
    // is also idempotent — once the subject is gone the repeat path
    // early-returns before re-anchoring, so it can't be used as a
    // refreshTick-amplification lever.  Additive + backward-compatible:
    // peers that never receive this behave exactly as before.
    registerFrame(transport, 'peer-leaving', (fromId, _payload) => {
      try {
        let leaving =
          (typeof fromId === 'bigint')                  ? fromId :
          (typeof fromId === 'string' && isHexId(fromId)) ? fromHex(fromId) : null;
        if (leaving === null && typeof transport.nodeIdFor === 'function') {
          try { const r = transport.nodeIdFor(fromId); if (typeof r === 'bigint') leaving = r; }
          catch { /* unresolved channel → ignore */ }
        }
        if (leaving === null) return;                 // can't authenticate subject
        const node = this._node;
        if (!node?.synaptome?.has(leaving)) return;   // not (or no longer) our peer
        node.synaptome.delete(leaving);
        node.connections?.delete(leaving);
        try { node.transport?.closeConnection?.(leaving); } catch { /* dying channel */ }
        this._emitLog?.('info', 'peer-leaving', { from: toHex(leaving) });
        // 4.171.0: a bridge that announces its own departure (a restart, a deploy)
        // is the commonest way a node loses its bridge, and it never reaches
        // _peerDeath. Testnet B2 2026-12-10 00:35:11Z: peer-leaving, no death.
        try { this._brOnBridgeLost(leaving); } catch { /* best-effort; the period still runs */ }
        // A departing peer is as gone as a dead one for pub/sub state: sweep
        // its ghost beacons AND any upstream pins on it BEFORE the immediate
        // tick below, so the re-anchor renews unpinned instead of toward the
        // leaver (its HANDOFF, which arrives after this notify, re-purges
        // idempotently).
        this._axonaManager?.pubsubPeerDied?.(toHex(leaving));
        // Re-anchor now rather than waiting for the 10 s refreshTick.
        Promise.resolve(this._axonaManager?.refreshTick?.()).catch(() => {});
      } catch { /* best-effort resilience path */ }
    }, { registry: this._b5door });

    // ── Phase 7 handlers ────────────────────────────────────────────

    // ── local_probe — 2-hop neighbourhood for anneal / dead-replace ─
    // Source asks "what peers do you know?" so it can pick one for
    // its own annealing exploration or as a replacement candidate
    // when a synapse goes dead.  Reply: the synaptome peerIds,
    // excluding the requestor itself (otherwise they'd see themselves
    // as a candidate — useless).
    registerFrame(transport, 'local_probe', async (fromId, _payload) => {
      const fromBig = asId(fromId);   // wire→internal id gate
      const peerIds = [];
      for (const syn of node.synaptome.values()) {
        if (syn.peerId !== fromBig) peerIds.push(syn.peerId);
      }
      // B-3/D-4: don't hand the full synaptome to an arbitrary caller —
      // that's a cheap map of our neighbourhood for eclipse targeting.
      // Return a bounded sample, closest-to-caller (the useful subset for
      // an honest annealing / dead-peer-replacement pick).
      if (peerIds.length > LOCAL_PROBE_MAX) {
        peerIds.sort((a, b) => {
          const da = a ^ fromBig, db = b ^ fromBig;
          return da < db ? -1 : da > db ? 1 : 0;
        });
        peerIds.length = LOCAL_PROBE_MAX;
      }
      return peerIds;
    }, { registry: this._b5door });

    // ── find_closest_set — top-K closest peers from local synaptome
    // Used by AxonaManager's findKClosest (pub/sub) and by iterative
    // discovery.  Insertion-sorted scan; cheap because synaptome is
    // bounded by MAX_SYNAPTOME.  Caller merges results across rounds.
    registerFrame(transport, 'find_closest_set', async (_fromId, payload) => {
      const targetBig = asId(payload.target);   // wire→internal id gate
      const K = payload.K ?? domain._k;
      const top = [];
      for (const syn of node.synaptome.values()) {
        const d = syn.peerId ^ targetBig;
        if (top.length < K) {
          let i = 0;
          while (i < top.length && top[i].d < d) i++;
          top.splice(i, 0, { peerId: syn.peerId, d });
        } else if (d < top[K - 1].d) {
          let i = 0;
          while (i < top.length && top[i].d < d) i++;
          top.splice(i, 0, { peerId: syn.peerId, d });
          top.pop();
        }
      }
      return top.map(t => t.peerId);
    }, { registry: this._b5door });

    // ── peer_exchange — P2 of Mesh Partition Self-Heal v0.2 (kernel 4.126.0,
    // PEER_EXCHANGE default OFF). A bound peer asks for a sample of OUR usable
    // set — M ∪ I through _usablePeers, the one iterator every selector reads
    // (local_probe and find_closest_set read the synaptome alone, which is M;
    // a browser tab that spans two islands sits in I as often as not when M
    // is full, Orion MPSH-4) — uniform without replacement, at most pexSample
    // ids, never the asker and never self. One answer per asker per
    // pexCooldownMs; the flag off answers nothing, so an armed asker learns
    // nothing from a control-population peer. Ids only, no SDP, no addresses.
    registerFrame(transport, 'peer_exchange', async (fromId, payload) => {
      if (this._domain?.PEER_EXCHANGE !== true) { this._pexStats.servedOff++; return { ids: [], off: true }; }
      const fromBig = asId(fromId);   // wire→internal id gate
      const cfg = this._maintainCfg;
      const cooldown = cfg?.pexCooldownMs ?? 30000;
      const sMax = cfg?.pexSample ?? 16;
      const now = Date.now();
      for (const [k, at] of this._pexServedAt) if (now - at >= cooldown) this._pexServedAt.delete(k);   // bounded: only live windows stay
      const last = this._pexServedAt.get(fromBig);
      if (last != null && now - last < cooldown) { this._pexStats.servedRefused++; return { ids: [], refused: 'cooldown' }; }
      this._pexServedAt.set(fromBig, now);
      let n = Number(payload?.n);
      n = Number.isFinite(n) ? Math.max(1, Math.min(sMax, Math.floor(n))) : sMax;
      const pool = this._usablePeers({ exclude: new Set([fromBig]) }).map((e) => e.id);
      // Partial Fisher–Yates: the first n positions are a uniform sample without replacement.
      for (let i = 0; i < Math.min(n, pool.length); i++) {
        const j = i + Math.floor(Math.random() * (pool.length - i));
        const tmp = pool[i]; pool[i] = pool[j]; pool[j] = tmp;
      }
      const ids = pool.slice(0, n).map((id) => toHex(id));
      this._pexStats.served++;
      return { ids };
    }, { registry: this._b5door });

    // ── route_msg — recursive routed-message forwarder ──────────────
    // Receiver runs greedy 1-hop scan over its own synaptome (closer
    // than self?), falls back to 2-hop terminal check, dispatches the
    // local routed handler for `type` (if any).  Returns 'consumed' /
    // 'terminal' / 'exhausted', or forwards to nextHop via another
    // route_msg request and bubbles the downstream reply unchanged.
    registerFrame(transport, 'route_msg', async (fromId, msg) => {
      const { type, payload, targetId, hops, originId } = msg;
      const targetBig = asId(targetId);   // wire→internal id gate
      // Hop trace (4.121.0): what THIS hop did with a relayed offer or answer —
      // delivered, forwarded (to whom), or stopped (why). Joined across hops and
      // to the dialer by the wire attempt id. Offers and answers only.
      const sk = type === 'mesh:signal' ? payload?.signal?.kind : null;
      const hopTrace = (sk === 'sdp-offer' || sk === 'sdp-answer')
        ? (decision, extra) => this._emitLog?.('info', 'relay-signal-hop', {
            attempt: payload.signal.attempt ?? null, kind: sk, hop: hops,
            target: toHex(targetBig).slice(0, 12),
            from: fromId == null ? null : (typeof fromId === 'bigint' ? toHex(fromId) : String(fromId)).slice(0, 12),
            decision, ...(extra || {}),
          })
        : null;

      // Paired DELIVER hop telemetry (LAT_TRACE-gated; David-approved 2026-09-01).
      // rx here = this hop actually received the forwarded DELIVER; pairs with the
      // sender's tx by hopAttemptId. No wire/behaviour change when the flag is off.
      const _hopLt = this._axonaManager?._latTrace === true && type === 'pubsub:deliver';
      let _hopMids = null;
      if (_hopLt) {
        const _dm = Array.isArray(payload?.msgs) ? payload.msgs : [];
        _hopMids = _dm.map((m) => m?.msgId).filter(Boolean).slice(0, 8);
        this._axonaManager._deliverHopRx(_hopMids, msg.hopAttemptId ?? null, hops, fromId, toHex(node.id));
        // transition-ledger: receiver arrival row per msg, joined to the sender row by edgeAttemptId
        for (const mid of _hopMids) this._axonaManager._rxLedger({ msgId: mid, edgeAttemptId: msg.hopAttemptId ?? null, from: fromId, topicId: payload?.topicId ?? null });
      }

      // Greedy 1-hop forward — only over synapses we are actually connected
      // to (skip dead/unbound entries, e.g. the bridge after it drops; see
      // _greedyNextHopToward).  Without this a dead synapse that is XOR-near
      // the target is picked, the send throws, and the relay dies one hop
      // short — breaking bridgeless peer-relay right when it's needed.
      const connOk = (typeof node.transport?.isConnected === 'function')
        ? node.transport.isConnected.bind(node.transport) : null;
      const deadSet = node._deadPeers;
      const meId = node.id;

      // R3 (Routed-Walk-Terminals v0.5): the frame carries the last PATH_MEMORY
      // node ids of the walk and NO hop forwards onto that path — greedy, the
      // lookahead's first hop, the via commitment and the lazy mid-walk open
      // all choose from outside it. A legacy sender carries no path; the one
      // node we know the frame has visited is the sender, so that is the path.
      const pathHex = Array.isArray(msg.path) ? msg.path.filter((h) => typeof h === 'string') : [];
      const exclude = new Set();
      for (const h of pathHex) { try { exclude.add(asId(h)); } catch { /* unreadable id: not a path entry */ } }
      if (pathHex.length === 0 && fromId != null) { try { exclude.add(asId(fromId)); } catch { /* */ } }
      exclude.add(meId);

      // R2: the two-hop forwarding commitment. The upstream hop's lookahead
      // named the node its reply came from; forward there first when it is
      // connected, not dead and not on the path. Otherwise select on our own.
      const LS = (this._lookaheadStats ??= newLookaheadStats());
      let viaId = null;
      if (msg.via != null) { try { viaId = asId(msg.via); } catch { viaId = null; } }
      let nextHopId = null;
      let viaNext   = null;
      // SIGNAL RETURN ROUTE: a reply carrying the reverse of its request's
      // hops goes to the next of them while a channel to it is open; the first
      // unavailable entry drops the rest and the hop selects greedily.
      let rpathRest = null;
      if (Array.isArray(msg.rpath) && msg.rpath.length) {
        const RS = (this._returnRouteStats ??= { honoured: 0, unavailable: 0, originated: 0, delivered: 0, fellBack: 0 });
        let rp = null; try { rp = asId(msg.rpath[0]); } catch { rp = null; }
        const rpOk = rp !== null && rp !== meId && !exclude.has(rp)
          && !(deadSet && deadSet.has(rp))
          && (connOk ? connOk(rp) : node.synaptome.has(rp));
        if (rpOk) { nextHopId = rp; rpathRest = msg.rpath.slice(1, SIGNAL_RPATH_MAX); RS.honoured++; } else { RS.unavailable++; }
      }
      // BOUND TARGET (4.145.0): this hop holds an open, healthy channel to the
      // frame's target and the target is not on the path: deliver there.
      if (nextHopId === null && this._domain?.BOUND_TARGET_DELIVER && this._boundTargetOk(targetBig, exclude)) {
        nextHopId = targetBig;
        const BT = (this._boundTargetStats ??= { lookup: 0, route: 0, origin: 0 });
        BT.route++;
      }
      if (nextHopId === null && viaId !== null) {
        const viaOk = viaId !== meId && !exclude.has(viaId)
          && !(deadSet && deadSet.has(viaId))
          && (connOk ? connOk(viaId) : node.synaptome.has(viaId));
        if (viaOk) { nextHopId = viaId; LS.viaHonoured++; } else { LS.viaUnavailable++; }
      }
      if (nextHopId === null) {
        // G3: greedy over the usable set (M ∪ I; R3's path exclusion applied
        // inside the iterator).
        let bestDist = meId ^ targetBig;
        for (const { id } of this._usablePeers({ exclude })) {
          const d = id ^ targetBig;
          if (d < bestDist) { bestDist = d; nextHopId = id; }
        }
      }

      let isTerminal = nextHopId === null;
      if (isTerminal) {
        const closer = await this._findCloserInTwoHops(targetBig, { exclude });
        if (closer && closer.first !== meId) {
          nextHopId  = closer.first;
          viaNext    = closer.via;
          isTerminal = false;
        }
      }
      // Defensive: no chosen hop is ever on the path. Every selector above
      // excludes it; if one did not, stop here rather than loop.
      if (nextHopId !== null && exclude.has(nextHopId)) { nextHopId = null; isTerminal = true; }

      // R4: a node is a TERMINAL only if it can serve. A node that holds nothing
      // closer but cannot serve is not terminal — the handlers see
      // isTerminal:false (so nothing roots here), an exact-target handler may
      // still consume, and the walk goes on to a capable peer or stops.
      const capable = isTerminal ? this._servingCapable() : true;
      const result = await this._deliverRouted(type, payload, {
        fromId,
        targetId: targetBig,
        hopCount: hops,
        isTerminal: isTerminal && capable,
        path: pathHex,
        originId: typeof originId === 'string' ? originId : null,
      });

      // A handler may answer { consumed: true, retained } (kernel 4.160.0): the
      // boolean rides the reply this RPC already returns. 'consumed' alone is a
      // receipt for dispatch and says nothing of what the receiver kept.
      if (result === 'consumed' || result?.consumed === true) {
        hopTrace?.('delivered');
        return { consumed: true, atNode: meId, hops, ...(typeof result?.retained === 'boolean' ? { retained: result.retained } : {}) };
      }
      if (isTerminal && capable) {
        hopTrace?.('terminal-not-target', { synaptome: node.synaptome.size });
        return { consumed: false, atNode: meId, hops, terminal: true };
      }
      if (isTerminal && !capable) {
        const st = (this._servingCapableStats ??= { calls: 0, capable: 0, incapable: 0, exception: 0 });
        const fb = this._capableFallbackHop(targetBig, exclude);
        if (fb === null) {
          st.noCapableTerminal = (st.noCapableTerminal | 0) + 1;
          hopTrace?.('no-capable-terminal');
          return { consumed: false, atNode: meId, hops, exhausted: true, stopped: 'no-capable-terminal' };
        }
        st.forwardedIncapable = (st.forwardedIncapable | 0) + 1;
        nextHopId = fb; isTerminal = false;
      }
      if (hops + 1 >= domain.MAX_HOPS) {
        hopTrace?.('max-hops');
        return { consumed: false, atNode: meId, hops, exhausted: true };
      }

      // B1 (Mesh Signaling Route First v0.1): the forwarder's chosen hop is
      // tentative until the send issues too. _deliverRouted and the open above
      // are awaits; a hop that dies in them is not sent to, the next live
      // usable peer closer than this node is taken, bounded by that set. OFF:
      // one candidate, as 4.124.0.
      const _rsOn = !!domain.LOOKUP_RESELECT;
      const _rsTried = new Set();
      let _rsN = 0;
      const _rsPick = () => {
        let best = null, bestD = meId ^ targetBig;
        for (const { id } of this._usablePeers({ exclude })) {
          if (_rsTried.has(id)) continue;
          const d = id ^ targetBig;
          if (d < bestD) { bestD = d; best = id; }
        }
        return best;
      };
      for (;;) {
      // Same lazy channel-open as _lookupStep — route_msg can hop
      // through cache synapses installed mid-walk.
      if (typeof node.transport.isConnected === 'function'
          && !node.transport.isConnected(nextHopId)
          && typeof node.transport.openConnection === 'function') {
        try { await node.transport.openConnection(nextHopId); }
        catch { /* fall through */ }
      }

      if (_rsOn && connOk && !connOk(nextHopId)) {
        _rsTried.add(nextHopId); _rsN += 1; viaNext = null; rpathRest = null;
        const n = _rsPick();
        this._emitLog?.('info', 'lookup-reselect', { kind: 'route', hop: hops, dead: toHex(nextHopId).slice(0, 12), next: n !== null ? toHex(n).slice(0, 12) : null, why: 'dead-after-await', reselects: _rsN });
        if (n !== null) { nextHopId = n; continue; }
        hopTrace?.('send-failed', { next: toHex(nextHopId).slice(0, 12), nextConnected: false, ms: 0, err: 'no live hop after re-selection', reselects: _rsN });
        return { consumed: false, atNode: meId, hops, exhausted: true, stopped: 'no-live-hop' };
      }

      let _hopId = null, _fEnqT = 0, _fSendT = 0;
      if (_hopLt) { _hopId = `h${(this._hopSeq = (this._hopSeq | 0) + 1)}@${toHex(node.id).slice(-6)}`; _fEnqT = Date.now(); }
      const _hopNext = hopTrace ? toHex(nextHopId).slice(0, 12) : null;
      const _hopConn = hopTrace && typeof node.transport.isConnected === 'function' ? node.transport.isConnected(nextHopId) : null;
      const _hopT0 = hopTrace ? Date.now() : 0;
      try {
        // Wire payload targetId is hex (v1.5 contract).
        if (_hopLt) _fSendT = Date.now();
        // SRR-2 (Orion 34db5e6d): a signal frame keeps up to SIGNAL_RPATH_MAX
        // ids so a 9-to-16-hop offer still names its offerer at the terminal;
        // every other frame keeps PATH_MEMORY, unchanged.
        const pathMem0 = Number(domain.PATH_MEMORY) > 0 ? Number(domain.PATH_MEMORY) : 8;
        const longPath = type === 'mesh:signal' || (domain.RETURN_ROUTE && RETURN_ROUTE_REQUESTS.has(type));
        const pathMem = longPath ? Math.max(pathMem0, SIGNAL_RPATH_MAX) : pathMem0;
        const downstream = await node.transport.send(nextHopId, 'route_msg', {
          type, payload, targetId: toHex(targetBig), hops: hops + 1, originId,
          path: [...pathHex.slice(-(pathMem - 1)), toHex(meId)],          // R3
          ...(viaNext != null ? { via: toHex(viaNext) } : {}),             // R2
          ...(rpathRest && rpathRest.length ? { rpath: rpathRest } : {}),  // signal return route
          ...(_hopLt ? { hopAttemptId: _hopId } : {}),
        });
        if (_hopLt) {
          this._axonaManager._deliverHopTx(_hopMids, _hopId, hops + 1, toHex(node.id), toHex(nextHopId), 'ok', null);
          const _oc = this._axonaManager._txOutcome(true, null);
          for (const mid of _hopMids) this._axonaManager._txLedger({ msgId: mid, edgeAttemptId: _hopId, from: toHex(node.id), to: toHex(nextHopId), hopIdx: hops + 1, enqueueT: _fEnqT, sendAttemptT: _fSendT, ..._oc });
        }
        hopTrace?.('forwarded', { next: _hopNext, nextConnected: _hopConn, ms: Date.now() - _hopT0, downstream: downstream?.consumed ? 'consumed' : (downstream?.terminal ? 'terminal' : downstream?.exhausted ? 'exhausted' : 'other'), ...(_rsOn && _rsN ? { reselects: _rsN } : {}) });
        return downstream;
      } catch (e) {
        if (_hopLt) {
          this._axonaManager._deliverHopTx(_hopMids, _hopId, hops + 1, toHex(node.id), toHex(nextHopId), 'fail', String(e?.message || e));
          const _oc = this._axonaManager._txOutcome(false, e);
          for (const mid of _hopMids) this._axonaManager._txLedger({ msgId: mid, edgeAttemptId: _hopId, from: toHex(node.id), to: toHex(nextHopId), hopIdx: hops + 1, enqueueT: _fEnqT, sendAttemptT: _fSendT, ..._oc });
        }
        if (_rsOn && isEdgeLoss(e)) {
          _rsTried.add(nextHopId); _rsN += 1; viaNext = null; rpathRest = null;
          const n = _rsPick();
          this._emitLog?.('info', 'lookup-reselect', { kind: 'route', hop: hops, dead: toHex(nextHopId).slice(0, 12), next: n !== null ? toHex(n).slice(0, 12) : null, why: 'send-threw', reselects: _rsN });
          if (n !== null) { nextHopId = n; continue; }
        }
        hopTrace?.('send-failed', { next: _hopNext, nextConnected: _hopConn, ms: Date.now() - _hopT0, err: String(e?.message || e).slice(0, 60), ...(_rsOn && _rsN ? { reselects: _rsN } : {}) });
        return { consumed: false, atNode: meId, hops, exhausted: true };
      }
      }
    }, { registry: this._b5door });

    // ── mesh:signal — peer-relayed WebRTC signaling (bridgeless connect) ──
    // A routed message carrying an opaque SDP/ICE payload toward a target
    // nodeId the originator has no direct channel to.  Intermediaries
    // forward (return falsy); only the terminal node (we ARE the target)
    // consumes, handing the payload to the transport's mesh-signal ingress
    // (transport.deliverMeshSignal → MeshManager.onSignal), which drives the
    // SAME offerer/responder/ICE state machine the bridge path uses — only
    // the transport of the signaling bytes differs.  The resulting WebRTC
    // channel is still authenticated end-to-end (axona/4 + DTLS-fingerprint
    // binding), so a relay can drop/observe but never MITM.  Design:
    // axona-docs/implementation/Peer-Relayed-Signaling-v0.1.md §3.1.
    registerFrame(this, 'mesh:signal', async (payload, meta) => {
      if (meta.targetId !== node.id) return null;       // not us — forward
      // SIGNAL RETURN ROUTE: keep the reverse of the hops this signal came
      // over, keyed by its sender, so the answer and candidates can go back
      // the way the offer arrived (the request's route is proof of a route).
      // SRR-3 (Orion 34db5e6d): only an OFFER leaves a breadcrumb, and only
      // when the frame's originator is the offer's own sender; a candidate or
      // a frame whose originator differs never overwrites it. This is
      // consistency, not authentication: route_msg hops are unsigned, the
      // answer is bound by DTLS, and nothing here confers authority.
      const from = typeof payload?.from === 'string' && isHexId(payload.from) ? payload.from.toLowerCase() : null;
      if (from && payload?.signal?.kind === 'sdp-offer'
          && typeof meta.originId === 'string' && meta.originId.toLowerCase() === from
          && Array.isArray(meta.path) && meta.path.length) {
        let rp = meta.path.filter((h) => typeof h === 'string' && isHexId(h)).slice(-SIGNAL_RPATH_MAX).reverse();
        // An older hop may have cut the path short of the offerer; the
        // offerer goes last, honoured only where a channel to it is open.
        if (rp[rp.length - 1]?.toLowerCase() !== from) rp = [...rp.slice(0, SIGNAL_RPATH_MAX - 1), from];
        if (rp.length) {
          this._sigReturn ??= new Map();
          this._sigReturn.delete(from);
          this._sigReturn.set(from, { rpath: rp, exp: Date.now() + SIGNAL_RETURN_TTL_MS });
          capOldest(this._sigReturn, SIGNAL_RETURN_CAP);
        }
      }
      const t = node.transport;
      if (t && typeof t.deliverMeshSignal === 'function'
          && payload && typeof payload.from === 'string') {
        try { await t.deliverMeshSignal(payload.from, payload.signal); }
        catch (err) {
          this._domain?._emit?.({ type: 'mesh-signal-deliver-failed', err: err?.message });
        }
      }
      return 'consumed';
    }, { registry: this._b3door });

    this._routingHandlersInstalled = true;
  }

  /** clz over node.id ^ targetId — picks the right width based on
   *  whether we're on the legacy 64-bit BigInt id path or the
   *  264-bit hex id path.  Bootstrap synapses created in handlers
   *  above need stratum=clz(...), and a clz64-vs-clz264 mismatch
   *  here would put new synapses in the wrong bucket. */
  _clz(xor) {
    if (xor === 0n) return 64;
    const hi = Number((xor >> 32n) & 0xFFFFFFFFn);
    if (hi !== 0) return Math.clz32(hi);
    const lo = Number(xor & 0xFFFFFFFFn);
    return 32 + Math.clz32(lo);
  }

  // v4.68.1 (Aster review 1c11a94e finding 2): grace timers must not survive
  // peer teardown — a pending callback firing after stop() would call
  // closeConnection against a stopped transport. One helper, called on both
  // the abrupt (stop) and graceful (leave) paths: every timer cleared, every
  // pending channel closed NOW (it was refused; only its reclamation was
  // deferred), map emptied. Idempotent — the second call sees an empty map.
  // Called from stop() and leave(): the node itself departs after its
  // handoff, so these closes are not voluntary retirements of a peer below
  // cap and the duty gate (mayRetire, row 4) is not consulted here.
  _clearGracePending() {
    for (const [sponsor, handle] of this._gracePending) {
      clearTimeout(handle);
      try { const p = this._node?.transport?.closeConnection?.(sponsor); p?.catch?.(() => { /* best-effort */ }); }
      catch { /* best-effort */ }
    }
    this._gracePending.clear();
  }

  // VW-2 (Orion 7908492c): a walk this node originated settles at stop/leave
  // with reason 'stopped', so its 12 s deadline timer no longer outlives the
  // node and no caller awaits a walk that can no longer return. Idempotent.
  _settleWalksPending() {
    if (!this._walksPending) return;
    for (const finish of [...this._walksPending.values()]) {
      try { finish(this._lookupResult(finish.ctx, false, { reason: 'stopped' })); } catch { /* best-effort */ }
    }
    this._walksPending.clear();
  }

  // Environment-Gated Disconnect (Orion eb617ade 3a, 3b): the one-shot
  // maintain timer and the debounced persistence timer do not outlive a stop.
  // What the persistence timer was going to flush is flushed by the caller.
  // THE ONE SHUTDOWN of everything this peer schedules for itself: the
  // maintenance interval and its one-shot, the debounced persistence write, and
  // the bridge return (the lattice timer, the early return, the trial now
  // running). Synchronous and idempotent. stop(), leave() and closeUrgent() all
  // call it, and leave() calls it BEFORE its first await. Until 4.176.0 the
  // interval and the bridge return were cleared in stop() alone, and leave()
  // ends by clearing _started, so the stop() that follows returns at its first
  // line: after a leave both kept running (Aster c6d6338c).
  _haltLocalTimers() {
    this._halted = true;
    if (this._maintainOnce) { clearTimeout(this._maintainOnce); this._maintainOnce = null; }
    this._maintainPending = false;
    if (this._persistTimer) { clearTimeout(this._persistTimer); this._persistTimer = null; }
    if (this._maintainTimer) { clearInterval(this._maintainTimer); this._maintainTimer = null; }
    this._brStopped = true;                                    // 4.163.0: no return after stop
    if (this._brTimer) { clearTimeout(this._brTimer); this._brTimer = null; }
    if (this._brEarlyTimer) { clearTimeout(this._brEarlyTimer); this._brEarlyTimer = null; }   // 4.171.0
    try { this._brTrial?.onBound?.(false); } catch { /* ending */ }
  }

  /**
   * Stop this peer. Retires the pub/sub manager, halts local timers, and STOPS
   * THE TRANSPORT: a stopped peer is not a neighbour.
   *
   * Through 4.177.1 stop() left the transport open, so the node stayed
   * connected at its own position while serving nothing it should (it kept
   * seating subscribers from routed frames: fence_stopped_manager_serves).
   * Closing the handlers alone made that worse: measured on 337b3f1, a newcomer
   * root stopped this way left NO root for 420 s and a fresh publish reached 0
   * of 3 readers, because SUB and PUB still terminated at the dead node and
   * were dropped. With the transport stopped the same scene stands a root in
   * 6.4 s (council d95c5bd6; Orion d9bde17a chose this form). join() brings the
   * transport up again on a restart.
   *
   * Returns { closed, closeError? }. A transport that will not stop is not
   * thrown (a bare stop() has always been safe to call while shutting down);
   * it is REPORTED, remembered, and tried again by the next stop() or
   * closeUrgent(), so a failed close is never read as a clean one.
   *
   * @returns {Promise<{closed: boolean, closeError?: string}>}
   */
  async stop() {
    await this._stopCore();
    return this._stopTransport();
  }

  /**
   * Record, ONCE, that teardown is retiring the manager and whether it was
   * ticking, so start() can bring it back as it was. Called before the FIRST
   * thing that stops the manager on either path: closeUrgent() stops it before
   * _stopCore() runs, and a record taken afterwards read a ticking manager as
   * one with no timer (Aster c9924a53).
   */
  _noteManagerRetired() {
    const am = this._axonaManager;
    if (!am || this._managerRetiredByStop) return;
    this._managerRetiredByStop = { ticking: !!am._timer };
  }

  /** Stop the transport and report it. One place, so stop() and closeUrgent() cannot disagree. */
  async _stopTransport() {
    const transport = this._transport ?? this._node?.transport;
    try { await transport?.stop?.(); }
    catch (e) {
      // ANY rejection is a failed close, whatever was thrown (a sub may reject
      // with null). The text is for the report; the verdict does not read it.
      const text = (e && typeof e.message === 'string' && e.message) ? e.message : `transport stop rejected with ${e === undefined ? 'undefined' : String(e)}`;
      return { closed: false, closeError: text };
    }
    // A transport that says its closure is incomplete has not closed, even if
    // this stop() call returned.
    if (transport?.closureIncomplete === true) return { closed: false, closeError: 'transport closure incomplete' };
    return { closed: true };
  }

  /**
   * Everything stop() does EXCEPT the transport. Internal to teardown: urgent
   * close calls this and then stops the transport itself so it can carry the
   * result in its own report. Not an option of stop(): a caller that could ask
   * stop() to keep the transport could recreate the open-transport failure
   * (Aster d1fb2fad).
   */
  async _stopCore() {
    if (!this._started) return;
    this._clearGracePending();
    this._settleWalksPending();
    if (this._engineListenerUnsub) {
      this._engineListenerUnsub();
      this._engineListenerUnsub = null;
    }
    if (this._onPeerBoundUnsub) {
      this._onPeerBoundUnsub();
      this._onPeerBoundUnsub = null;
    }
    if (this._onPeerListUnsub) {
      try { this._onPeerListUnsub(); } catch { /* swallow */ }
      this._onPeerListUnsub = null;
    }
    if (this._onPeerDiedUnsub) {
      this._onPeerDiedUnsub();
      this._onPeerDiedUnsub = null;
    }
    if (this._onNegotiationFailedUnsub) {          // row 13 (Aster 1816f5e6 R10/13-A)
      this._onNegotiationFailedUnsub();
      this._onNegotiationFailedUnsub = null;
    }
    this._haltLocalTimers();                                   // interval, one-shots, bridge return: the one shutdown
    // Retire the pub/sub machinery on the abrupt path too — a stopped peer
    // must not keep ticking, retrying pendings, or verifying roots (see the
    // matching teardown in leave() step 2c for the field incident).
    if (this._axonaManager) {
      // Remembered for start(): a manager this stop() retired is the one a
      // restart must bring back, ticking only if it was ticking (the sim/engine
      // path injects a manager it drives by hand, with no timer).
      this._noteManagerRetired();
      try { this._axonaManager.stop?.(); } catch { /* */ }
      try { this._axonaManager._pendingPub?.clear?.(); } catch { /* */ }
      try { this._axonaManager._durability?.clear?.(); } catch { /* */ }
      try { this._axonaManager._pendingKill?.clear?.(); } catch { /* */ }
      try { this._axonaManager._verifyInflight?.clear?.(); } catch { /* */ }
    }
    try { await this._flushDirtyToPersist(); } catch { /* ending */ }   // what the cleared debounce timer would have written
    this._started = false;
  }

  /**
   * Bootstrap into the Axona mesh.
   *
   *   await peer.join()           — start standalone; wait for inbound
   *                                 connections.
   *   await peer.join(sponsorId)  — open a channel to a known sponsor
   *                                 (66-char hex node ID) and seed
   *                                 the synaptome from it.
   *
   * Pre-conditions: peer.start() has been called.  If a transport was
   * passed to the constructor, the transport is brought up here
   * (transport.start) and admission is established with the sponsor
   * (transport.openConnection).  The sponsor must already be reachable
   * via the transport — for the web transport that means the bridge's
   * signaling has delivered the sponsor's meshId binding; for the sim
   * transport, the sponsor must be registered in the same SimNetwork.
   *
   * Resolves once the synaptome has been seeded (best-effort) or
   * immediately if no sponsor was given.  Throws if the transport
   * can't reach the sponsor.
   *
   * @param {string} [sponsor]  66-char hex node ID
   * @returns {Promise<void>}
   */
  async join(sponsor) {
    if (!this._started) {
      // The engine-event filter chain must be in place before we
      // start touching the synaptome — peer-joined events fired
      // during the bootstrap walk need to reach our listeners.
      await this.start();
    }

    // Bring up the transport if one was wired in.  Idempotent — the
    // sim and node/web transports all handle a second start() cleanly.
    if (this._transport && typeof this._transport.start === 'function') {
      try { await this._transport.start(this._nodeIdHex()); }
      catch (cause) {
        throw new (await import('../errors.js')).TransportError(
          'TRANSPORT_NOT_STARTED',
          `AxonaPeer.join: transport.start failed (${cause.message})`,
          { cause });
      }
    }

    // No sponsor → standalone bring-up. Even so, if a transport is present it
    // may already be bridge-connected (peers seeded via inbound adoption), so
    // proactively self-integrate rather than sitting at the passive-adoption
    // churn floor — otherwise a no-sponsor join() never runs the
    // findKClosest(self) discovery below and self-roots its topics as SINGLETON
    // roots in a sparse region (the cross-region pub/sub loss). _selfIntegrate
    // no-ops instantly when there is nothing to integrate against (no transport
    // or an empty neighbourhood), so a genuine standalone peer still returns at
    // once. Best-effort; a failure just means slower ambient heal, never a
    // failed join.
    if (sponsor === undefined || sponsor === null) {
      try { await this._selfIntegrate(); } catch { /* best-effort; anneal still heals */ }
      return;
    }

    if (!isHexId(sponsor)) {
      throw new (await import('../errors.js')).TransportError(
        'TRANSPORT_NOT_STARTED',
        `AxonaPeer.join: sponsor must be 66-char hex, got ${typeof sponsor}`,
        { context: { sponsor } });
    }

    // Open a channel to the sponsor.  The transport's openConnection
    // returns false if the sponsor isn't reachable (not registered in
    // the SimNetwork, mesh signaling not delivered, etc).
    if (this._transport && typeof this._transport.openConnection === 'function') {
      const ok = await this._transport.openConnection(sponsor);
      if (!ok) {
        throw new (await import('../errors.js')).TransportError(
          'TRANSPORT_PEER_UNREACHABLE',
          `AxonaPeer.join: sponsor ${sponsor} not reachable`,
          { context: { sponsor } });
      }
    }

    // Seed the synaptome with the sponsor.  Without a real self-lookup
    // (which would need wiring through the engine), this is the minimum
    // viable bootstrap: one channel open, one synapse known.  Future
    // enhancement: walk K-closest via transport.send + the
    // find_closest_set RPC and stratified-fill from results.
    // join(sponsor) takes hex (user-facing API); _seedSynaptomeWithSponsor
    // is BigInt-only (kernel-internal).
    this._seedSynaptomeWithSponsor(fromHex(sponsor));

    // Self-integration (the "future enhancement" the seed comment named):
    // a sponsor-only join leaves us at the churn FLOOR — reachable only from
    // the sponsor, because reachability-to-us is a property of our NEIGHBOURS'
    // tables, and they don't know us yet. So discover our own neighbourhood
    // (findKClosest(ownId) — a read-only probe needing only our own id) and
    // open authenticated channels to it. The bind flow (onPeerBound on BOTH
    // ends) then makes those neighbours adopt us, so a greedy walk into our
    // region lands on us. Best-effort: a failure here just means slower heal,
    // never a failed join. Sim-validated: floor 7-27% → ~95-98% in one pass.
    try { await this._selfIntegrate(); } catch { /* best-effort; anneal still heals slowly */ }
  }

  /**
   * Self-integrate into the mesh: discover our own neighbourhood and open
   * authenticated channels to it so neighbours adopt us (reachability lives in
   * THEIR routing tables, not ours). Idempotent and re-runnable — call it on
   * join, and again after a disruption to re-home quickly. Never throws.
   *
   *   await peer.integrate()          // K = mesh K
   *   await peer.integrate({ K: 30 })
   *
   * @param {{K?: number, concurrency?: number}} [opts]
   * @returns {Promise<number>} channels opened to neighbours
   */
  async integrate(opts = {}) { return this._selfIntegrate(opts); }

  /**
   * Resolve when the mesh is ready for reliable pub/sub — i.e. this peer has
   * formed enough synapses that a routed subscribe/publish attaches to the topic
   * tree instead of stranding in a not-yet-formed mesh. Subscribing the instant
   * after join() (synaptome = just the bridge) is the dominant cause of slow
   * first delivery; `await peer.ready()` before your first sub/pub.
   *
   * Resolves as soon as EITHER:
   *   • synaptome.size >= minPeers (a healthy mesh formed), OR
   *   • the synaptome stopped growing for `stableMs` — so a small/relay-poor mesh
   *     converges to whatever is available (a 3-node mesh resolves at 2 synapses,
   *     never hangs waiting for an unreachable minPeers), OR
   *   • timeoutMs elapses (resolves `ready:false` so the caller can proceed or
   *     back off — never throws).
   *
   *   const { ready, peers } = await peer.ready();
   *   await peer.ready({ minPeers: 4, timeoutMs: 8000 });
   *
   * @param {{minPeers?:number, timeoutMs?:number, stableMs?:number, pollMs?:number}} [opts]
   * @returns {Promise<{ready:boolean, peers:number, ms:number, reason:'minPeers'|'stable'|'timeout'}>}
   */
  async ready({ minPeers = 4, timeoutMs = 10_000, stableMs = 1500, pollMs = 150, signal } = {}) {
    const t0 = Date.now();
    const size = () => this._node?.synaptome?.size ?? 0;
    let last = -1, stableSince = t0;
    for (;;) {
      const n = size();
      // 4.176.0 (Orion 3dbd1d7a, Aster 8190912f): a wait that is cancelled, or
      // whose peer has been closed under it, ENDS. Before, it kept polling a
      // closed peer on a REF'd timer for the whole timeoutMs.
      if (signal?.aborted) return { ready: false, peers: n, ms: Date.now() - t0, reason: 'aborted' };
      if (this._halted) return { ready: false, peers: n, ms: Date.now() - t0, reason: 'stopped' };
      if (n >= minPeers) return { ready: true, peers: n, ms: Date.now() - t0, reason: 'minPeers' };
      if (n !== last) { last = n; stableSince = Date.now(); }
      else if (n > 0 && Date.now() - stableSince >= stableMs) {
        return { ready: true, peers: n, ms: Date.now() - t0, reason: 'stable' };
      }
      if (Date.now() - t0 >= timeoutMs) {
        return { ready: n > 0, peers: n, ms: Date.now() - t0, reason: 'timeout' };
      }
      // One poll's sleep. An abort ends it NOW and clears its timer, so nothing
      // of this wait is scheduled once it has been cancelled.
      await new Promise((wake) => {
        let timer = null;
        const done = () => { if (timer !== null) { clearTimeout(timer); timer = null; } signal?.removeEventListener?.('abort', done); wake(); };
        timer = setTimeout(done, pollMs);
        signal?.addEventListener?.('abort', done, { once: true });
      });
    }
  }

  async _selfIntegrate({ K = this._domain?._k ?? 20, concurrency = 8 } = {}) {
    const node = this._node;
    if (!node?.alive || !node.transport || typeof node.transport.openConnection !== 'function') return 0;
    const selfId = node.id;
    let closest;
    try { closest = await this.findKClosest(selfId, K); }
    catch { return 0; }
    if (!Array.isArray(closest) || closest.length === 0) return 0;

    // Targets: discovered neighbours we aren't already connected to (skip self).
    // Row 10 (Hold-and-Fill v0.7 "Marks"): a dial site consults ELIGIBILITY,
    // not membership; a marked neighbour whose refill is not due is skipped.
    const t = node.transport;
    const stats = { targets: 0, ineligible: 0, ineligibleAfterOpen: 0, guardRefused: 0, opened: 0, relayed: 0, relayUnavailable: 0, relayDeferred: 0, guarded: false };
    this._selfIntegrateLast = stats;
    const targets = [];
    for (const id of closest) {
      if (typeof id !== 'bigint' || id === selfId) continue;
      if (typeof t.isConnected === 'function' && t.isConnected(id)) continue;
      if (!this._isEligibleCandidate(id)) { stats.ineligible++; continue; }
      targets.push(id);
    }
    stats.targets = targets.length;

    // Row 11 (Hold-and-Fill v0.5/v0.15, axona-docs e4809d2): the transport keys
    // its bindings by BigInt. Until this change the id went out as a HEX
    // STRING, which never matched, so on the web transport this method could
    // not open even to a bound neighbour and opened nothing; the sim transport
    // normalises hex, which is why the smoke never saw it. The BigInt is
    // passed now. `openConnection` is bound-only: `false` means "no binding",
    // and the only way to reach a stranger is the relayed-signaling dial,
    // `connectViaRelay`. That fallback is GATED: it exists only when the
    // attempt guard is installed (the launcher arms it with the fill), each
    // dial passes `allow`, and CONSUME runs at issue (row 10). Without the
    // guard this is the bound-only dial it always was, with the key fixed.
    // The token discipline (end at bind, cancel or deadline) is row 8's.
    const guard = this._attemptGuard ?? null;
    stats.guarded = !!guard;
    guard?.sweep?.();   // row 8: fail-safe deadline before asking allow
    const dial = async (id) => {
      // R11-1 (Aster d787d245): eligibility is re-read at the dial itself,
      // not only when the target list was built; a later batch can start
      // after a loss has marked its target.
      if (this._halted) return false;                         // 4.176.0: a peer closed while the lookup or an earlier batch ran opens nothing
      if (!this._isEligibleCandidate(id)) { stats.ineligible++; return false; }
      let k;
      if (guard) {
        if (!guard.allow(id)) { stats.guardRefused++; return false; }
        k = guard.begin(id);
      }
      let opened = false;
      try { opened = (await t.openConnection(id)) !== false; }
      catch { opened = false; }
      if (opened) { stats.opened++; guard?.end(id, true, Date.now(), k); return true; }
      // R11-1: the open was awaited, a loss callback may have marked this
      // identity meanwhile, and openConnection's false is not only "no
      // binding" (disappearance, failed/closed state, its 15 s timeout).
      // Eligibility is re-read at the effect boundary: a newly ineligible
      // target gets no CONSUME and no relay dial. Row 8: nothing went out,
      // so the token is RELEASED, not ended — no attempt is counted.
      if (!this._isEligibleCandidate(id)) { stats.ineligibleAfterOpen++; guard?.release?.(id, k); return false; }
      if (guard && typeof t.connectViaRelay === 'function') {
        let r = false;
        try { r = t.connectViaRelay(toHex(id)); } catch { r = false; }
        // Row 12 (R12-2): `null` is a capacity refusal at the allocation
        // boundary — nothing started, so the token is RELEASED (no attempt
        // counted) and nothing is consumed; the next pass may dial again.
        if (r === null) { guard.release?.(id, k); stats.relayDeferred++; return false; }
        const issued = r !== false && r != null; const inc = (typeof r === 'string') ? r : null;
        // Row 10: CONSUME at ISSUE, only for a dial that went out, in the same synchronous step.
        if (issued) { try { node._deadPeers?.consume?.(id); } catch { /* bookkeeping only */ } }
        // Row 8: an issued relay dial keeps its token until bind, deadline or
        // the sweep, correlated with the channel it started; one that could
        // not be issued ends it here as a failure.
        if (issued) { guard.attach?.(id, k, inc); stats.relayed++; return false; }
        stats.relayUnavailable++;
      }
      guard?.end(id, false, Date.now(), k);
      return false;
    };
    for (let i = 0; i < targets.length; i += concurrency) {
      await Promise.allSettled(targets.slice(i, i + concurrency).map(dial));
    }
    this._emitLog?.('info', 'self-integrate', { ...stats });
    return stats.opened;
  }

  // ── Synaptome maintenance (Synaptome-Maintenance-v0.1) ─────────────────
  // Continuously refill the K_NEAR XOR-nearest "successor" quota — the cheap,
  // local repair that keeps greedy routing's last-mile descent complete through
  // churn (sim-validated: near-stratum erodes without it, delivery drifts down).
  // Candidates route through `_considerCandidate` → B-3 first-party verification
  // + budgeted openConnection, so a forged "near" id can NEVER poison the table
  // (eclipse-safe). Bounded per tick; a no-op once the quota is full. Long-range
  // / per-stratum "finger" coverage WAS the anneal path (`_tryAnneal`, removed
  // by Hold-and-Fill row 6 because it pruned below cap and replaced nothing);
  // under Hold-and-Fill it is the fill (row 12) that supplies the other bands,
  // and both are needed (sim: near-only holds occupancy but delivery still
  // collapses when long-range is starved).
  //
  // OPT-IN via the `synaptomeMaintain` constructor option (default off → inert).
  // v1 uses `findKClosest` as the authoritative nearest source (local-first,
  // probe-bounded); a pure 2-hop-neighbourhood source — cheaper, the sims show it
  // suffices — is a documented follow-up optimization.
  async _maintainSynaptome() {
    const cfg = this._maintainCfg;
    const node = this._node;
    if (!cfg || this._maintainInflight || !node?.alive || this._halted) return 0;
    if (typeof node.transport?.openConnection !== 'function') return 0;
    this._maintainInflight = true;
    try {
      const self = node.id;
      // ── Row 7 (Hold-and-Fill v0.15, axona-docs e4809d2): RECONCILE FIRST.
      // Every identity the transport holds BOUND that is not in the table is
      // offered to admit(), with zero new dial. Until this change the tick
      // treated a bound peer as "connected" (isConn below) and skipped it, so
      // a channel that bound but was never admitted — the gate's refused
      // candidate after its grace, a bind whose seed threw, a peer that
      // bound while the table was at cap — stayed bound and out of the
      // table for the life of the channel, and no tick ever took it. The
      // offer is the existing admit path (_seedSynaptomeWithSponsor: the
      // gate when armed, the legacy below-cap seed otherwise): admitted →
      // in the table; refused → stays BOUND and charged, and with the gate
      // armed its grace timer starts (case 2). GATED with the tick itself.
      this._reconcileBound();   // admissions are read from this._reconcileLast; the return below counts DIALS only
      // 4.132.0: the reverse of the reconcile. Bound-not-in-table was offered above;
      // in-table-with-no-channel is counted here and, after N ticks, dies. Needs no
      // dial, so it too runs above the search backoff. OFF by default.
      this._sweepNoChannel();
      // Slice 3: deficit backoff (opt-in, rides the attempt guard). A pass that
      // attempted nothing backs the next SEARCH off exponentially — an empty
      // deficit is usually an unpopulated band, and searching cannot fill it.
      // Any attempt, or any verified presence record, resets the backoff.
      // Row 7 successor (Aster 4287a1ff R7-1): the backoff gates the search and
      // dial phase ONLY. The reconcile above needs no dial and runs on every
      // tick the flag allows; reconciliation does not reset the search budget.
      if (this._deficitBackoff && !this._deficitBackoff.allow()) return 0;
      // ── Row 12 (Hold-and-Fill v0.15, Rule 2): the FILL. The target is cap,
      // not kNear; candidates come through the cache; each dial reserves a
      // pending slot and a channel token first. Armed only with the guard and
      // the gate present — the launcher's refusal, made in the kernel too, so
      // maintenance without the guard (the 2026-06-29 storm) cannot fill.
      // Not armed: the legacy near-quota refill below, unchanged.
      if (this._fillArmed()) return await this._fillTick(self);
      if (!this._fillDisarmedLogged) {
        this._fillDisarmedLogged = true;
        this._emitLog?.('warn', 'fill-disarmed', { guard: !!this._attemptGuard, gate: !!this._gateCfg });
      }
      let nearest;
      // Request kNear+1: findKClosest(self, …) returns self as the closest entry,
      // so without the +1 we'd only ever fill kNear-1 successors.
      try { nearest = await this.findKClosest(self, cfg.kNear + 1); }
      catch { return 0; }
      if (!Array.isArray(nearest)) return 0;
      const isConn = (id) => node.synaptome?.has(id)
        || (typeof node.transport?.isConnected === 'function' && node.transport.isConnected(id));
      const deficit = [];
      for (const id of nearest) {
        if (typeof id !== 'bigint' || id === self) continue;
        if (!isConn(id)) deficit.push(id);
        if (deficit.length >= cfg.maxPerTick) break;
      }
      let attempted = 0;
      for (const id of deficit) {
        attempted++;
        try { await this._considerCandidate(id, 'maintain'); } catch { /* verified-connect is best-effort */ }
      }
      if (attempted) {
        this._emitLog?.('info', 'synaptome-refill', { near: cfg.kNear, attempted });
      }
      if (this._deficitBackoff) {
        if (attempted === 0) this._deficitBackoff.onEmpty();
        else this._deficitBackoff.reset();
      }
      return attempted;
    } finally { this._maintainInflight = false; }
  }

  // ── Row 12 (Hold-and-Fill v0.15, axona-docs e4809d2): the FILL ──────────
  // Rule 2: while peer(ADMITTED) < cap, discover and dial; stop at cap or when
  // the fill stalls, and report which. Tick order after the reconcile and the
  // search-backoff gate: NEIGHBOURS (find_closest_set and lookahead responses,
  // and the tick's own near search, into the candidate cache bounded by
  // K_cache) → DIRECTORY (the bridge sample, when the node holds one; asked on
  // the re-contact timer) → DIAL (up to maxPerTick candidates leave the cache;
  // each reserves a pending slot — the guard's in-flight count under P_pending
  // — and a channel token — the transport's ledger predicate — before the
  // first frame; a dial that cannot reserve is deferred IN PLACE and counted
  // dial-deferred). Conditional liveness as v0.1: the tick reports
  // `fill-stalled` with the condition it can tell (SUPPLY: nothing nominated;
  // RENDEZVOUS: the directory it holds did not answer; FAIR RETRY: every
  // candidate is on its backoff schedule), `fill-unknown` when it cannot, and
  // infers nothing from one timeout: MUTUAL CAPACITY and AWAKE are not the
  // dialer's to tell. Nomination consumes nothing; the attempt is consumed at
  // the dial (row 10, inside _considerCandidate).

  /** The fill runs only with the guard and the gate present (the arming rule). */
  /**
   * Bootstrap Sample Dial: take a bridge peer-list as received by the row-12
   * handler on a node whose fill is NOT armed. Connection handles are not
   * ids and are ignored; only lowercase 66-hex strings are read. The newest
   * offer REPLACES what is left of the previous one. At most
   * BOOTSTRAP_SAMPLE_MAX ids are kept.
   * @param {unknown[]} peers
   */
  _bootstrapSampleOffer(peers) {
    if (!this._bootSampleOn) return;
    const node = this._node;
    if (!node?.synaptome) return;
    const st = this._bootSampleStats;
    const now = Date.now();
    const next = new Map();
    let offered = 0;
    for (const p of peers) {
      if (typeof p !== 'string' || !BOOTSTRAP_HEX66.test(p)) continue;
      offered++;
      if (next.size >= BOOTSTRAP_SAMPLE_MAX) continue;
      let big = null;
      try { big = fromHex(p); } catch { big = null; }
      if (typeof big !== 'bigint' || big === node.id || node.synaptome.has(big) || this._isBoundPeer(big)) continue;
      if (!next.has(big)) next.set(big, { at: now, tries: 0 });
    }
    if (offered === 0) return;                       // a list with no ids leaves an earlier offer alone
    st.offers++; st.offered += offered; st.kept += next.size;
    this._bootSample = next;
    this._emitLog?.('info', 'bootstrap-sample', { offered, kept: next.size });
    this._bootstrapSampleDrain();
  }

  /**
   * Dial what is left of the offer. Runs when an offer arrives and when a
   * peer binds. With no bound peer there is nothing to relay a dial through
   * and the pass waits. Each id is dialed at most BOOTSTRAP_SAMPLE_TRIES
   * times and the whole offer expires BOOTSTRAP_SAMPLE_TTL_MS after it came.
   */
  async _bootstrapSampleDrain() {
    if (this._bootSampleDraining || !this._bootSample.size) return;
    this._bootSampleDraining = true;
    const st = this._bootSampleStats;
    try {
      const node = this._node;
      const t = node?.transport;
      const sample = this._bootSample;
      for (const [id, rec] of [...sample.entries()]) {
        if (this._bootSample !== sample) break;                                            // a newer offer replaced this one
        if (Date.now() - rec.at > BOOTSTRAP_SAMPLE_TTL_MS) { sample.delete(id); st.expired++; continue; }
        if (!node?.synaptome || node.synaptome.has(id) || this._isBoundPeer(id)) { sample.delete(id); st.skipped++; continue; }
        if (!this._isEligibleCandidate(id)) { sample.delete(id); st.skipped++; continue; }
        let anyBound = false;
        try { anyBound = typeof t?.boundPeers === 'function' && t.boundPeers().length > 0; } catch { anyBound = false; }
        if (!anyBound) break;                                                              // no path yet; the next bind runs this again
        rec.tries++;
        let out = 'failed';
        try { out = await this._considerCandidate(id, 'bootstrap'); } catch { out = 'failed'; }
        if (out === 'held' || out === 'added') { sample.delete(id); st.dialed++; }
        else if (out === 'bound') { sample.delete(id); st.bound++; }
        else if (out === 'deferred' || out === 'deferred-deficit') { rec.tries--; break; }  // capacity: nothing went out, try at the next bind
        else if (rec.tries >= BOOTSTRAP_SAMPLE_TRIES) { sample.delete(id); st.failed++; }
        // 'failed' or 'skip' below the try bound: the id stays for the next bind
      }
    } finally { this._bootSampleDraining = false; }
  }

  _fillArmed() {
    return !!(this._maintainCfg && this._attemptGuard && this._gateCfg);
  }

  /** Is `id` bound on the transport right now (held already; never a candidate)? */
  _isBoundPeer(id) {
    const t = this._node?.transport;
    if (typeof t?.boundPeers !== 'function') return false;
    try { return t.boundPeers().some(p => p === id); } catch { return false; }
  }

  /**
   * `nominate(id, src)`: refuse at K_cache, refuse an ineligible identity
   * (a mark whose schedule has not come due, or an unmarked identity under a
   * full state), ignore self, the held and the already nominated. Nothing is
   * consumed. Inert unless the fill is armed, so flag-off builds no cache.
   * @returns {boolean} true when `id` entered the cache on this call
   */
  _nominateCandidate(id, src) {
    if (!this._fillArmed()) return false;
    const node = this._node;
    if (typeof id !== 'bigint' || !node?.synaptome || id === node.id) return false;
    // G6: a BOUND peer is never a candidate — unless its channel is class I,
    // in which case the "dial" is a promotion and it may be nominated.
    if (node.synaptome.has(id) || (this._isBoundPeer(id) && this._classOf(id) !== 'I')) return false;
    if (this._fillCache.has(id)) return false;                      // dup: no-op
    if (!this._isEligibleCandidate(id)) { this._fillStats.nominateIneligible++; return false; }
    // P2 (Orion 94ad7c46 note 3): 'pex' entries hold at most K_cache/2 of the
    // cache; a new one past that bound evicts the OLDEST pex entry, so four
    // sources' samples cannot fill the cache and refuse near and band below.
    if (src === 'pex') {
      const pexCap = Math.max(1, Math.floor(this._maintainCfg.kCache / 2));
      let n = 0, oldest = null;
      for (const [k, r] of this._fillCache) if (r.src === 'pex') { n++; if (!oldest || r.at < oldest.r.at) oldest = { k, r }; }
      if (n >= pexCap && oldest) { this._fillCache.delete(oldest.k); this._pexStats.evicted++; }
    }
    if (this._fillCache.size >= this._maintainCfg.kCache) {
      // 4.162.0: a full cache makes room by dropping the OLDEST candidate that
      // has EXHAUSTED its attempts. Before, exhausted candidates were kept for
      // ever and a cache of them refused every new nominee (west: 14026
      // refusals, 3 of 50 admitted). A candidate still on its schedule is
      // never evicted; with none exhausted the refusal stands.
      let victim = null;
      const g = this._attemptGuard;
      if (g && typeof g.expiredOf === 'function') {
        for (const [k, r] of this._fillCache) if (g.expiredOf(k) && !g.inflightOf?.(k) && (!victim || r.at < victim.r.at)) victim = { k, r };
      }
      if (!victim) { this._fillStats.nominateRefusedFull++; return false; }
      this._fillCache.delete(victim.k);
      this._fillStats.evictedExhausted = (this._fillStats.evictedExhausted ?? 0) + 1;
    }
    this._fillCache.set(id, { src, at: Date.now() });
    this._fillStats.nominated++;
    return true;
  }

  /**
   * R2-I1 (Aster 2e8142a5): the fill's live AVAILABILITY — admissions the
   * table can still take net of attempts already in flight, read at the
   * moment of asking. `excludeOwn` is set by a dial that has already begun
   * its own token, so that token is not counted against itself.
   */
  _fillAvailability(excludeOwn = false) {
    const node = this._node; const guard = this._attemptGuard;
    if (!node?.synaptome) return 0;
    const cap = this._fillCap();
    const inflight = guard ? guard.inflightCount() - (excludeOwn ? 1 : 0) : 0;
    return (cap - node.synaptome.size) - Math.max(0, inflight);
  }

  // ── 4.163.0: the periodic bridge return (Bridge-Return v0.4, item 5) ──────

  /** Armed: configured, with an address to dial, on a transport that can run a return session. */
  _bridgeReturnArmed() {
    return !!this._brCfg && !!this._brPlan && (this._brPlan.seeds.length > 0 || this._brPlan.firstBridgeUrl != null)
      && typeof this._node?.transport?.bridgeReturn === 'function';
  }
  /**
   * THE FILL'S CEILING (5.6). A return needs two outbound channels: the
   * bridge's own handle and one exploratory name. Both are class-M
   * reservations and M + I may not pass H, so a fill that runs to M leaves
   * no slot for either. Armed, the fill stops `reserve` short of M. The two
   * slots it leaves are INSIDE M: nothing is ever dialled past the cap, and
   * the admission gate still decides against M itself.
   */
  _fillCap() {
    const cap = this._capM();
    return this._bridgeReturnArmed() ? Math.max(1, cap - this._brCfg.reserve) : cap;
  }
  /** Is `id` the exploratory candidate of the trial now running? */
  _isReturnCandidate(id) { const tr = this._brTrial; return !!tr && !tr.done && tr.cand === id; }

  /** Arm the next tick on the lattice. One timer; a tick is never replayed. */
  _brSchedule() {
    if (this._brStopped || this._brTimer || !this._bridgeReturnArmed()) return;
    const c = this._brCfg; const now = c.now();
    if (this._brOrigin === null) this._brOrigin = now;
    if (this._brPhase === null) this._brPhase = c.phaseMs !== null ? c.phaseMs % c.periodMs : drawPhase(c.periodMs, c.rnd);
    const at = nextTickAt({ originMs: this._brOrigin, phaseMs: this._brPhase, periodMs: c.periodMs, now });
    this._brTimer = setTimeout(() => {
      this._brTimer = null;
      this._bridgeReturnTick().catch(() => { /* a return that throws is a return that did not happen */ }).finally(() => this._brSchedule());
    }, Math.max(0, at - now));
    if (typeof this._brTimer?.unref === 'function') this._brTimer.unref();
  }

  /**
   * 4.171.0 THE EARLY RETURN. Until now a node that lost its bridge waited for
   * its next tick on the lattice, up to a whole period (20 min): after a bridge
   * restart the bridge held one or two mesh channels for minutes and a newcomer
   * at that door met nobody (production 2026-12-10 00:06Z, west reader blind).
   *
   * Now the loss of a bridge this node held draws ONE extra return, at a delay
   * drawn uniformly from [minMs, minMs + spreadMs). The draw is the stagger:
   * every node that loses the same bridge at the same moment draws its own
   * delay, so a fleet comes back spread over the window, never together.
   * minMs gives a restarting bridge time to come back up before anyone calls.
   *
   * Bounds, so a bridge that flaps cannot turn this into a storm:
   *   - one pending early return per node; a second loss while one waits joins it;
   *   - at most one per cooldownMs, counted from the draw;
   *   - none when the node's next regular tick comes before the drawn delay;
   *     that tick is the return.
   * The return itself is the ordinary one: the pick puts the lost bridge first
   * (4.167.0), the session bound and the trial are unchanged.
   */
  _brIsBridgeId(id) {
    if (typeof id !== 'bigint') return false;
    if ((id >> 256n) === 0xffn) return true;                       // the SYSTEM region holds bridges and nothing else
    if (this._brStanding.has(id)) return true;
    for (const v of this._brUrlId.values()) if (v === id) return true;
    try { const b = this._node?.transport?.bridgeNodeIdBig; if (b != null && asId(b) === id) return true; } catch { /* no first bridge */ }
    return false;
  }
  _brOnBridgeLost(dead) {
    if (this._brStopped || !this._bridgeReturnArmed()) return null;
    const c = this._brCfg; const e = c.early;
    if (!e || !this._brIsBridgeId(dead)) return null;
    const st = this._brEarlyStats; const now = c.now();
    st.lost++;
    if (this._brEarlyTimer) { st.coalesced++; return 'coalesced'; }
    if (this._brEarlyLast !== null && now - this._brEarlyLast < e.cooldownMs) { st.cooledDown++; return 'cooled-down'; }
    const delay = e.minMs + Math.floor(c.rnd() * e.spreadMs);
    if (this._brOrigin !== null && this._brPhase !== null) {
      const next = nextTickAt({ originMs: this._brOrigin, phaseMs: this._brPhase, periodMs: c.periodMs, now });
      if (next - now <= delay) { st.regularSooner++; return 'regular-sooner'; }
    }
    this._brEarlyLast = now; st.scheduled++;
    this._emitLog?.('info', 'bridge-return-early', { bridge: toHex(dead).slice(0, 10), delayMs: delay });
    this._brEarlyTimer = setTimeout(() => {
      this._brEarlyTimer = null;
      if (this._brStopped) return;
      st.ran++;
      this._bridgeReturnTick().catch(() => { /* a return that throws is a return that did not happen */ });
    }, delay);
    if (typeof this._brEarlyTimer?.unref === 'function') this._brEarlyTimer.unref();
    return delay;
  }

  /**
   * ONE return: the pick, then at most the first bridge, inside one session
   * bound; then the trial of one sampled name. Returns the outcome it was
   * counted under, or null when it did not run.
   */
  async _bridgeReturnTick() {
    if (this._brStopped || !this._bridgeReturnArmed()) return null;
    const c = this._brCfg; const S = this._brStats; const t = this._node.transport;
    if (this._brRunning) { S.skippedOverlap++; return null; }
    this._brRunning = true;
    try {
      const t0 = c.now();
      const order = this._brPlan.pick(t0, c.rnd, { held: (u) => this._brHoldsUrl(u) });   // 4.167.0: a lost bridge first
      if (order.length === 0) { S.end('no-address'); this._emitLog?.('info', 'bridge-return', { outcome: 'no-address' }); return 'no-address'; }
      let res = null, url = null;
      for (let i = 0; i < order.length; i++) {
        const left = c.sessionMs - (c.now() - t0);
        if (i > 0 && left < 250) break;                               // no time left for the fallback
        // The pick may not spend the whole bound when a fallback waits behind it.
        const budget = (i === 0 && order.length > 1) ? Math.ceil(left * 0.6) : left;
        url = order[i];
        S.attempt(url, { fallback: i > 0 });
        let r = null;
        try { r = await t.bridgeReturn({ url, timeoutMs: budget }); } catch { r = null; }
        const o = r?.outcome;
        if (o === 'bound' || o === 'already-held' || o === 'hello') { S.hello(url); this._brPlan.recordSuccess(url); res = r; break; }
        if (o === 'overlap' || o === 'stopped') break;                 // not the address's failure
        S.timeout(url);
        this._brPlan.recordFailure(url, c.now());
      }
      if (!res) { S.end('no-hello'); this._emitLog?.('info', 'bridge-return', { outcome: 'no-hello', tried: order.length }); return 'no-hello'; }
      return await this._brTrialRun(res, url);
    } finally { this._brRunning = false; }
  }

  /**
   * 4.167.0: does this node hold the bridge at `url` now? The first bridge is
   * known by the transport's id for it; any other by the id it answered with
   * at an earlier return. An address never dialled is not held.
   */
  _brHoldsUrl(url) {
    const node = this._node; let id = this._brUrlId.get(url) ?? null;
    if (id === null && url === this._brPlan?.firstBridgeUrl) { try { const b = node.transport?.bridgeNodeIdBig; id = (b != null) ? asId(b) : null; } catch { id = null; } }
    return id !== null && node.synaptome.has(id);
  }

  /**
   * The trial of ONE exploratory name (5.6). The candidate is dialled past
   * the fill's ceiling, into a reserved slot, with its offer carried by the
   * bridge that named it. When it binds it is HELD, not admitted: no
   * incumbent is touched. `decide` rules; the default releases.
   */
  async _brTrialRun(res, url) {
    const c = this._brCfg; const S = this._brStats; const node = this._node; const t = node.transport;
    const bridgeId = typeof res.bridgeId === 'bigint' ? res.bridgeId : null;
    const trial = { url, bridgeId, opened: res.outcome === 'bound', cand: null, done: false, onBound: null };
    if (bridgeId !== null) this._brUrlId.set(url, bridgeId);   // 4.167.0: which bridge answers at this address
    this._brTrial = trial;
    const finish = (outcome) => {
      trial.done = true;
      if (trial.cand !== null) this._brVia.delete(toHex(trial.cand).toLowerCase());
      // The channel to the bridge was opened for this return. 4.166.0: a
      // KEEPER of this bridge keeps it as a standing peer, so the bridge
      // always holds meshed nodes and can carry an offer into the mesh; every
      // other node gives it back, as before. A channel this node already held
      // is not touched. A keeper whose bridge is no longer in its table (the
      // channel died inside the trial) keeps nothing.
      let kept = false;
      if (trial.opened && bridgeId !== null) {
        // 4.167.0: a return with no name to try ends in the same step its
        // channel binds, before the bridge's table entry is written. The
        // channel is what is kept; the entry follows. (4.166.0 asked for the
        // entry and gave the bridge back in 4 of 11 first returns on testnet.)
        const up = (b) => { try { return node.synaptome.has(b) || t.isConnected?.(b) === true; } catch { return node.synaptome.has(b); } };
        for (const b of [...this._brStanding]) if (!up(b)) this._brStanding.delete(b);   // a bridge that left
        if (keepsBridge(node.id, bridgeId, c.keepOneIn) && up(bridgeId)) { this._brStanding.add(bridgeId); kept = true; }
        else this._brRelease(bridgeId);
      }
      if (this._brTrial === trial) this._brTrial = null;
      S.end(outcome);
      this._emitLog?.('info', 'bridge-return', { outcome, url, session: res.outcome, sample: Array.isArray(res.sample) ? res.sample.length : 0, cand: trial.cand !== null ? toHex(trial.cand).slice(0, 10) : null, kept });
      return outcome;
    };
    let bridgeUp = false;
    try { bridgeUp = bridgeId !== null && typeof t.isConnected === 'function' && t.isConnected(bridgeId) === true; } catch { bridgeUp = false; }
    if (!bridgeUp) return finish('hello');                               // no channel to carry an introduction
    let bound = []; try { bound = t.boundPeers?.() ?? []; } catch { bound = []; }
    const isHeld = (hex) => { try { const b = fromHex(hex); return node.synaptome.has(b) || bound.some((x) => x === b); } catch { return true; } };
    // ONE NAME AT A TIME, in the bridge's order, up to maxCandidates, inside
    // one bound. A bridge's registry names relays that left up to a day ago;
    // a dial to one fails in well under a second (no path, or the offer is
    // not sent), and the next name is tried. Only one candidate is ever in
    // the reserved slot. The bound is shared: three dead names do not make
    // three windows.
    const deadline = Date.now() + c.trialBindMs;
    const waitFor = (p) => { let timer = null; return Promise.race([p, new Promise((resolve) => { timer = setTimeout(() => resolve(false), Math.max(0, deadline - Date.now())); if (typeof timer?.unref === 'function') timer.unref(); })]).finally(() => clearTimeout(timer)); };
    const tried = new Set();
    let dialled = 0, didBind = false, cand = null;
    for (let i = 0; i < c.maxCandidates && !didBind && !this._brStopped && Date.now() < deadline; i++) {
      const candHex = chooseExploratory(res.sample, { self: toHex(node.id), isHeld: (h) => tried.has(h) || isHeld(h), recent: this._brRecent, now: c.now(), rnd: c.rnd, prefer: 'first' });
      if (candHex === null) break;
      tried.add(candHex);
      this._brRecent.add(candHex, c.now());
      cand = fromHex(candHex);
      trial.cand = cand;
      this._brVia.set(candHex, { via: bridgeId, exp: deadline });
      const boundP = new Promise((resolve) => { trial.onBound = resolve; });
      let dial = 'skip';
      try { dial = await this._considerCandidate(cand, 'bridge-return'); } catch { dial = 'failed'; }
      if (dial !== 'held' && dial !== 'bound') { this._brVia.delete(candHex); continue; }   // nothing went out for this name
      dialled++;
      if ((await waitFor(boundP)) === true) { didBind = true; break; }
      this._brVia.delete(candHex);
    }
    if (!didBind || this._brStopped) {
      if (dialled === 0) return finish('hello');
      // Nothing bound. The channel to the bridge is held to the end of the
      // bound all the same: while it is up the bridge can introduce this
      // node to its own side, and that is half of what a return is for.
      if (!this._brStopped) await waitFor(new Promise((resolve) => { trial.onBound = () => resolve(false); }));
      return finish('usable-sample');
    }
    // THE VERDICT. An introduction is a reason to try a peer; it is never
    // by itself a reason to retire one. So:
    //   * a FREE slot: the candidate is kept. Nobody is retired, so no
    //     evidence of added reach is owed, and this is the edge that joins
    //     two halves when the table has room (the fill stops two short);
    //   * no free slot: only `decide` (the reach trial) may rule a swap.
    //     Without one the candidate is released and every incumbent stays.
    let verdict = 'release', freeSlot = false;
    // With the admission gate armed the gate says whether a slot is free; a
    // relay without the gate has the plain rule, a table below its cap.
    try {
      if (this._gateCfg) { const d = this.gatePreflight(cand); freeSlot = d?.admit === true && d.how !== 'gate-swap'; }
      else freeSlot = node.synaptome.size < this._capM();
    } catch { freeSlot = false; }
    if (freeSlot) verdict = 'promote';
    else if (c.decide) { try { verdict = await c.decide({ cand, bridgeId, peer: this }); } catch { verdict = 'release'; } }
    trial.done = true;                                                    // the hold ends; from here the gate rules as for any peer
    if (verdict === 'promote') {
      // The ordinary admission path for a bound peer, now that the hold is
      // over: the gate when it is armed, the legacy insert when it is not. No
      // await sits between the free-slot read above and this commit, so a
      // free-slot verdict cannot turn into a swap here.
      try { this._seedSynaptomeWithSponsor(cand); } catch { /* not admitted */ }
      if (node.synaptome.has(cand)) return finish('promoted');
    }
    this._brRelease(cand);
    return finish('released');
  }

  /**
   * Give back a channel a return opened: the bridge's, or a candidate that
   * was not promoted. ELECTIVE, so the policy is asked first (Close-Class):
   * a peer that took on a duty while the trial ran is kept.
   */
  _brRelease(id) {
    let ok = false; try { ok = this.mayRetire(id).ok === true; } catch { ok = false; }
    if (!ok) { this._emitLog?.('info', 'bridge-return-release-blocked', { peer: toHex(id).slice(0, 10) }); return false; }
    // The table entry goes with the channel, as at the gate's swap: a member
    // with no channel is a dead hop every lookup would have to step around.
    const node = this._node;
    node?.synaptome?.delete(id);
    node?.connections?.delete(id);
    try { const p = node?.transport?.closeConnection?.(id); p?.catch?.(() => { /* best-effort */ }); } catch { /* closing */ }
    return true;
  }

  /** What the return has done, for health dumps and fences. */
  bridgeReturnStatus() {
    if (!this._brCfg) return null;
    const now = this._brCfg.now();
    return { armed: this._bridgeReturnArmed(), running: this._brRunning, reserve: this._brCfg.reserve, periodMs: this._brCfg.periodMs, phaseMs: this._brPhase,
             keepOneIn: this._brCfg.keepOneIn, standing: [...this._brStanding].filter((b) => this._node.synaptome.has(b)).length,
             fillCap: this._fillCap(), plan: this._brPlan.snapshot(now), stats: this._brStats.snapshot(), recent: this._brRecent.size,
             early: this._brCfg.early ? { ...this._brCfg.early, pending: this._brEarlyTimer !== null, ...this._brEarlyStats } : null };
  }

  // ── TWO POOLS (axona-docs ca52384): the profile, the M cap, the classes ──

  /** G4: the two-pool profile the transport is armed with, or null (not armed). */
  _poolProfile() {
    const t = this._node?.transport;
    if (typeof t?.poolProfile !== 'function') return null;
    try { const p = t.poolProfile(); return (p && p.armed === true) ? p : null; } catch { return null; }
  }
  /**
   * G4: THE ONE M CAP. The engine's `_maxSynaptome` where an engine or the
   * bridge's arming set it, else the profile's M, else the domain's
   * MAX_SYNAPTOME. A profile that disagrees with an engine-set cap is an
   * inconsistency, refused loudly (one source for each number, v0.3 §2).
   */
  _capM() {
    const node = this._node;
    const p = this._poolProfile();
    const engineCap = node?._maxSynaptome;
    if (p && engineCap != null && Number.isFinite(engineCap) && engineCap !== p.M) {
      throw new TypeError(`AxonaPeer: pool profile M (${p.M}) !== node._maxSynaptome (${engineCap}) — one cap, one source`);
    }
    return engineCap ?? p?.M ?? this._domain.MAX_SYNAPTOME;
  }
  /** G1: the class the transport reserved `id`'s channel in: 'M' | 'I' | null. */
  _classOf(id) {
    const t = this._node?.transport;
    if (typeof t?.classOf !== 'function') return null;
    try { return t.classOf(id) ?? null; } catch { return null; }
  }
  /** G6: PROMOTION_PENDING ids whose window has not ended; expired ones are dropped as deficits. */
  _promotionPendingIds(now = Date.now()) {
    const out = new Set();
    for (const [id, until] of this._promotionPending) {
      if (now > until) { this._promotionPending.delete(id); this._poolStats.promotionExpired++; this._emitLog?.('info', 'promotion-expired', { peer: toHex(id) }); continue; }
      out.add(id);
    }
    return out;
  }
  /**
   * G6: PROMOTE an INCOMING bound peer into the managed table. One
   * transaction: the gate decides (room in M, or a victim that passes
   * mayRetire and the surviving-coverage rule), the ledger moves the channel's
   * class, the table takes the entry. While it runs the identity is
   * PROMOTION_PENDING. Ends in exactly one of: promoted; deficit (M full or
   * duty-saturated — the channel stays I, nothing closes); or a lawful
   * refusal of the reclass by the ledger (counted as a deficit too).
   * @returns {boolean} true when the peer entered the table as M
   */
  _promote(sponsor) {
    const node = this._node; const t = node?.transport;
    const p = this._poolProfile();
    const until = Date.now() + (p?.promoteMs ?? 30_000);
    this._promotionPending.set(sponsor, until);
    try {
      const d = this._gateDecision(sponsor);
      if (!d.admit) {
        this._poolStats.promotionDeficit++;
        this._emitLog?.('info', 'promotion-deficit', { peer: toHex(sponsor), why: d.why, duty: d.duty ?? null });
        return false;
      }
      const ask = (opts) => { let rc = { ok: true, deferred: false }; if (typeof t?.reclass === 'function') { try { rc = t.reclass(sponsor, 'M', opts) ?? rc; } catch (err) { rc = { ok: false, deferred: false, why: `threw:${err?.message}` }; } } return rc; };
      if (d.how !== 'gate-swap') {
        // Room in M: the reclass is asked BEFORE the table commits, so a
        // refused reclass leaves the table untouched.
        const rc = ask({});
        if (rc.ok === false) {
          this._poolStats.promotionDeficit++;
          this._emitLog?.('info', 'promotion-deficit', { peer: toHex(sponsor), why: rc.why ?? 'reclass-refused' });
          return false;
        }
        const ok = this._gateCommit(sponsor, d);
        if (ok) { this._poolStats.promoted++; this._emitLog?.('info', 'promoted', { peer: toHex(sponsor), how: d.how, victim: null }); }
        return ok;
      }
      // A LAWFUL REPLACEMENT at M full (Aster b583c31c P2): M is full BY the
      // victim, so a reclass asked first can only refuse. The commit runs
      // first — the victim leaves the table and its close is issued — and
      // the reclass is asked as a CAPACITY TRANSFER naming the victim: the
      // ledger moves the class now if M has room, or DEFERS the move to the
      // victim's confirmed close and applies it there. Nothing is charged
      // twice: the victim keeps its M charge until the transport confirms,
      // and the sponsor stays charged as I until the transfer lands.
      const victim = d.victimKey;
      const ok = this._gateCommit(sponsor, d);
      if (!ok) { this._poolStats.promotionDeficit++; return false; }
      const victimBig = (typeof victim === 'bigint') ? victim : (isHexId(victim) ? fromHex(victim) : null);
      const rc = ask({ after: victimBig });
      if (rc.ok === true) {
        this._poolStats.promoted++;
        this._emitLog?.('info', 'promoted', { peer: toHex(sponsor), how: d.how, victim: toHex(victimBig) });
      } else if (rc.deferred === true) {
        this._poolStats.promoted++; this._poolStats.transfersDeferred++;
        this._emitLog?.('info', 'promotion-transfer-deferred', { peer: toHex(sponsor), victim: toHex(victimBig) });
      } else {
        // The table holds the entry and the ledger refused the move with no
        // close to wait for: an inconsistency, counted and logged, never
        // hidden. (A victim whose channel carries no class — armed mid-life —
        // is the case that reaches here.)
        this._poolStats.promotionInconsistent++;
        this._emitLog?.('warn', 'promotion-reclass-refused-after-commit', { peer: toHex(sponsor), victim: toHex(victimBig), why: rc.why ?? null });
      }
      return true;
    } finally {
      this._promotionPending.delete(sponsor);
    }
  }
  /**
   * G3: THE USABLE SET — one iterator for every selector and for the degree
   * health reports. M entries are the table's; I entries are the transport's
   * bound peers whose channel is class I and that are not in the table.
   * Every entry is deduplicated by id and filtered the same way: not dead,
   * transport-connected, not on the walk's path. SUSPECT (the transport
   * says stale) is filtered for I always, and for M only when the pools
   * are armed — an unarmed node routes exactly as 4.113.0 did.
   * @param {{ exclude?: Set<bigint>|null }} [opts]
   * @returns {Array<{ id: bigint, cls: 'M'|'I', syn: object|null }>}
   */
  _usablePeers({ exclude = null } = {}) {
    const node = this._node; const out = [];
    if (!node?.synaptome) return out;
    const t = node.transport;
    const connOk = (typeof t?.isConnected === 'function') ? t.isConnected.bind(t) : null;
    const dead = node._deadPeers;
    const armed = this._poolProfile() !== null;
    const seen = new Set();
    const usable = (id, filterStale) => {
      if (id === node.id || seen.has(id)) return false;
      if (exclude && exclude.has(id)) return false;
      if (dead && dead.has(id)) return false;
      if (connOk && !connOk(id)) return false;
      if (filterStale && this._isStalePeer(id)) return false;
      return true;
    };
    for (const syn of node.synaptome.values()) {
      const id = syn.peerId;
      if (typeof id !== 'bigint') continue;
      if (!usable(id, armed)) { seen.add(id); continue; }
      seen.add(id); out.push({ id, cls: 'M', syn });
    }
    if (typeof t?.classOf === 'function' && typeof t?.boundPeers === 'function') {
      let bound = [];
      try { bound = t.boundPeers() ?? []; } catch { bound = []; }
      for (const id of bound) {
        if (typeof id !== 'bigint' || seen.has(id) || node.synaptome.has(id)) continue;
        if (this._classOf(id) !== 'I') continue;
        if (!usable(id, true)) { seen.add(id); continue; }
        seen.add(id); out.push({ id, cls: 'I', syn: null });
      }
    }
    return out;
  }
  /**
   * G6, the legacy table inserts (packet inventory A9: _addByVitality and
   * _evictAndReplace). On the web transport their openConnection is
   * BOUND-ONLY — it builds no PeerConnection, so no allocation can happen
   * there; the channel already exists and is charged in its class. What CAN
   * happen is a TABLE entry for a channel of class I without a reclass, so
   * the table and the ledger would disagree. Armed, an I-class channel must
   * be reclassed to M before the entry lands; a refused reclass is a
   * promotion deficit and the entry does not land. Unarmed: always allowed.
   */
  _legacyInsertAllowed(id, source) {
    if (this._poolProfile() === null || this._classOf(id) !== 'I') return true;
    const t = this._node?.transport;
    let rc = { ok: false, why: 'no-reclass' };
    if (typeof t?.reclass === 'function') { try { rc = t.reclass(id, 'M') ?? rc; } catch (err) { rc = { ok: false, why: `threw:${err?.message}` }; } }
    if (rc.ok === false) {
      this._poolStats.promotionDeficit++;
      this._emitLog?.('info', 'promotion-deficit', { peer: toHex(id), why: rc.why ?? 'reclass-refused', source });
      return false;
    }
    this._poolStats.promoted++;
    this._emitLog?.('info', 'promoted', { peer: toHex(id), how: source });
    return true;
  }
  /** G3: degree as the selectors see it, for health(). */
  _degreeReport() {
    const node = this._node; const p = this._poolProfile();
    let I = 0;
    const t = node?.transport;
    if (typeof t?.classOf === 'function' && typeof t?.boundPeers === 'function') {
      try { for (const id of t.boundPeers() ?? []) if (!node.synaptome?.has(id) && this._classOf(id) === 'I') I++; } catch { /* best-effort */ }
    }
    let usable = null;
    try { usable = this._usablePeers().length; } catch { usable = null; }
    return {
      armed: p !== null,
      profile: p ? { M: p.M, I: p.I, H: p.H, serveFloor: p.serveFloor, promoteMs: p.promoteMs } : null,
      M: node?.synaptome?.size ?? 0, I, usable,
      promotionPending: this._promotionPendingIds().size,
      ...this._poolStats,
    };
  }

  /** The channel-token half of the reservation: may the transport allocate an outbound channel now? */
  _transportMayDial() {
    const t = this._node?.transport;
    if (typeof t?.mayDial !== 'function') return true;              // no ledger (the sim): nothing to reserve against
    try { return t.mayDial() !== false; } catch { return true; }
  }

  /**
   * DIRECTORY: the kernel side of *Discovery across cohorts* — the re-contact
   * timer. While below cap, every T drawn in [T/2, 3T/2] the node asks the
   * transport to re-contact the bridge for introductions; the sample that
   * comes back arrives through onPeerList and is nominated. The bridge's
   * registry, sample and re-contact admission are the bridge release's.
   * @returns {{held: boolean, asked: boolean, ok: boolean|null}}
   */
  _fillDirectoryStep() {
    const t = this._node?.transport;
    const d = this._fillDirectory;
    if (typeof t?.requestPeerIntroductions !== 'function') return { held: false, asked: false, state: 'none' };
    const now = Date.now();
    if (now < this._fillDirectoryNextAt) return { held: true, asked: false, state: d.state };
    let sent = false;
    try { sent = t.requestPeerIntroductions() !== false; } catch { sent = false; }
    this._fillStats.directoryRequests++;
    if (!sent) this._fillStats.directoryUnavailable++;
    // R12-3: sendability is recorded as 'sent', never as an answer; the
    // answer is recorded by the onPeerList handler when a peer-list arrives.
    d.state = sent ? 'sent' : 'unavailable'; d.askedAt = now;
    const T = this._maintainCfg.directoryMs;
    const nextInMs = Math.round(T * (0.5 + Math.random()));          // U[T/2, 3T/2]
    this._fillDirectoryNextAt = now + nextInMs;
    this._emitLog?.('info', 'fill-directory', { sent, nextInMs });
    return { held: true, asked: true, state: d.state };
  }

  // ── P2 / P3 (Mesh Partition Self-Heal v0.2, axona-docs 87a608a) ────────
  _pexOn() { return this._domain?.PEER_EXCHANGE === true && this._fillArmed(); }
  _noPathOn() { return this._domain?.NO_PATH_DEFER === true; }

  /**
   * P2 asker: when T_pex is due, ask ONE bound usable channel — unasked first,
   * then the one asked longest ago — for a sample of its usable set, and
   * nominate the ids as 'pex'. One ask per tick at most; the ask rides the
   * existing channel (no lookup, no bridge, no root). Nothing is dialed here:
   * the dial phase takes the nominations under its own budget.
   * @returns {Promise<{asked:boolean, state:string, peer?:string, offered?:number, nominated?:number}>}
   */
  async _peerExchangeStep() {
    if (!this._pexOn()) return { asked: false, state: 'off' };
    const cfg = this._maintainCfg; const now = Date.now();
    if (now < this._pexNextAt) return { asked: false, state: 'held' };
    const usable = this._usablePeers();
    const live = new Set(usable.map((e) => e.id));
    for (const k of this._pexAskedAt.keys()) if (!live.has(k)) this._pexAskedAt.delete(k);   // bounded by degree
    for (const [k, at] of this._pexIncapable) if (!live.has(k) || now - at >= (cfg.pexIncapableMs ?? 600000)) this._pexIncapable.delete(k);
    const capable = usable.filter((e) => !this._pexIncapable.has(e.id));
    if (capable.length === 0) { this._pexStats.noChannel++; return { asked: false, state: usable.length ? 'no-capable-channel' : 'no-channel' }; }
    this._pexNextAt = now + cfg.pexMs;
    // 4.127.0: up to three picks in one tick, so a channel that predates the
    // frame ("no handler") costs a skip, not a whole T_pex.
    let pick = null, reply = null, t0 = now;
    for (let tries = 0; tries < 3; tries++) {
      pick = null; let pickAt = Infinity;
      for (const e of capable) { if (this._pexIncapable.has(e.id)) continue; const at = this._pexAskedAt.get(e.id) ?? -Infinity; if (at < pickAt) { pick = e; pickAt = at; } }
      if (!pick) { this._pexStats.noChannel++; return { asked: tries > 0, state: 'no-capable-channel' }; }
      this._pexAskedAt.set(pick.id, Date.now());
      this._pexStats.asks++;
      t0 = Date.now();
      try { reply = await this._node.transport.send(pick.id, 'peer_exchange', { n: cfg.pexSample }); break; }
      catch (err) {
        const msg = String(err?.message || err);
        if (/no handler/i.test(msg)) {
          this._pexIncapable.set(pick.id, Date.now()); this._pexStats.incapable++;
          this._emitLog?.('info', 'peer-exchange', { peer: toHex(pick.id).slice(0, 12), cls: pick.cls, ok: false, incapable: true, ms: Date.now() - t0 });
          reply = null; continue;                                   // ask the next capable channel in this tick
        }
        this._pexStats.askFailed++;
        this._emitLog?.('info', 'peer-exchange', { peer: toHex(pick.id).slice(0, 12), cls: pick.cls, ok: false, err: msg.slice(0, 60), ms: Date.now() - t0 });
        return { asked: true, state: 'failed', peer: toHex(pick.id).slice(0, 12) };
      }
    }
    if (reply === null) return { asked: true, state: 'no-capable-channel' };
    const raw = Array.isArray(reply?.ids) ? reply.ids.slice(0, cfg.pexSample) : [];
    let nominated = 0, invalid = 0;
    const evictedBefore = this._pexStats.evicted;
    for (const v of raw) {
      let big = null;
      try { big = asId(v); } catch { big = null; }
      if (big == null || big === pick.id) { invalid++; continue; }
      if (this._nominateCandidate(big, 'pex')) nominated++;
    }
    this._pexStats.offered += raw.length; this._pexStats.nominated += nominated; this._pexStats.invalid += invalid;
    const out = { asked: true, state: reply?.off ? 'peer-off' : reply?.refused ? 'refused' : 'answered', peer: toHex(pick.id).slice(0, 12), offered: raw.length, nominated };
    this._emitLog?.('info', 'peer-exchange', { ...out, cls: pick.cls, invalid, evicted: this._pexStats.evicted - evictedBefore, ms: Date.now() - t0 });
    return out;
  }

  /**
   * P3: the kernel's relay sink learned that an OFFER it took ownership of
   * could not be delivered — confirmed, not timed out. Abort the owning
   * negotiation now (its attempt only), release the guard token without a
   * count, write no loss mark, and return the candidate to the cache under a
   * PATH cooldown (jittered noPathMs, on the cache entry, never in DeadPeers).
   * Answers are left alone: the offerer's own deadline governs that side.
   */
  _onNoPath(toBig, toHexId, signal, why) {
    // 4.163.0: an offer to the bridge return's candidate that found no path
    // ends that name's turn at once; the trial tries the next one.
    if (signal?.kind === 'sdp-offer' && this._isReturnCandidate(toBig)) { try { this._brTrial.onBound?.(false); } catch { /* trial ended */ } }
    if (!this._noPathOn()) return;
    if (!signal || signal.kind !== 'sdp-offer') { if (signal?.kind === 'sdp-answer') this._noPathStats.answersSkipped++; return; }
    const t = this._node?.transport;
    let aborted = false;
    try { aborted = typeof t?.abortNegotiation === 'function' && t.abortNegotiation(toHexId, signal.attempt ?? null, 'no-path') === true; } catch { aborted = false; }
    let released = false;
    try { released = this._attemptGuard?.release?.(toBig) === true; } catch { released = false; }
    this._noPathStats.deferred++; if (aborted) this._noPathStats.aborted++;
    const src = this._heldSrc.get(toBig) ?? null; this._heldSrc.delete(toBig);
    let requeued = false, cooldownMs = null;
    const cfg = this._maintainCfg;
    // 4.127.0: the cooldown is the guard's PATH backoff — doubling per
    // consecutive non-delivery, honoured by every dial site through allow() —
    // and the cache entry carries the same instant for the fill's own report.
    const base = cfg?.noPathMs ?? 30000, maxMs = cfg?.noPathMaxMs ?? 600000;
    if (this._attemptGuard) cooldownMs = this._attemptGuard.deferPath(toBig, Date.now(), { baseMs: base, maxMs });
    else cooldownMs = Math.round(base * (0.5 + Math.random()));
    if (this._fillArmed() && cfg) {
      const cache = this._fillCache;
      const have = cache.get(toBig);
      if (have) { have.noPathUntil = Date.now() + cooldownMs; requeued = true; }
      else if (cache.size >= cfg.kCache) { this._noPathStats.requeueRefused++; }
      else { cache.set(toBig, { src: src ?? 'near', at: Date.now(), noPathUntil: Date.now() + cooldownMs }); requeued = true; }
      if (requeued) this._noPathStats.requeued++;
    }
    this._emitLog?.('info', 'relay-signal-no-path', { to: String(toHexId).slice(0, 12), why, attempt: signal.attempt ?? null, aborted, released, requeued, src, cooldownMs, noPath: this._attemptGuard?.noPathOf?.(toBig) ?? null });
  }

  /** P2 counters for health(). */
  pexStats() {
    const on = this._pexOn();
    return { on, nextInMs: on ? Math.max(0, this._pexNextAt - Date.now()) : null, channelsAsked: this._pexAskedAt.size, ...this._pexStats };
  }
  /** P3 counters for health(). */
  noPathStats() { return { on: this._noPathOn(), held: this._heldSrc.size, ...this._noPathStats }; }

  /** Report the tick's liveness state when it changes; never on every tick. */
  _fillReport(rep) {
    this._fillLast = rep;
    if (rep.state === this._fillState) return;
    this._fillState = rep.state;
    if (rep.state.startsWith('fill-stalled:')) {
      this._emitLog?.('warn', 'fill-stalled', { condition: rep.state.slice('fill-stalled:'.length), cap: rep.cap, admitted: rep.admitted, cache: rep.cache });
    } else if (rep.state === 'fill-unknown') {
      this._emitLog?.('warn', 'fill-unknown', { cap: rep.cap, admitted: rep.admitted, cache: rep.cache, refused: rep.refused });
    } else {
      this._emitLog?.('info', 'fill-state', { state: rep.state, cap: rep.cap, admitted: rep.admitted });
    }
  }

  /**
   * The fill tick proper (after the reconcile and the backoff gate).
   * @returns {Promise<number>} dial attempts this tick (the tick's return unit)
   */
  async _fillTick(self) {
    const cfg = this._maintainCfg; const node = this._node; const guard = this._attemptGuard;
    const st = this._fillStats; st.ticks++;
    // R12-1 (Aster a2106a2a): the guard's fail-safe sweep runs at the TICK's
    // own boundary, before the capacity check below, so attempts whose
    // terminal signal never came are ended here even when every pending
    // slot is held by one — the only other sweep sits inside the dial, which
    // a full pending set never reaches. Incarnation-fenced completion is
    // unchanged: the sweep ends by age, a late signal for a swept token is
    // ignored by the guard as before.
    try { guard.sweep?.(); } catch { /* bookkeeping only */ }
    const cap = this._fillCap();   // 4.163.0: the fill stops short of M by the return's reserve
    const admitted = node.synaptome.size;
    const inflight = guard.inflightCount();
    // INTEGRATION (the Rule 2 pin; Aster 2e8142a5 R2-I1): dialing past the
    // deficit binds peers the gate then refuses at cap and closes after
    // grace, which is churn Rule 2 forbids ("stop at cap"). The AVAILABILITY
    // that bounds a dial is cap − admitted − attempts in flight, and it is
    // read LIVE at each issue (this._fillAvailability), never from a
    // snapshot: the near search and every bound-only open are awaited, and
    // admissions land during them. The per-tick attempt bound (R12-4) is a
    // separate predicate. `budget` here is the tick's starting picture, for
    // the report only.
    const budget = Math.max(0, Math.min(cfg.maxPerTick, (cap - admitted) - inflight));
    const rep = { cap, admitted, deficit: cap - admitted, inflight, budget, availStop: false, near: 0, directory: null, pex: null, cache: this._fillCache.size, dialed: 0, cancelled: 0, deferred: 0, deferredAt: null, refused: 0, ineligible: 0, cooling: 0, state: null };
    if (rep.deficit <= 0) {                                          // Rule 2: stop at cap
      rep.state = 'at-cap';
      // Perimeter v0.1 §5–§6: improve an occupied near slot. One bounded near
      // search; at most one dial, and only for a candidate the gate predicts
      // it will admit by displacement (strictly closer than the kNear-th held).
      rep.improve = await this._nearImproveStep(self);
      this._fillReport(rep);
      if (this._deficitBackoff) this._deficitBackoff.reset();
      return rep.improve.dialed;
    }
    // 2. NEIGHBOURS — the tick's own near search; its probes' responses nominate
    //    inside findKClosest, and the nearest band is nominated here.
    let nearest = [];
    try { nearest = await this.findKClosest(self, cfg.kNear + 1); } catch { nearest = []; }
    if (Array.isArray(nearest)) for (const id of nearest) { if (this._nominateCandidate(id, 'near')) rep.near++; }
    // 2b. BANDS (Perimeter v0.1 §5, v0.3 §F): one probe per tick toward the
    //     sparsest band inside the held span, so near discovery can never
    //     starve the crossing edges. The probe's answers nominate as 'band'.
    rep.band = await this._bandDiscoveryStep(self);
    // 3. DIRECTORY
    rep.directory = this._fillDirectoryStep();
    // 3b. EXCHANGE (P2): one ask on one bound channel when T_pex is due.
    rep.pex = await this._peerExchangeStep();
    // 4. DIAL — nearest-first out of the cache, each under the reservation.
    //    The PREFLIGHT here (pending slots, the ledger's predicate) is a
    //    capacity observation; the reservation that holds is made at the
    //    allocation boundary itself, inside the dial: a dial the transport
    //    answers "capacity refused" comes back 'deferred' with its token
    //    released and nothing consumed, and the candidate stays nominated
    //    (R12-2). Either refusal stops the dial phase for this tick.
    const cache = this._fillCache;
    // v0.3 §F: alternate the class served first, tick by tick — near-first on
    // even ticks, band-first on odd — so neither class starves and an unused
    // share is borrowed by the other. Within a class, nearest-first as before.
    const bandFirst = (st.ticks % 2) === 1;
    const ordered = [...cache.entries()].sort(([a, ra], [b, rb]) => {
      if (bandFirst) { const ba = ra.src === 'band' ? 0 : 1, bb = rb.src === 'band' ? 0 : 1; if (ba !== bb) return ba - bb; }
      return ((a ^ self) < (b ^ self) ? -1 : 1);
    }).map(([id]) => id);
    for (const id of ordered) {
      // R12-4 (Aster 3fac1dce): the per-tick budget bounds ATTEMPTS MADE —
      // dials out AND cancels — not dials alone, or a run of cancellations
      // (relay false, relay throw) would drain the cache in one tick past
      // maxPerTick. Deferrals and skips cost nothing against it.
      if (rep.dialed + rep.cancelled >= cfg.maxPerTick) break;
      // R2-I1: availability read LIVE before each dial — admissions during
      // the awaited search or an earlier dial's open have already landed.
      if (this._fillAvailability() <= 0) { rep.availStop = true; break; }
      if (node.synaptome.has(id) || this._isBoundPeer(id)) { cache.delete(id); continue; }   // held meanwhile
      if (!this._isEligibleCandidate(id)) { cache.delete(id); rep.ineligible++; continue; }   // marked meanwhile
      // P3: a candidate on its PATH cooldown stays nominated and is not dialed
      // until the cooldown ends — the cooldown lives here, never in DeadPeers.
      const noPathUntil = cache.get(id)?.noPathUntil;
      if (noPathUntil != null && Date.now() < noPathUntil) { rep.cooling++; this._noPathStats.cooling++; continue; }
      const pending = guard.inflightCount();
      if (pending >= cfg.pPending || !this._transportMayDial()) {
        // Case 45 at the preflight: NOMINATED stays, attempts and token
        // unchanged, counted dial-deferred, and the dial phase stops here.
        rep.deferred++; rep.deferredAt = 'preflight'; st.dialDeferred++;
        this._emitLog?.('info', 'dial-deferred', { at: 'preflight', pending, pPending: cfg.pPending, channel: this._transportMayDial() });
        break;
      }
      if (!guard.allow(id)) { rep.refused++; continue; }            // FAIR RETRY: on its schedule, stays nominated
      let out = 'failed';
      try { out = await this._considerCandidate(id, 'fill'); } catch { out = 'failed'; }
      if (out === 'deferred' || out === 'deferred-deficit') {
        // Case 45 at the allocation boundary (capacity), or R2-I1 at the
        // issue boundary (no deficit left once the awaited open returned):
        // the dial released its token and consumed nothing; the candidate
        // stays nominated for a later tick.
        const at = out === 'deferred' ? 'issue' : 'deficit';
        rep.deferred++; rep.deferredAt = at; st.dialDeferred++;
        this._emitLog?.('info', 'dial-deferred', { at, pending: guard.inflightCount(), pPending: cfg.pPending, avail: this._fillAvailability() });
        if (at === 'deficit') rep.availStop = true;
        break;
      }
      // P3: remember the src a HELD dial carried, so confirmed non-delivery
      // can requeue the candidate as what it was (bounded by the pending slots).
      if (out === 'held' && this._noPathOn()) this._heldSrc.set(id, cache.get(id)?.src ?? 'near');
      cache.delete(id);
      if (out === 'held' || out === 'bound' || out === 'added') { rep.dialed++; st.dialed++; }
      else if (out === 'failed') rep.cancelled++;                    // nothing went out; the guard counted the cancel
      // 'skip': held or marked meanwhile, or the guard refused inside — dropped from the cache, nothing counted here
    }
    rep.cache = cache.size;
    const d = rep.directory;
    rep.avail = this._fillAvailability();
    if (rep.dialed > 0) rep.state = 'filling';
    else if (rep.availStop || rep.avail <= 0) rep.state = guard.inflightCount() > 0 ? 'pending' : 'at-cap';   // R2-I1: the deficit is covered (in flight) or gone (admitted meanwhile)
    else if (rep.deferred > 0) rep.state = 'deferred';
    else if (cache.size === 0) {
      // R12-3: an outage is reported only from a request that could not be
      // sent; silence after a sent request is 'unknown', never inferred.
      if (d.held && d.state === 'unavailable') rep.state = 'fill-stalled:rendezvous';
      else if (d.held && d.state === 'sent') rep.state = 'fill-unknown';
      else rep.state = 'fill-stalled:supply';
    }
    else if (rep.refused + rep.cooling > 0 && rep.refused + rep.cooling + rep.ineligible >= ordered.length) rep.state = 'fill-stalled:fair-retry';
    else rep.state = 'fill-unknown';
    if (rep.dialed || rep.deferred || rep.cancelled) this._emitLog?.('info', 'synaptome-fill', { ...rep, directory: d.held ? d.state : 'none' });
    this._fillReport(rep);
    if (this._deficitBackoff) {
      if (rep.dialed === 0 && rep.deferred === 0) this._deficitBackoff.onEmpty();
      else this._deficitBackoff.reset();
    }
    return rep.dialed + rep.cancelled;                               // attempts made (dials out + cancels); deferrals and skips are not attempts
  }

  /**
   * Perimeter v0.1 §5–§6: the near-improvement step, at cap. Searches the
   * kNear+1 nearest (the existing bounded iterative search), and dials at
   * most ONE candidate that is eligible, unheld, within the guard's schedule
   * and that the gate predicts it will admit by displacement. The dial then
   * binds, the reconcile offers it, and the gate swaps it in for the farthest
   * near peer that holds no other reason — make-before-break, since the
   * channel exists before the victim closes.
   * @returns {Promise<{searched:boolean, candidates:number, dialed:number, outcome:string|null}>}
   */
  async _nearImproveStep(self) {
    const cfg = this._maintainCfg; const node = this._node; const guard = this._attemptGuard;
    const out = { searched: false, candidates: 0, dialed: 0, outcome: null };
    if (!cfg || !guard || !this._gateCfg || !node?.synaptome) return out;
    let nearest = [];
    try { nearest = await this.findKClosest(self, cfg.kNear + 1); out.searched = true; } catch { return out; }
    if (!Array.isArray(nearest)) return out;
    for (const id of nearest) {
      if (typeof id !== 'bigint' || id === self || node.synaptome.has(id) || this._isBoundPeer(id)) continue;
      if (!this._isEligibleCandidate(id) || !this._improveAdmits(id)) continue;
      out.candidates++;
      if (guard.inflightCount() >= cfg.pPending || !this._transportMayDial() || !guard.allow(id)) continue;
      this._perimeterStats.improveDials++;
      let o = 'failed';
      try { o = await this._considerCandidate(id, 'near-improve'); } catch { o = 'failed'; }
      out.dialed = 1; out.outcome = o;
      this._emitLog?.('info', 'near-improve-dial', { outcome: o, candidates: out.candidates });
      break;                                                         // one improvement per tick
    }
    return out;
  }

  /**
   * Perimeter v0.1 §5 / v0.3 §F: the band-discovery step, below cap. Bands
   * are the gate's distance groups (clz264 >>> 2; higher = closer). Inside
   * the span this node already holds (from its farthest occupied band to the
   * nearest), the sparsest band with fewer than sparseFloor peers gets ONE
   * probe per tick: a find_closest_set toward an id in that band, whose
   * answers nominate as 'band'. A band probed within the last four ticks is
   * skipped, so an empty band is not asked every tick. Bands outside the
   * held span are not probed: at a region prefix the far bands are empty by
   * construction, and a probe cannot fill what has no population.
   * @returns {Promise<{band:number|null, probed:boolean, nominated:number}>}
   */
  async _bandDiscoveryStep(self) {
    const out = { band: null, probed: false, nominated: 0 };
    const node = this._node;
    if (!this._fillArmed() || !node?.synaptome) return out;
    const R = this._retentionMap();
    const groups = this._domain.STRATA_GROUPS;
    const occupied = [...R.counts.keys()];
    if (occupied.length === 0) return out;
    const lo = Math.min(...occupied);
    let pick = null, pickCount = Infinity;
    for (let g = lo; g < groups; g++) {
      const c = R.counts.get(g) ?? 0;
      if (c >= R.cfg.sparseFloor) continue;
      const last = this._bandProbeAt.get(g);
      if (last !== undefined && this._fillStats.ticks - last < 4) continue;
      if (c < pickCount) { pick = g; pickCount = c; }
    }
    if (pick === null) return out;
    out.band = pick;
    // A target in band `pick`: flip the bit whose leading-zero count lands in
    // [4·pick, 4·pick+3] (we use 4·pick+2), keep the rest of self. clz264 is
    // over 264 bits (66 hex digits), so bit 263 is the top.
    const bit = 263n - BigInt(4 * pick + 2);
    if (bit < 0n) return out;
    const target = self ^ (1n << bit);
    this._bandProbeAt.set(pick, this._fillStats.ticks);
    this._perimeterStats.bandProbes++;
    out.probed = true;
    let found = [];
    try { found = await this.findKClosest(target, 2); } catch { found = []; }
    if (Array.isArray(found)) {
      for (const id of found) {
        if (typeof id !== 'bigint' || id === self) continue;
        if (R.groupOf(id) !== pick) continue;                          // only a node IN the band fills the band
        if (this._nominateCandidate(id, 'band')) { out.nominated++; this._perimeterStats.bandNominated++; }
      }
    }
    if (out.probed) this._emitLog?.('info', 'band-probe', { band: pick, held: pickCount, nominated: out.nominated });
    return out;
  }

  /**
   * Row 7: the reconcile step of the fill tick. Offers every BOUND identity
   * that is not in the table to the admit path, dialing nothing. Returns the
   * counts; records them on this._reconcileLast and logs when anything was
   * offered. Idempotent: a refused identity is offered again next tick and
   * refused again until the table has room or its channel is lost.
   * @returns {{bound:number, offered:number, admitted:number, refused:number}}
   */
  _reconcileBound() {
    const node = this._node; const t = node?.transport;
    const out = { bound: 0, offered: 0, admitted: 0, refused: 0 };
    this._reconcileLast = out;
    if (!this._maintainCfg || !node?.synaptome || typeof t?.boundPeers !== 'function') return out;
    let bound = [];
    try { bound = t.boundPeers() ?? []; } catch { bound = []; }
    out.bound = bound.length;
    for (const id of bound) {
      if (typeof id !== 'bigint' || id === node.id || node.synaptome.has(id)) continue;
      out.offered++;
      try { this._seedSynaptomeWithSponsor(id); } catch { /* admit is best-effort; refusal is the normal case at cap */ }
      if (node.synaptome.has(id)) out.admitted++; else out.refused++;
    }
    if (out.offered) this._emitLog?.('info', 'synaptome-reconcile', { ...out });
    return out;
  }

  // Debounced trigger — coalesce a burst of near-neighbour losses into one pass.
  /**
   * THE DEATH BODY. Everything the kernel does when a peer is gone, in one
   * place, with two triggers: the transport's onPeerDied event, and the
   * no-channel sweep below raising a death the transport never delivered
   * (4.132.0; until then this body lived inline in the onPeerDied handler).
   * It asks no duty gate: a dead channel is not a voluntary close (Rule 1).
   * @param {bigint} dead
   * @param {string} [reason]
   * @returns {boolean} false when there is no node to act on
   */
  _peerDeath(dead, reason) {
    const node = this._node;
    if (!node) return false;
    node.synaptome?.delete(dead);
    node.incomingSynapses?.delete(dead);
    node.connections?.delete(dead);
    // Row 1 (Hold-and-Fill v0.5): the mark records WHY and WHEN. Row 10
    // (v0.7 "Marks"): this is the FAIL input of the mark automaton; a
    // first death writes the mark, a later one advances its schedule.
    // A table some other owner installed as a bare Set keeps its shape;
    // the reason then lives only in the log line below.
    const marks = (node._deadPeers ??= new DeadPeers());
    if (typeof marks.fail === 'function') marks.fail(dead, reason ?? 'unknown');
    else marks.add(dead);
    this._axonaManager?.pubsubPeerDied?.(toHex(dead));   // purge ghost root beacons
    // reason (4.76.3): the transport-level close cause, threaded through
    // mesh _retire → onPeerLost. Transports that do not supply one (sim,
    // pre-4.76.3) log 'unknown'. Makes eviction churn attributable.
    this._emitLog?.('info', 'peer-died-evicted', { peer: toHex(dead), reason: reason ?? 'unknown' });
    try { this._brOnBridgeLost(dead); } catch { /* the early return is best-effort; the period still runs */ }   // 4.171.0
    this._scheduleMaintain();   // a lost peer may have been a near-quota successor → refill
    return true;
  }

  /**
   * NO-CHANNEL SWEEP (4.132.0; council eb305550, shape corrected by Vega
   * 56751848). The table's invariant is "every synapse is a live channel",
   * and until this method only a death EVENT enforced it: a death the
   * composite swallowed, or a channel that ended without one, left the
   * member in the table for the life of the process, handed to every walk
   * and route that came near it (testnet bridge ff316c366644, 2026-11-10:
   * synaptome 17 with 0 connections and 0 open channels).
   *
   * What it is NOT. It is not the anneal and not a voluntary shed: it closes
   * no channel and asks no duty gate, because a member with no channel has
   * nothing to close. It does not delete a row itself: it RAISES THE MISSING
   * DEATH through _peerDeath, so the mark, the pub/sub purge and the refill
   * run exactly as for a death the transport reported.
   *
   * A member is swept only after `noChannelTicks` CONSECUTIVE maintain passes
   * on each of which the transport answered "not connected" AND no attempt to
   * it was in flight, AND only once (noChannelTicks - 1) x intervalMs has
   * elapsed since the first of those passes. The pass count alone is NOT a
   * time: _scheduleMaintain runs an extra pass 250 ms after every peer death,
   * so under a mass death N passes elapse inside seconds (testnet 2026-11-11:
   * four members swept 16-25 s after a kill with N = 3 and a 15 s interval).
   * 4.133.0 adds the elapsed floor so a channel briefly absent during churn
   * is not swept by pass count. Three reads reset the run and are never counted:
   *   - connected;
   *   - a negotiation in flight (the attempt guard's inflightOf);
   *   - isConnected THREW: that tick is "unknown", not "not connected".
   * OFF unless synaptomeMaintain.noChannelTicks is a positive integer.
   * @returns {{checked:number, noChannel:number, inflight:number, unknown:number, swept:number}}
   */
  _sweepNoChannel() {
    const out = { checked: 0, noChannel: 0, inflight: 0, unknown: 0, swept: 0 };
    this._noChannelLast = out;
    const n = this._maintainCfg?.noChannelTicks | 0;
    const node = this._node; const t = node?.transport;
    if (n <= 0 || !node?.synaptome || typeof t?.isConnected !== 'function') return out;
    const runs = (this._noChannelRuns ??= new Map());   // key -> { n: consecutive passes, since: ms of the first }
    const now = typeof this._noChannelClock === 'function' ? this._noChannelClock() : Date.now();
    const floorMs = (n - 1) * (this._maintainCfg.intervalMs | 0);
    const self = node.id;
    const due = [];
    for (const [key, syn] of node.synaptome) {
      if (typeof key !== 'bigint' || key === self) continue;   // a legacy hex key is unreadable here: never counted, never swept
      out.checked++;
      let connected;
      try { connected = t.isConnected(key) === true; }
      catch { out.unknown++; runs.delete(key); continue; }
      if (connected) { runs.delete(key); continue; }
      let inflight = false;
      try { inflight = !!this._attemptGuard?.inflightOf?.(key); } catch { inflight = true; }   // an unreadable guard is "unknown": do not count the tick
      if (inflight) { out.inflight++; runs.delete(key); continue; }
      out.noChannel++;
      const prev = runs.get(key);
      const run = (prev?.n ?? 0) + 1;
      const since = prev?.since ?? now;
      if (run >= n && (now - since) >= floorMs) due.push([key, run, syn?._addedBy ?? null, now - since]);
      else runs.set(key, { n: run, since });
    }
    for (const k of runs.keys()) if (!node.synaptome.has(k)) runs.delete(k);   // a member that left by another path takes its run with it
    for (const [key, run, addedBy, ms] of due) {
      runs.delete(key);
      this._emitLog?.('info', 'no-channel-swept', { peer: toHex(key), ticks: run, ms, addedBy });
      this._peerDeath(key, 'no-channel');
      out.swept++;
    }
    this._noChannelSwept = (this._noChannelSwept ?? 0) + out.swept;
    return out;
  }

  _scheduleMaintain() {
    if (!this._maintainCfg || this._maintainPending) return;
    this._maintainPending = true;
    if (this._halted) { this._maintainPending = false; return; }
    const t = this._maintainOnce = setTimeout(() => {
      this._maintainOnce = null;
      this._maintainPending = false;
      this._maintainSynaptome().catch(() => { /* best-effort */ });
    }, 250);
    if (t && typeof t.unref === 'function') t.unref();
  }

  /**
   * Leave the network gracefully.
   *
   *   await peer.leave()
   *   await peer.leave({ drain: true, notify: true, timeoutMs: 5000 })
   *
   * If `notify`, sends a `peer-leaving` notification to every peer in
   * the synaptome so they can drop us proactively (instead of waiting
   * for heartbeat timeouts).  If `drain`, waits up to `timeoutMs` ms
   * for in-flight publishes to settle before closing.  Closes the
   * transport last.  Stops event listeners.
   *
   * `hardDeadlineMs` is ONE deadline for the WIRE work: the drain, the cache
   * handoff, the step-down and the announcement together. When it has passed
   * nothing more is sent and the peer is fenced (not started). It is NOT a
   * bound on the local teardown that follows (persistence flush, transport
   * stop). leave() resolves when the transport has stopped.
   *
   * The report: `handoff` ('none' | 'completed' | 'partial-timeout' | 'failed' |
   * 'not-started'), `rolesAtStart`, `notifySent`, `hardDeadlineMs` (null when
   * none was given), `wireMs` (when the wire work ended), `closed` (the
   * transport's stop resolved), `elapsedMs` (when it did), and where they
   * apply `handoffError`, `closeError`, and `steppedDown` { stepped, rehomeSent }:
   * topics stepped down from, and REHOME messages SENT. A REHOME sent is an
   * attempt. Nothing here counts a reader that reattached.
   *
   * @param {{drain?: boolean, notify?: boolean, timeoutMs?: number, hardDeadlineMs?: number}} [opts]
   * @returns {Promise<object>}
   */
  async leave({ drain = true, notify = true, timeoutMs = 5000, hardDeadlineMs } = {}) {
    if (!this._started) return { handoff: 'not-started', rolesAtStart: 0, notifySent: false };
    // Environment-Gated Disconnect v0.2 (axona-docs fd0f9f0): an optional ONE
    // end-to-end deadline. Every step below draws on what is left of it, and
    // overrides the handoff's own 2 s floor. Absent, leave() runs as before.
    const startedAt = Date.now();
    const hardEnd = Number.isFinite(hardDeadlineMs) && hardDeadlineMs >= 0 ? startedAt + hardDeadlineMs : null;
    const left = () => (hardEnd === null ? Infinity : Math.max(0, hardEnd - Date.now()));
    const report = { handoff: 'none', rolesAtStart: this._axonaManager?.axonRoles?.size ?? 0, notifySent: false, hardDeadlineMs: hardEnd === null ? null : hardDeadlineMs };
    const selfId = this._nodeIdHex();
    // NOTE: deliberately REF'd (no unref). These sleeps are actively-awaited
    // steps of leave() itself — if they were unref'd and leave() is the
    // process's last activity, the event loop empties and Node exits MID-LEAVE
    // (caught by smoke_leave_teardown). They're bounded, so they can't hold
    // the process past their own resolution.
    const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
    const am = this._axonaManager;
    // v4.68.1: retire deferred refusal-closes before the drain — the pending
    // channels were refused admission, so closing them now cannot affect the
    // drain, and a timer surviving into teardown fires against a dead
    // transport (Aster review 1c11a94e finding 2). stop() repeats the call
    // harmlessly on an empty map.
    this._clearGracePending();
    this._settleWalksPending();
    // (0) A leaving node starts nothing new. Maintenance stops refilling a
    // table it is about to abandon and no bridge return dials out, before the
    // first await below. The drain, the handoff and the announcement use the
    // channels already open; none of them needs either.
    this._haltLocalTimers();

    // (1) drain FIRST, while the transport is still fully alive: wait for
    // in-flight publishes/kills to CONFIRM (the pendingPub implicit-ack
    // machinery), bounded by timeoutMs. Replaces the old fixed pause — which
    // was capped at 50ms (`Math.min(timeoutMs, 50)`), silently defeating the
    // caller's timeout — and drains on EVIDENCE, not time: the moment the
    // retry maps are empty we move on, so a confirmed publish leaves at once
    // and an unconfirmed one gets the full window it asked for. Field report
    // (alert-bot, 2026-07-10): publish→leave with unconfirmed pendings
    // previously required long app-side sleeps to behave.
    if (drain && timeoutMs > 0 && am && left() > 0) {
      const deadline = Date.now() + Math.min(timeoutMs, left());
      // Drain on EVIDENCE: while confirmations are still arriving (the pending
      // set is SHRINKING) keep waiting, up to the full window. But a non-root,
      // non-subscribed publisher never locally observes its own msgIds, so its
      // pending set only clears on the ~30-40s retry TTL — for that publisher
      // the set stalls immediately and waiting the full window is pure dead time
      // (field: alert-bot, ~90 topics published then leave, pinned leaveMs at
      // ~5040ms). So ALSO exit once the set stops shrinking for STALL_MS: no
      // progress means no confirmation is coming and the first sends have had
      // time to land. Any confirmation still in flight resets the stall clock,
      // so a genuinely-draining publisher is unaffected.
      const STALL_MS = 1500;
      // DRAIN ON DURABILITY, NOT LOCAL DELIVERY (Aster, council 2026-08-01).
      // _pendingPub is the DELIVERY leg: it clears when this node observes its
      // own message, which proves the ROOT holds it and nothing more. Leaving on
      // that alone is how an ephemeral publisher exited with history no one else
      // had. durabilityPending() is the obligation that actually matters here —
      // and its terminal states (verified/expired/cancelled) are all DONE, so an
      // undurable message does not stall the drain waiting for a verdict that is
      // never coming.
      const pending = () => (am.durabilityPending?.() ?? 0)
                          + (am._pendingKill?.size ?? 0);
      let prev = Infinity, lastProgressAt = Date.now();
      while (Date.now() < deadline) {
        const size = pending();
        if (size === 0) break;                                   // fully confirmed → leave at once
        if (size < prev) { prev = size; lastProgressAt = Date.now(); }   // progress → reset stall clock
        else if (Date.now() - lastProgressAt >= STALL_MS) break;  // no confirmations coming → stop waiting
        await sleep(100);
      }
    }

    // (2) graceful-leave cache handoff — and it MUST run BEFORE the
    // peer-leaving notify. The receiver's peer-leaving fast path (see
    // onNotification('peer-leaving')) deletes our synapse, drops the
    // connection record, AND hard-closes the channel — proactive sub-second
    // re-anchor, built for bridge restarts. Announcing first therefore
    // dismantles the very routes the handoff needs: within the 2 s notify
    // wait every remote closes its channel to us, our bound-peer set empties,
    // and each routed HANDOFF — finding no candidate strictly closer to the
    // heir — terminates AT SELF, where the targetId guard silently discards
    // it. Observed live (#362, burst-repro 2026-07-21): 173/173 leave
    // HANDOFFs boomeranged back to the leaver as self-deliveries, zero
    // reached any heir, zero acks, and every topic whose only copy rode the
    // handoff died — the alert-bot "published but never preserved"
    // deterministic loss. Mid-life the identical routed sends deliver
    // (probe-verified) — the failure is purely this ordering.
    // Data first, funeral announcement second.
    //
    // Push any topic we ROOT to its heir (next-closest live node) while the
    // transport is still fully alive, so the topic's history survives our
    // departure (since:'all' replay keeps working for subscribers that
    // re-home or join after we go). Best-effort and genuinely TIME-BOUNDED.
    try {
      // The bound SCALES WITH ROLE COUNT (floor = caller's timeoutMs, cap 60s).
      // A flat 5s covered the 25-root field case, but an in-region burst
      // publisher can legitimately hold 300+ roles — many of them SINGLETON
      // self-roots holding the network's ONLY copy (alert-bot field case:
      // ~50 topics past the flat cutoff died with the publisher on every run,
      // deterministically in handoff iteration order — the "9-13% of pubs
      // never preserved" loss). The handoff is parallelized, so the bound
      // remains a safety net; a departure carrying that much sole-copy
      // history is worth tens of seconds. pubsubLeaveHandoff itself hands
      // off singleton roots FIRST, so even a cut-off departure saves the
      // most vulnerable topics.
      const roleCount = this._axonaManager?.axonRoles?.size ?? 0;
      const handoffMs = Math.min(Math.max(timeoutMs, Math.min(60_000, 2_000 + 100 * roleCount)), left());
      if (roleCount > 0 && handoffMs > 0) {
        // Environment-Gated Disconnect (Aster fe176420): the losing timer is
        // cancelled, a handoff that THROWS is reported 'failed' and never
        // 'completed', and a handoff cut off by the bound is told to end.
        let ht = null;
        const bound = new Promise((fin) => { ht = setTimeout(() => fin('partial-timeout'), handoffMs); });
        const hm = this._axonaManager;
        try {
          report.handoff = await Promise.race([
            Promise.resolve().then(() => hm?.pubsubLeaveHandoff?.()).then(() => 'completed', (e) => { report.handoffError = String(e?.message || e); return 'failed'; }),
            bound,
          ]);
        } finally { clearTimeout(ht); }
        // Under a hard deadline the cut-off handoff is told to end now. Without
        // one it runs on, as before, until the manager stops at (2c).
        if (report.handoff === 'partial-timeout' && hm && hardEnd !== null) hm._leaveHandoffAbort = true;
      } else if (roleCount > 0) report.handoff = 'partial-timeout';
    } catch { /* best-effort */ }

    // (2a) a departing child tells its parent and its readers (Environment-
    // Gated Disconnect v0.2, "Kernel tightening"). After the handoff: bodies
    // first. Before the announcement below: it closes the channels these ride.
    // Synchronous sends, so it costs the deadline nothing.
    try { const sd = this._axonaManager?._leaveStepDown?.(); if (sd) report.steppedDown = sd; } catch { /* best-effort */ }

    // (2b) notify peers — AFTER the handoff (see (2) above): receivers
    // hard-close our channel on this signal, so anything still needing the
    // wire must already have happened. Parallel and time-bounded (the old
    // serial await chain paid one WAN round-trip per peer and delayed the
    // departure). Resolve the transport the same way the routing path does:
    // prefer the constructor-supplied transport, else node.transport. Hosts
    // like the bridge wire their transport onto node.transport (not the
    // constructor opt), so without this fallback leave() would silently
    // skip the announcement and receivers would only notice reactively.
    const announceVia = this._transport ?? this._node?.transport;
    if (notify && announceVia && typeof announceVia.notify === 'function' && left() > 0) {
      report.notifySent = true;
      // peers() returns hex (display); convert to BigInt for the
      // transport contract.  The wire `from` field stays hex.  Use the
      // transport's notify directly (not peer.notify) so we don't tunnel
      // through 'axona:direct'; this is a transport-level signal.
      const peers = this.peers();
      let nt = null;
      try {
        await Promise.race([
          Promise.allSettled(peers.map((peerHex) =>
            Promise.resolve()
              .then(() => announceVia.notify(fromHex(peerHex), 'peer-leaving', { from: selfId }))
              .catch(() => { /* best-effort */ }))),
          new Promise((fin) => { nt = setTimeout(fin, Math.min(timeoutMs, 2000, left())); }),
        ]);
      } finally { clearTimeout(nt); }                                   // the losing timer does not outlive the race
    }

    // (2c) retire the pub/sub machinery — tick, retries, verifies, beacons.
    // A departed peer must go SILENT. Previously nothing ever called
    // am.stop(): the refreshTick interval kept firing after leave(),
    // re-sending every unconfirmed publish and re-running iterative lookups
    // against a dead or dying transport until the pending TTLs burned off
    // (~30-40s) — observed in the field as a 100%-CPU tail after leave() on a
    // WAN mesh, reproduced locally as pendingPub retries surviving leave.
    // Stop the machinery, then clear the retry state so nothing re-arms it.
    if (am) {
      try { am.stop?.(); } catch { /* */ }
      try { am._pendingPub?.clear?.(); } catch { /* */ }
      try { am._durability?.clear?.(); } catch { /* */ }
      try { am._pendingKill?.clear?.(); } catch { /* */ }
      try { am._verifyInflight?.clear?.(); } catch { /* */ }
    }

    // (2d) FENCE. The wire work is over: nothing more is sent. From this line
    // the peer is not started, whatever the teardown below costs. A hard
    // deadline bounds the steps ABOVE (drain, handoff, step-down, announcement).
    // It does not bound the two awaits BELOW (the persistence flush and the
    // transport's own stop), which are local and are waited for: leave()
    // resolves only when the transport has stopped, and says so in `closed`.
    // `wireMs` is when the wire work ended; `elapsedMs` is when the close did.
    // Before 4.176.0 `_started` stayed true through both awaits, so a slow
    // transport stop left a peer that still read as running after its deadline
    // (Aster c6d6338c).
    this._haltLocalTimers();
    this._started = false;
    report.wireMs = Date.now() - startedAt;

    // (3) stop event listeners (mirrors stop() from Phase 1). Synchronous, so
    // before the awaits: a transport event during the teardown reaches nothing.
    if (this._engineListenerUnsub) {
      try { this._engineListenerUnsub(); } catch { /* swallow */ }
      this._engineListenerUnsub = null;
    }
    // _started is false, which makes a follow-up stop() early-return — so the
    // transport listeners must come off HERE too, or they survive every
    // graceful teardown (leak found by the GH #48 regression set, case G).
    if (this._onPeerBoundUnsub) {
      try { this._onPeerBoundUnsub(); } catch { /* swallow */ }
      this._onPeerBoundUnsub = null;
    }
    if (this._onPeerListUnsub) {
      try { this._onPeerListUnsub(); } catch { /* swallow */ }
      this._onPeerListUnsub = null;
    }
    if (this._onPeerDiedUnsub) {
      try { this._onPeerDiedUnsub(); } catch { /* swallow */ }
      this._onPeerDiedUnsub = null;
    }
    if (this._onNegotiationFailedUnsub) {          // row 13 (Aster 1816f5e6 R10/13-A)
      try { this._onNegotiationFailedUnsub(); } catch { /* swallow */ }
      this._onNegotiationFailedUnsub = null;
    }

    // (4) force-flush persistence (P4)
    try { await this._flushAllToPersist(); } catch { /* swallow */ }

    // (5) close transport. The same resolution the announcement and
    // closeUrgent() use: a host that wires its transport onto node.transport
    // (not the constructor option) is stopped too. Before 4.176.0 only the
    // constructor's transport was, and a caller had to reach for the other.
    report.closed = true;
    {
      const leaving = this._transport ?? this._node?.transport;
      if (leaving && typeof leaving.stop === 'function') {
        try { await leaving.stop(); }
        catch (e) { report.closed = false; report.closeError = String(e?.message || e); }   // we're shutting down: reported, never thrown
      }
    }

    this._haltLocalTimers();                                   // anything a teardown step re-armed
    report.elapsedMs = Date.now() - startedAt;
    return report;
  }

  /**
   * Environment-Gated Disconnect v0.2: close LOCALLY, at once. Sends nothing:
   * no drain, no handoff, no peer-leaving notify. For a page freeze, an
   * offline event, a wake from OS sleep, or an abort during connect, when the
   * sockets are already dead or about to be. Every pending pull settles as
   * { kind: 'aborted' } so no caller waits on a closed generation, the
   * pub/sub machinery and its retry state stop, the peer stops, and the
   * transport stops. Never throws: a transport whose stop() throws is REPORTED,
   * as `closed: false` with `closeError`, exactly as leave() reports it. A
   * caller that must not run two transports at once reads `closed`. Calling
   * closeUrgent() again asks the transport to stop again.
   * @returns {Promise<{handoff:'skipped-urgent', rolesAtStart:number, pullsAborted:number, closed:boolean, closeError?:string, elapsedMs:number}>}
   */
  async closeUrgent() {
    const startedAt = Date.now();
    const am = this._axonaManager;
    const rolesAtStart = am?.axonRoles?.size ?? 0;
    let pullsAborted = 0;
    if (am?._pending) {
      for (const p of am._pending.values()) {
        try { clearTimeout(p.timer); } catch { /* */ }
        try { p.resolve({ kind: 'aborted' }); pullsAborted++; } catch { /* */ }
      }
      am._pending.clear();
    }
    // stop() returns early on a peer that never finished start(). The manager
    // and the local timers are retired here regardless (Orion eb617ade 3d).
    this._noteManagerRetired();                    // before the manager is stopped, on this path too
    try { am?.stop?.(); } catch { /* ending */ }
    this._haltLocalTimers();
    try { await this._stopCore(); } catch { /* ending */ }
    const stopped = await this._stopTransport();
    const closed = stopped.closed, closeError = stopped.closeError ?? null;
    return { handoff: 'skipped-urgent', rolesAtStart, pullsAborted, closed, ...(closed ? {} : { closeError }), elapsedMs: Date.now() - startedAt };
  }

  /**
   * @private — best-effort initial synaptome seed.
   * Tries the engine's add-synapse path if available; otherwise sets
   * the synaptome entry directly so peer.peers() and onPeerJoin fire.
   */
  // ─── Persistence wiring (P4) ──────────────────────────────────────
  //
  // Three namespaces, one PersistenceAdapter key each:
  //   'synaptome'      — [{peerId, weight, latency, stratum, addedBy}]
  //   'subscriptions'  — [{topic, since}]
  //   'wireVersion'    — string (the kernel build that wrote this)
  //
  // THE TRANSPORT IDENTITY IS NEVER PERSISTED (removed 2026-07-25). It used to
  // be a fourth namespace, which meant any app that wired `persist` silently kept
  // one single nodeId alive through every restart. That is a privacy defect: a
  // long-lived transport id is a durable correlator that links a node's sessions
  // over time, and through them its IP and physical location. The ephemerality is
  // the defence, and it costs nothing — a node returning with its old id gains no
  // value, because the mesh has already healed and restructured around its
  // absence. The only thing the old id buys is re-identification.
  //
  // AUTHORSHIP is the opposite and persists by design: an author key is
  // place-free and meant to be durable and recognizable (createAuthorIdentity
  // ({ persistAs })). That split — durable WHO, ephemeral WHERE — is the whole
  // point of the dual-key model, and it is why the envelope names a signer and
  // never a node or a region.
  //
  // On start(): all three loaded if persist is wired and the
  // constructor didn't already supply synaptome.
  // On sub() / sub.stop() / synapse-add: namespace marked dirty,
  // debounced flush scheduled (~5s).  On leave(): force flush.
  //
  // Axon-role state is owned by AxonaManager and persisted at that
  // layer (deferred to AxonaManager P4-followup).

  async _loadFromPersist() {
    const p = this._persist;
    if (!p) return;

    // NO IDENTITY LOAD. A restarted peer mints a fresh transport identity every
    // time; it must never inherit its previous nodeId from storage. If an older
    // build left an 'identity' envelope behind, it is deliberately ignored rather
    // than adopted — see the namespace note above.

    // Synaptome — only if it's currently empty.
    if (this._node?.synaptome && this._node.synaptome.size === 0) {
      try {
        const entries = await p.load('synaptome');
        if (Array.isArray(entries)) {
          for (const s of entries) {
            if (!s?.peerId) continue;
            this._node.synaptome.set(s.peerId, {
              peerId:  s.peerId,
              weight:  s.weight,
              latency: s.latency,
              stratum: s.stratum,
              addedBy: s.addedBy ?? 'persist',
            });
          }
        }
      } catch (err) {
        this._emitLog?.('warn', 'persist-synaptome-load-failed', { err: err.message });
      }
    }

    // Subscriptions — expose as pendingSubscriptions for apps to
    // re-register handlers (functions don't serialize).
    try {
      const subs = await p.load('subscriptions');
      if (Array.isArray(subs)) {
        this.pendingSubscriptions = subs.map(s => ({ ...s }));
      }
    } catch (err) {
      this._emitLog?.('warn', 'persist-subscriptions-load-failed', { err: err.message });
    }
  }

  /** Mark a namespace dirty and schedule a debounced flush. */
  _markPersistDirty(namespace) {
    if (!this._persist) return;
    this._persistDirty.add(namespace);
    if (this._persistTimer) return;
    this._persistTimer = setTimeout(() => {
      this._persistTimer = null;
      this._flushDirtyToPersist().catch(err => {
        this._emitLog?.('warn', 'persist-flush-failed', { err: err.message });
      });
    }, this._persistFlushMs);
    if (typeof this._persistTimer.unref === 'function') this._persistTimer.unref();
  }

  async _flushDirtyToPersist() {
    if (!this._persist || this._persistDirty.size === 0) return;
    const namespaces = [...this._persistDirty];
    this._persistDirty.clear();
    for (const ns of namespaces) {
      try { await this._writeNamespace(ns); }
      catch (err) {
        // TWO KINDS OF FAILURE, and conflating them is how F13.1 hid (v4.49.0).
        //
        // A namespace with NO WRITER is a programming error: `hosting` was
        // marked dirty at four sites and _writeNamespace had no case for it, so
        // every flush "succeeded" without writing a byte and the dirty bit was
        // consumed. Retrying cannot conjure a writer, so re-queueing would just
        // spin the debounce forever — say it once, loudly, at error level, and
        // drop it. The bug is in the code, not in the storage.
        //
        // Anything else is a real (possibly transient) adapter failure: warn
        // and re-queue, as before.
        if (err?.code === ErrorCodes.PERSIST_UNSUPPORTED_NAMESPACE) {
          this._emitLog?.('error', 'persist-namespace-unsupported', { ns, err: err.message });
          continue;                       // NOT retryable — do not re-queue
        }
        this._emitLog?.('warn', `persist-write-${ns}-failed`, { err: err.message });
        // Re-queue on failure so the next debounce retries.
        this._persistDirty.add(ns);
      }
    }
  }

  async _writeNamespace(ns) {
    const p = this._persist;
    if (!p) return;
    // 'identity' is NOT a namespace. Writing the transport keypair to storage is
    // what made a stable, correlatable nodeId available to every app that wired
    // persist; a request to write it is ignored rather than honoured.
    if (ns === 'identity') return;
    if (ns === 'synaptome') {
      const snap = await this.snapshot();
      await p.save('synaptome', snap.synaptome);
      return;
    }
    if (ns === 'subscriptions') {
      const snap = await this.snapshot();
      await p.save('subscriptions', snap.subscriptions);
      return;
    }
    if (ns === 'wireVersion') {
      const { WIRE_VERSION } = await import('../transport/handshake.js');
      await p.save('wireVersion', WIRE_VERSION);
      return;
    }
    // SILENCE IS NOT SUCCESS (v4.49.0, rule 13). This used to be a chain of
    // `if`s with no `else`: an unknown namespace fell straight through, returned
    // undefined, and was indistinguishable from a completed write. `hosting` is
    // marked dirty at four sites and has never had a writer — so host()/unhost()
    // intent was silently discarded on every flush since the feature shipped,
    // and the adapter reported nothing because it was never called.
    //
    // Whether hosting SHOULD be persisted is a separate decision (M7, the one
    // versioned state codec). This only guarantees that the answer can no longer
    // be "we quietly didn't".
    throw new AxonaError(
      ErrorCodes.PERSIST_UNSUPPORTED_NAMESPACE,
      `persist: no writer for namespace '${ns}' — it is marked durable but nothing serializes it`,
      { context: { ns } },
    );
  }

  /** Force-flush every dirty namespace immediately. Called on leave. */
  async _flushAllToPersist() {
    if (!this._persist) return;
    if (this._persistTimer) {
      clearTimeout(this._persistTimer);
      this._persistTimer = null;
    }
    // The transport identity is deliberately NOT flushed here. It used to be
    // force-written on every shutdown ("first-run case"), which is precisely how
    // a node's address became durable across restarts.
    this._persistDirty.add('wireVersion');
    await this._flushDirtyToPersist();
  }

  // ─── Snapshot / restore (v1.0 escape hatch — A9) ───────────────────
  //
  // Apps that want to manage state outside the bundled
  // PersistenceAdapter can dump a fully-serializable snapshot of this
  // peer's state, store it however they want (encrypted, synced
  // through a different channel, written to a custom database), and
  // reconstruct a peer from it via Peer.fromSnapshot(state, opts).
  //
  // The snapshot carries STATE, never IDENTITY (INVARIANT I-ID). It used to
  // embed the full transport keypair — id + pubkey + PRIVATE KEY — and
  // fromSnapshot restored it, deriving the node id from it. Since the entire
  // purpose of a snapshot is to be stored and reloaded, that was a complete
  // second path to a durable, correlatable nodeId, bypassing the persistence
  // namespaces altogether. A restoring caller supplies a FRESH identity via
  // `nodeIdentity`; what is worth carrying across a restart is the peer's
  // knowledge (who it knows, what it subscribes to), not its address.
  //
  // The snapshot carries:
  //   - formatVersion: '1.0'
  //   - synaptome (list of {peerId, weight, latency, stratum, addedBy})
  //   - subscriptions ([{ topic, lastSeenTs, opts }])
  //   - wireVersion (the kernel build that produced this snapshot)
  //   - snapshotAt (ms timestamp)
  //
  // Restoration is intentionally lazy — fromSnapshot returns a peer
  // that's constructed and the snapshot pre-loaded; the caller still
  // calls peer.join() to bring the transport up.  This keeps
  // snapshot/restore decoupled from network state.

  /**
   * Serialize this peer's state to a JSON-safe envelope.
   *
   * @returns {Promise<object>}
   */
  async snapshot() {
    const { WIRE_VERSION } = await import('../transport/handshake.js');

    // No identity envelope — see the I-ID note above. Nothing here may carry
    // the transport keypair or the nodeId derived from it.

    const syn = this._node?.synaptome;
    const synaptome = [];
    if (syn) {
      for (const [k, v] of syn.entries()) {
        const peerId =
          (typeof k === 'string' && isHexId(k)) ? k :
          (typeof k === 'bigint')               ? toHex(k) :
          null;
        if (peerId === null) continue;
        synaptome.push({
          peerId,
          weight:   v?.weight   ?? null,
          latency:  v?.latency  ?? null,
          stratum:  v?.stratum  ?? null,
          addedBy:  v?.addedBy  ?? null,
        });
      }
    }

    const subscriptions = [];
    for (const set of this._subscriptions.values()) {
      for (const sub of set) {
        subscriptions.push({
          topic:       sub.topicName,
          since:       sub._opts?.since ?? null,
          standing:    !!sub._opts?.standing,   // 6c: an app re-subscribing from pendingSubscriptions keeps its lease
        });
      }
    }

    return {
      formatVersion: '1.0',
      snapshotAt:    Date.now(),
      wireVersion:   WIRE_VERSION,
      synaptome,
      subscriptions,
    };
  }

  /**
   * Reconstruct a peer from a snapshot envelope.  The returned peer
   * is constructed and its identity / synaptome / subscriptions are
   * pre-loaded, but the transport is NOT started.  Call
   * `await peer.join(sponsor?)` to bring the network connection up.
   *
   * Subscription handlers are NOT restored — they're application
   * state (functions can't be serialized).  Callers must re-register
   * handlers via peer.sub(topic, ...) for each restored subscription;
   * the returned peer exposes the list at `peer.pendingSubscriptions`
   * so apps can iterate.
   *
   * @param {object} state          snapshot envelope from .snapshot()
   * @param {object} opts           AxonaPeer constructor args
   * @param {object} opts.engine
   * @param {object} opts.node
   * @param {object} [opts.axonaManager]
   * @param {object} [opts.transport]
   * @returns {Promise<AxonaPeer>}
   */
  static async fromSnapshot(state, { engine, node, axonaManager, transport, nodeIdentity } = {}) {
    if (!state || typeof state !== 'object') {
      throw new TypeError('AxonaPeer.fromSnapshot: state must be a snapshot object');
    }
    if (state.formatVersion !== '1.0') {
      throw new RangeError(`AxonaPeer.fromSnapshot: unsupported formatVersion ${state.formatVersion}`);
    }

    // The caller supplies a FRESH transport identity; a snapshot never carries
    // one. An `identity` field from a pre-I-ID snapshot is deliberately ignored
    // rather than adopted — restoring it would resurrect the old nodeId, which
    // is the whole thing this invariant exists to prevent.
    const identity = nodeIdentity ?? null;

    // Reconstitute the node + synaptome.  If the caller passed a node
    // we honour it (and skip our own construction), otherwise build a
    // bare node with the identity's id.
    const finalNode = node ?? {
      id:        identity?.id,
      alive:     true,
      synaptome: new Map(),
    };
    if (!finalNode.synaptome) finalNode.synaptome = new Map();
    if (Array.isArray(state.synaptome)) {
      for (const s of state.synaptome) {
        if (!s?.peerId) continue;
        // Default to hex string keys (kernel native).
        finalNode.synaptome.set(s.peerId, {
          peerId:  s.peerId,
          weight:  s.weight,
          latency: s.latency,
          stratum: s.stratum,
          addedBy: s.addedBy ?? 'snapshot',
        });
      }
    }

    const peer = new AxonaPeer({
      engine: engine ?? { onEvent: () => () => {} },
      node:   finalNode,
      axonaManager,
      nodeIdentity: identity,
      transport,
    });
    peer.pendingSubscriptions = Array.isArray(state.subscriptions)
      ? state.subscriptions.map(s => ({ ...s }))
      : [];
    return peer;
  }

  _seedSynaptomeWithSponsor(sponsor) {
    if (typeof sponsor !== 'bigint') {
      throw new TypeError(
        `AxonaPeer._seedSynaptomeWithSponsor: sponsor must be bigint, got ${typeof sponsor}`,
      );
    }
    const syn = this._node?.synaptome;
    if (!syn) return;
    if (syn.has?.(sponsor)) return;
    // 4.163.0 (Bridge-Return v0.4 5.6): the return's exploratory candidate is
    // HELD when it binds, not admitted. It sits in the reserved slot while
    // its trial runs and no incumbent is touched; the trial admits or closes.
    if (this._isReturnCandidate(sponsor)) { try { this._brTrial.onBound?.(true); } catch { /* trial ended */ } return; }
    // Belt-and-braces: dedupe against any pre-existing hex-string key
    // from an older session before we standardise on BigInt.
    const sponsorHex = toHex(sponsor);
    if (syn.has?.(sponsorHex)) return;

    // Hold-or-improve gate (v0.6, opt-in): when armed, the gate is the sole
    // decider on this path — engine bookkeeping is the benchmark layer and is
    // not combined with the gate. Flag-off falls through to the legacy flow
    // below, byte-identical.
    if (this._gateCfg) {
      // G6: with the pools ARMED, a bound peer whose channel is class I is
      // not an unclassified candidate the gate refuses and closes after
      // grace — it is lawfully I. Offering it to the table is a PROMOTION:
      // one transaction, and on refusal the channel is KEPT as I.
      if (this._poolProfile() !== null && this._classOf(sponsor) === 'I') {
        if (!this._promote(sponsor)) this._poolStats.incomingKept++;
        return;
      }
      const admitted = this._admitOrImprove(sponsor);
      if (!admitted) {
        // Refused at cap with no admissible swap: close the just-bound
        // channel. A channel kept outside the budget defeats the budget; the
        // far end sees the close as a liveness drop and evicts in turn —
        // edge lifetime is the minimum of the two ends' decisions.
        //
        // v4.68.0: with closeGraceMs > 0 the close is DEFERRED by the grace
        // window — an immediate close during the admission window destroys a
        // channel a later admissible edge would ride (the measured
        // shortstop-starvation mechanism). At fire time the close is skipped
        // if the peer was admitted meanwhile. Pending state is bounded:
        // over graceMaxPending, the oldest pending close fires immediately.
        const graceMs = this._gateCfg.closeGraceMs ?? 0;
        // Row 4: every voluntary close here asks the duty gate first. A
        // refused close keeps the channel and is reported with the duty
        // named; the grace path re-arms and asks again at the next fire.
        const doClose = () => {
          const gate = this.mayRetire(sponsor);
          if (!gate.ok) {
            this._emitLog?.('info', 'refuse-grace-blocked', { peer: toHex(sponsor), duty: gate.duty });
            return false;
          }
          try { const p = this._node.transport?.closeConnection?.(sponsor); p?.catch?.(() => { /* best-effort */ }); }
          catch { /* best-effort */ }
          return true;
        };
        // v4.68.1 (Aster review 1c11a94e finding 1): a deferred close KEEPS
        // a physical channel open, so deferral capacity derives from live
        // headroom — kept channels (shared synaptome budget members) plus
        // pending closes plus this one must stay within node.maxConnections.
        // No headroom: close immediately, exactly 4.67.1. A node whose cap
        // is unset or Infinity DELIBERATELY declares no physical connection
        // bound and is constrained only by graceMaxPending.
        // v4.68.2 (Aster review ASTER-20260826-1727-KERNEL4681-08): an
        // ALREADY-PENDING sponsor holds no incremental capacity — its open
        // channel is the very one the existing timer guards — so the dedupe
        // runs BEFORE headroom. A duplicate refusal retains the existing
        // timer unchanged (no refresh: the window is measured from the FIRST
        // refusal) and never closes the graced channel on a fictitious +1.
        const graceOn = graceMs > 0 && typeof setTimeout === 'function';
        if (graceOn && this._gracePending.has(sponsor)) {
          // Duplicate refusal for an already-graced sponsor: retain the
          // timer; zero incremental capacity; nothing to do.
        } else {
          const cap = this._node?.maxConnections;
          const headroom = !Number.isFinite(cap)
            || ((this._node?.synaptome?.size ?? 0)
                + (this._node?.incomingSynapses?.size ?? 0)
                + this._gracePending.size + 1 <= cap);
          if (graceOn && headroom) {
            while (this._gracePending.size >= (this._gateCfg.graceMaxPending ?? 64)) {
              // Row 4: the oldest pending close that the duty gate permits.
              // If every pending close is a duty, none is closed and the
              // overflow is reported; the bound on pending closes yields to
              // the obligations, which is Rule 1.
              let picked = null;
              for (const [s] of this._gracePending) { if (this.mayRetire(s).ok) { picked = s; break; } }
              if (picked === null) { this._emitLog?.('info', 'grace-overflow-all-blocked', { pending: this._gracePending.size }); break; }
              const oldHandle = this._gracePending.get(picked);
              clearTimeout(oldHandle);
              this._gracePending.delete(picked);
              try { const p = this._node.transport?.closeConnection?.(picked); p?.catch?.(() => { /* */ }); }
              catch { /* best-effort */ }
            }
            const arm = () => {
              const handle = setTimeout(() => {
                this._gracePending.delete(sponsor);
                if (this._node?.synaptome?.has?.(sponsor)) return;   // rescued: admitted meanwhile
                if (!doClose()) arm();                                // duty: keep the channel, ask again after another grace window
              }, graceMs);
              if (typeof handle?.unref === 'function') handle.unref();
              this._gracePending.set(sponsor, handle);
            };
            arm();
          } else {
            doClose();
          }
        }
      }
      return;
    }

    // G6 (4.114.1): the GATE-OFF seed is a legacy table insert too. Read on
    // the armed fleet 2026-10-15 23:0xZ: a relay without the admission gate
    // seated every accepted (class I) channel in its table with no reclass,
    // so the ledger read I while the table counted it managed, and
    // health().degree read I 0 / promoted 0. Armed, an I-class channel is
    // reclassed to M before the entry lands, or the entry does not land.
    if (!this._legacyInsertAllowed(sponsor, 'seed')) return;

    // Engine-managed path: if the engine exposes addSynapse, use it
    // so its bookkeeping (stratum, decay, anneal pool) stays consistent.
    const engine = this._engine;
    if (engine && typeof engine.addSynapse === 'function') {
      try { engine.addSynapse(this._node, sponsor, { addedBy: 'bootstrap' }); return; }
      catch { /* fall through to direct insert */ }
    }

    this._seedInsert(sponsor, 'bootstrap');
  }

  /**
   * Direct insert: real Synapse instance with the BigInt peerId.
   * Stratum = number of leading zero bits in (self ^ peer), matching
   * axona-peer/src/axona_node.js's _completeHandshake. Extracted from the
   * legacy seed body verbatim (v4.65.0) so the gate and the legacy flow
   * insert identically; `addedBy` is diagnostic metadata only.
   */
  _seedInsert(sponsor, addedBy) {
    const syn = this._node?.synaptome;
    if (!syn) return;
    const selfId = this._node.id;
    const stratum = (typeof selfId === 'bigint')
      ? this._clz(selfId ^ sponsor)
      : 0;
    syn.set(sponsor, new Synapse({
      peerId:    sponsor,
      latencyMs: 50,
      stratum,
    }));
    const inserted = syn.get(sponsor);
    if (inserted) {
      inserted.weight   = 0.5;
      inserted.inertia  = 0;
      inserted._addedBy = addedBy;
    }
  }

  /**
   * Hold-or-improve admission (Connection-Quality v0.6, axona-docs 0e4d75a;
   * margin boundaries per council review b41e2a88 / 70f85cc7 / 3b2cf359).
   * Below cap: hold-all — admit any distinct live peer. At cap: id-derivable
   * compare-and-swap. Bands are anneal groups (stratum >> 2, STRATA_GROUPS);
   * protection is condition-based and RE-VERIFIED HERE, at the decision:
   * the kNear XOR-nearest successors, and every member of a band holding
   * sparseFloor or fewer edges (the r >= 2 sparse-band floor — the canPrune
   * survival rule, widened per the definition).
   *
   * The victim is the lowest-vitality evictable edge in the densest band, and
   * the operative bound is the ANTI-OSCILLATION INTEGER MARGIN
   * (victimCount >= candCount + 2), with these boundary semantics:
   *   V = C+1  REFUSED  — admitting would let the evicted edge immediately
   *                       reverse the swap (structural ping-pong);
   *   V = C+2  ADMITTED — the post-swap bands TIE (both C+1); the evicted
   *                       edge is NOT re-admissible against the candidate;
   *   V = C+3  ADMITTED — the candidate's band stays strictly sparser.
   *
   * LEGACY KEYS: the seed path accommodates hex-string synaptome keys from
   * older sessions, so structural math NORMALIZES every key to BigInt for
   * XOR/grouping while table operations (delete, closeConnection) use the
   * original map key. A key that is neither BigInt nor valid hex id is
   * structurally unreadable: it is skipped — never counted, never a victim.
   *
   * Eviction is not death: the victim leaves the table and its channel
   * closes, but it is NOT dead-marked — it re-admits on a future bind.
   * Returns true when the candidate entered the table.
   */
  _admitOrImprove(sponsor) {
    const d = this._gateDecision(sponsor);
    return this._gateCommit(sponsor, d);
  }

  /**
   * Socket-is-bootstrap v0.5 (axona-docs 7a27d24; Aster 156d2e1d blocker 3):
   * the gate's decision WITHOUT its side effects, for a caller that must know
   * whether a bind would be admitted before it spends anything on it (a
   * bridge retiring an incumbent to make room). Same code path as the commit:
   * `_admitOrImprove` is `_gateDecision` followed by `_gateCommit`, so a
   * preflight in the same synchronous tick predicts the commit exactly.
   * Returns {admit:true, how:'already'} for a sponsor already in the table.
   * @param {bigint} sponsor
   */
  gatePreflight(sponsor) {
    if (typeof sponsor !== 'bigint') throw new TypeError('gatePreflight: sponsor must be bigint');
    if (!this._gateCfg) return { admit: true, how: 'ungated' };
    const syn = this._node?.synaptome;
    if (!syn) return { admit: false, why: 'no-node' };
    if (syn.has?.(sponsor) || syn.has?.(toHex(sponsor))) return { admit: true, how: 'already' };
    return this._gateDecision(sponsor);
  }

  _gateCommit(sponsor, d) {
    if (!d.admit) return false;
    if (d.how === 'gate-lane') {
      this._laneSeen.set(d.laneKey, d.t);
      this._laneLastAt = d.t;
      this._seedInsert(sponsor, 'gate-lane');
      return true;
    }
    if (d.how === 'gate-swap') {
      const node = this._node;
      if (d.near) { this._perimeterStats.nearImproves++; this._emitLog?.('info', 'near-improve', { victim: toHex(d.victimKey) }); }
      node.synaptome.delete(d.victimKey);
      node.connections?.delete(d.victimKey);
      try { const p = node.transport?.closeConnection?.(d.victimKey); p?.catch?.(() => { /* best-effort */ }); }
      catch { /* best-effort */ }
      this._seedInsert(sponsor, 'gate-swap');
      return true;
    }
    this._seedInsert(sponsor, 'gate-admit');
    return true;
  }

  // ── Perimeter v0.1 §2 / v0.2 §B,E / v0.3 (Aster 388fda2d, 541a178f,
  // fd1ff07b): ONE RETENTION POLICY. Every peer in the table is held for zero
  // or more REASONS, re-derived from current state at every ask (no tags, no
  // leases, no grandfathering):
  //   NEAR    — among the kNear XOR-nearest admitted peers, and not SUSPECT.
  //             SUSPECT = the transport reports the channel stale (open,
  //             nothing received for heartbeat.staleMs). A stale near peer
  //             keeps its channel and its ledger charge (v0.2 §B: SUSPECT
  //             never releases a token); it loses only the NEAR reason, so
  //             the near set reads short and discovery runs.
  //   BAND    — its distance band holds sparseFloor or fewer admitted peers:
  //             the finger structure that crosses subtrees.
  //   SERVICE — the bridge's node, when this node holds it: the one SERVICE
  //             case the design names today.
  //   DUTY    — AxonaManager.obligationsOf names a duty (the duty gate).
  // The four ELECTIVE close sites consult this one policy: the gate's swap
  // victim and refused-grace here (NEAR/BAND/SERVICE as protection, DUTY as
  // mayRetire), and the mesh's degree-cap and make-room through
  // protectedPeers(), installed as the transport's obliged-peers reader at
  // start. Resource-release closes (dispose, reset, bind-timeout,
  // attempt-replaced, retry, provisional-cap, negotiation-timeout and the
  // involuntary reasons) consult nothing: they release their own incarnation.
  _retentionCfg() {
    const g = this._gateCfg, m = this._maintainCfg;
    return { kNear: g?.kNear ?? m?.kNear ?? 5, sparseFloor: g?.sparseFloor ?? 2 };
  }
  /** Readable table entries [{ key, big, s }]; an unreadable key is skipped (never counted, never a victim). */
  _tableEntries() {
    const syn = this._node?.synaptome; const out = [];
    if (!syn) return out;
    for (const [key, s] of syn) {
      let big = null;
      if (typeof key === 'bigint') big = key;
      else if (typeof key === 'string' && isHexId(key)) { try { big = fromHex(key); } catch { big = null; } }
      if (big !== null) out.push({ key, big, s });
    }
    return out;
  }
  /**
   * BOUND TARGET (4.145.0; Orion 0e8f044b, David 2026-11-14 "Build the forwarder
   * change"). Does this node hold an open, healthy channel to `targetBig`
   * ITSELF, and is the target not already on the walk? Then the walk's next
   * hop is the target, whatever the table says.
   *
   * WHY. A peer that dialed in is BOUND and is not always a table member: the
   * table is full, or the pools keep it in the incoming class. With pools
   * unarmed such a peer is in neither the lookup step's candidates nor the
   * forwarder's usable set, so a node holding a live channel to the target
   * forwarded to a closer table member instead, or stalled. On testnet
   * 2026-11-14 that member was a host dead 21 hours and the answer to a live
   * host's offer was never sent (fence_stale_member_answer).
   *
   * Only a NODE id can be bound: a topic id never is, so pub/sub walks
   * (SUB, PUB, PULL, REPLICATE) are untouched. Two guards (Orion): a channel
   * the transport calls stale is not used, since a half-dead channel reads
   * connected for seconds; and a target already on the path is not revisited.
   * @param {bigint} targetBig
   * @param {{has(id: bigint): boolean}|null} [onPath]
   */
  _boundTargetOk(targetBig, onPath = null) {
    const node = this._node;
    if (!node || typeof targetBig !== 'bigint' || targetBig === node.id) return false;
    if (onPath && onPath.has(targetBig)) return false;
    try { if (node._deadPeers && node._deadPeers.has(targetBig)) return false; } catch { return false; }
    const t = node.transport;
    if (typeof t?.isConnected !== 'function') return false;
    let open = false;
    try { open = t.isConnected(targetBig) === true; } catch { open = false; }
    if (!open) return false;
    return !this._isStalePeer(targetBig);
  }
  /** SUSPECT: the transport says the channel is stale. A transport with no reader says no. */
  /**
   * LOOKAHEAD ANSWER LIVE (4.147.0): may this node NAME `big` to an asker as a
   * forward? Only a peer this node could send to now: not itself, not marked
   * dead, a channel that reads open, not suspect. The same tests the asker
   * applies to the peers it probes. A transport with no isConnected cannot
   * say; the entry is then named as before.
   */
  _lookaheadNameable(big) {
    const node = this._node;
    if (!node || typeof big !== 'bigint' || big === node.id) return false;
    try { if (node._deadPeers && node._deadPeers.has(big)) return false; } catch { return false; }
    const t = node.transport;
    if (typeof t?.isConnected === 'function') {
      let open = false;
      try { open = t.isConnected(big) === true; } catch { open = false; }
      if (!open) return false;
    }
    return !this._isStalePeer(big);
  }
  /**
   * 4.148.0 — the measured round trip of every peer this node could send to,
   * nearest table order: `[{ id, cls, rtt }]` where `rtt` is the transport's
   * getRtt answer (null when the transport cannot say). Read-only. Nothing in
   * the kernel reads this to choose a hop, time a request or remove a peer.
   */
  rttSnapshot(max = 64) {
    const t = this._node?.transport;
    const out = [];
    if (!t || typeof t.getRtt !== 'function') return out;
    let peers = [];
    try { peers = this._usablePeers(); } catch { peers = []; }
    for (const p of peers) {
      if (out.length >= max) break;
      let rtt = null;
      try { rtt = t.getRtt(p.id) ?? null; } catch { rtt = null; }
      out.push({ id: toHex(p.id).slice(0, 12), cls: p.cls ?? null, rtt });
    }
    return out;
  }
  _isStalePeer(big) {
    const t = this._node?.transport;
    if (typeof t?.isStale !== 'function') return false;
    try { return t.isStale(big) === true; } catch { return false; }
  }
  /**
   * The reasons of every readable table entry, computed once per ask.
   * `extra` ranks a CANDIDATE into the near set for the displacement decision
   * (v0.1 §6): with it present the farthest current near peer may fall out
   * of NEAR. `nearCeil` is the kNear-th nearest HELD distance (without the
   * candidate), null when fewer than kNear non-stale peers are held.
   * @returns {{ map: Map<any, {near,band,service,duty,any}>, counts: Map, groupOf: Function, cfg: object, nearCeil: bigint|null }}
   */
  _retentionMap(extra = null) {
    const node = this._node; const domain = this._domain; const cfg = this._retentionCfg();
    const selfId = node.id; const groups = domain.STRATA_GROUPS;
    const groupOf = (big) => Math.min(groups - 1, clz264(selfId ^ big) >>> 2);
    const entries = this._tableEntries();
    const counts = new Map();
    for (const e of entries) { const g = groupOf(e.big); counts.set(g, (counts.get(g) ?? 0) + 1); }
    const byD = (a, b) => (a.d < b.d ? -1 : a.d > b.d ? 1 : 0);
    const held = entries.filter((e) => !this._isStalePeer(e.big)).map((e) => ({ key: e.key, d: selfId ^ e.big })).sort(byD);
    const nearCeil = held.length >= cfg.kNear ? held[cfg.kNear - 1].d : null;
    const ranked = (extra !== null) ? [...held, { key: null, d: selfId ^ extra }].sort(byD) : held;
    const nearKeys = new Set(ranked.slice(0, cfg.kNear).map((r) => r.key).filter((k) => k !== null));
    let bridge = null;
    try { const b = node.transport?.bridgeNodeIdBig; bridge = (b != null) ? asId(b) : null; } catch { bridge = null; }
    // 4.163.0: the bridge a return is running against is on service duty for the length of its trial.
    const returnBridge = (this._brTrial && !this._brTrial.done && this._brTrial.bridgeId != null) ? this._brTrial.bridgeId : null;
    let am = this._axonaManager ?? null;
    if (!am) { try { am = this._engine?.axonFor?.(this._node) ?? null; } catch { am = null; } }
    const out = new Map();
    for (const e of entries) {
      const near = nearKeys.has(e.key);
      const band = (counts.get(groupOf(e.big)) ?? 0) <= cfg.sparseFloor;
      const service = (bridge !== null && e.big === bridge) || (returnBridge !== null && e.big === returnBridge)
        || this._brStanding.has(e.big);   // 4.166.0: a standing bridge is on service duty while it is held
      let duty = false;
      if (am && typeof am.obligationsOf === 'function') {
        try { duty = am.obligationsOf(toHex(e.big).toLowerCase()).length > 0; } catch { duty = true; }   // cannot say → held
      }
      out.set(e.key, { near, band, service, duty, any: near || band || service || duty });
    }
    return { map: out, counts, groupOf, cfg, nearCeil };
  }
  /** The reasons this node holds `id` for (Perimeter §2); all false when unheld. */
  retentionOf(id) {
    const big = asId(id);
    for (const [key, r] of this._retentionMap().map) {
      const kb = (typeof key === 'bigint') ? key : fromHex(key);
      if (kb === big) return { ...r };
    }
    return { near: false, band: false, service: false, duty: false, any: false };
  }
  /** Lowercase hex of every peer held by ANY reason: the mesh's protection reader. null = cannot say. */
  protectedPeers() {
    const out = new Set();
    try {
      for (const [key, r] of this._retentionMap().map) {
        if (r.any) out.add(((typeof key === 'bigint') ? toHex(key) : key).toLowerCase());
      }
      // G6: a PROMOTION_PENDING identity is exempt from elective eviction for
      // the bounded window of its transaction.
      for (const id of this._promotionPendingIds()) out.add(toHex(id).toLowerCase());
    } catch { return null; }
    return out;
  }
  /** Perimeter v0.1 §6: at cap, a dial is covered when the gate predicts admission by near displacement. */
  _improveAdmits(peerId) {
    if (!this._gateCfg) return false;
    try { const d = this.gatePreflight(peerId); return d.admit === true && d.how === 'gate-swap' && d.near === true; }
    catch { return false; }
  }
  /** Health: the perimeter's live shape plus the counters. */
  perimeterStats() {
    let held = 0, near = 0, stale = 0, band = 0, service = 0, duty = 0;
    try {
      const R = this._retentionMap();
      for (const [, r] of R.map) { held++; if (r.near) near++; if (r.band) band++; if (r.service) service++; if (r.duty) duty++; }
      for (const e of this._tableEntries()) if (this._isStalePeer(e.big)) stale++;
    } catch { /* best-effort */ }
    return { kNear: this._retentionCfg().kNear, held, near, stale, band, service, duty, ...this._perimeterStats };
  }

  /** The gate's pure decision. See _admitOrImprove / gatePreflight. */
  _gateDecision(sponsor) {
    const node = this._node;
    const domain = this._domain;
    const cfg = this._gateCfg;
    const syn = node.synaptome;
    const cap = this._capM();

    if (syn.size < cap) {
      // Join lane (slice 3): with kJoin > 0 the table's LAST kJoin slots are
      // reserved for qualified newcomers — the operational table is
      // cap − kJoin (reserve-from-cap; the lane never takes the table over
      // cap because it IS part of the cap). Qualification: one lane
      // admission per identity per window (first-seen), plus a per-lane
      // cooldown. A refused lane candidate's channel closes at the caller.
      const kJoin = cfg.kJoin ?? 0;
      if (kJoin > 0 && syn.size >= cap - kJoin) {
        const key = identitySuffix(sponsor);
        if (key === null) return { admit: false, why: 'lane-no-key' };
        const t = Date.now();
        // Prune expired entries at the decision point (Aster de1e46a3): an
        // entry older than the window is useless — qualification only looks
        // within-window — and without the sweep, qualified identity churn
        // grows the map for the process lifetime. Post-sweep the map holds
        // only in-window admissions, bounded by laneWindowMs/laneCooldownMs
        // (entries are written on ADMISSION only, and admissions are
        // cooldown-limited). O(live entries) per decision, and decisions are
        // themselves cooldown-paced.
        for (const [k, at] of this._laneSeen) {
          if (t - at >= cfg.laneWindowMs) this._laneSeen.delete(k);
        }
        const seenAt = this._laneSeen.get(key);
        if (seenAt !== undefined && t - seenAt < cfg.laneWindowMs) return { admit: false, why: 'lane-seen' };  // one per id per window
        if (t - this._laneLastAt < cfg.laneCooldownMs) return { admit: false, why: 'lane-cooldown' };         // lane rate limit
        return { admit: true, how: 'gate-lane', laneKey: key, t };
      }
      return { admit: true, how: 'gate-admit' };
    }

    const selfId = node.id;
    const groups = domain.STRATA_GROUPS;
    // Band math uses clz264 DIRECTLY — the definition's per-bit distance —
    // not the width-adaptive _clz, whose legacy-64-bit path collapses all
    // far bands to one value and would blind the density comparison.
    const groupOf = (peerBig) => Math.min(groups - 1, clz264(selfId ^ peerBig) >>> 2);

    // Normalize keys for structural math; keep the original key for table ops.
    const entries = [];
    for (const [key, s] of syn) {
      let big = null;
      if (typeof key === 'bigint') big = key;
      else if (typeof key === 'string' && isHexId(key)) {
        try { big = fromHex(key); } catch { big = null; }
      }
      if (big === null) continue;               // unreadable key: not counted, never a victim
      entries.push({ key, big, s });
    }

    // Band occupancy over the (readable) table.
    const counts = new Map();
    for (const e of entries) {
      const g = groupOf(e.big);
      counts.set(g, (counts.get(g) ?? 0) + 1);
    }

    // Perimeter v0.2 §E / v0.3 §4: the ONE retention policy, re-derived now
    // (no leases, no grandfathering), with the sponsor ranked INTO the near
    // set. NEAR DISPLACEMENT (v0.1 §6, "a closer node pushes one off"): a
    // sponsor strictly closer than the kNear-th nearest held peer takes a
    // NEAR slot; the farthest current near peer then keeps its channel only
    // by another reason. Strictly closer is monotone — the kNear-th distance
    // can only fall, so no oscillation margin is needed and the displaced
    // peer, being farther, can never displace back (v0.3 §8: for a fixed
    // population; under churn a tendency, not a bound).
    const R = this._retentionMap(sponsor);
    const sponsorDist = selfId ^ sponsor;
    const nearImprove = R.nearCeil !== null && sponsorDist < R.nearCeil;
    const protectedKeys = new Set();
    for (const [key, r] of R.map) if (r.near || r.band || r.service) protectedKeys.add(key);

    // Victim: lowest-vitality evictable edge in the densest band. A band
    // swap clears the anti-oscillation margin (boundary semantics above); a
    // near improvement does not need one.
    const candCount = counts.get(groupOf(sponsor)) ?? 0;
    let victimKey = null, victimVit = Infinity, victimCount = -1;
    for (const e of entries) {
      if (protectedKeys.has(e.key)) continue;
      const c = counts.get(groupOf(e.big)) ?? 0;
      if (!nearImprove && c < candCount + 2) continue;                  // under the margin: refuse this pairing
      const v = this._vitality(e.s);
      if (c > victimCount || (c === victimCount && v < victimVit)) {
        victimKey = e.key; victimVit = v; victimCount = c;
      }
    }
    if (victimKey === null) {
      if (nearImprove) this._perimeterStats.nearImproveRefused++;
      return { admit: false, why: nearImprove ? 'no-swap-near' : 'no-swap' };   // refuse: no admissible swap
    }

    // Row 4: the duty gate. A voluntary close of a peer this node owes
    // something to is refused and reported; the swap is void.
    const gate = this.mayRetire(victimKey);
    if (!gate.ok) {
      this._emitLog?.('info', 'swap-blocked', { victim: toHex(victimKey), duty: gate.duty });
      return { admit: false, why: 'duty', duty: gate.duty };
    }
    return { admit: true, how: 'gate-swap', victimKey, near: nearImprove };
  }

  /**
   * THE DUTY GATE (Hold-and-Fill v0.7 row 4, axona-docs 95c2ff4). May this
   * node VOLUNTARILY close its channel to `id`? Reads the kernel's existing
   * role state through AxonaManager.obligationsOf: installed roles (upstream,
   * principal, replica, seated subscriber, handoff party) and queued role
   * work (a REPLICATE waiting in the ingest queue names its principal). No
   * duty → ok. A duty → refused, with the duty named, and the caller keeps
   * the peer and its resources and tries again when the state changes.
   *
   * Consulted by every voluntary close below cap: the admission gate's
   * grace close, its overflow close and its swap victim. NOT consulted by
   * involuntary loss (a dead channel enters the role's own recovery) and not
   * by stop()/leave(), where the node itself departs after its handoff.
   *
   * FAIL CLOSED on a reader that throws: "cannot say" is a duty.
   * @param {bigint|string} id  nodeId (BigInt) or lowercase hex
   * @returns {{ ok: boolean, duty: string|null }}
   */
  mayRetire(id) {
    let hex;
    try { hex = (typeof id === 'bigint') ? toHex(id).toLowerCase() : String(id).toLowerCase(); }
    catch { return { ok: false, duty: 'unresolvable-id' }; }
    const am = this._axonaManager ?? null;
    if (!am || typeof am.obligationsOf !== 'function') return { ok: true, duty: null };   // no pubsub, no duties
    try {
      const kinds = am.obligationsOf(hex);
      return kinds.length ? { ok: false, duty: kinds.join(',') } : { ok: true, duty: null };
    } catch (err) {
      return { ok: false, duty: `reader-threw:${err?.message ?? 'unknown'}` };
    }
  }

  /**
   * Subscribe to VERIFIED presence records ({identityHex, nodeId, gen}).
   * Fires only on a fresh gen (watermark advanced) — the slice-3 attempt
   * guard and deficit backoff consume this. Returns an unsubscribe.
   */
  onPresence(cb) {
    if (typeof cb === 'function') this._presenceHooks.add(cb);
    return () => this._presenceHooks.delete(cb);
  }

  /**
   * Announce this node's presence to its current neighbours (armed only —
   * inert without the `presence` ctor option). Increments the per-identity
   * generation and sends the self-signed record (hop 0) to every synaptome
   * peer. Called on start when `announceOnStart`; call again on recovery.
   * Returns the number of neighbours notified.
   */
  async announcePresence() {
    if (!this._presenceCfg) return 0;
    const id = this._identity;
    if (!id || typeof id.sign !== 'function' || typeof id.pubkeyHex !== 'string') return 0;
    const gen = ++this._presenceGen;
    let record;
    try { record = await buildPresenceRecord({ identity: id, gen }); }
    catch { return 0; }
    const payload = { ...record, hop: 0 };
    let sent = 0;
    for (const peerId of this._node?.synaptome?.keys() ?? []) {
      sent++;
      this._node.transport.notify(peerId, 'presence', payload).catch(() => { /* opportunistic */ });
    }
    return sent;
  }

  // ─── DHT operations ────────────────────────────────────────────────
  //
  // Phase 4 (v0.71.4) — lookup() now owns the body.  No sourceId
  // parameter: the peer IS the source of its own lookups.  Internal
  // sim state (`simEpoch`, decay-tick interval, EMA hops/time) still
  // lives on the engine during the migration window; this peer's
  // lookup() reads/writes `this._engine.X` for those cross-peer
  // concerns.  Phase 5 splits the rest of the shared state.

  async lookup(targetKey, opts = null) {
    const node   = this._node;
    const domain = this._domain;
    if (!node || !node.alive) return null;

    domain.simEpoch++;
    if (++domain.lookupsSinceDecay >= domain.DECAY_INTERVAL) {
      domain._tickDecay();                            // FORGET: periodic
      domain.lookupsSinceDecay = 0;
    }

    const ctx0 = {
      sourceId:    node.id,
      targetKey,
      hops:        0,
      path:        [node.id],
      trace:       [],
      queried:     new Set([node.id]),
      totalTimeMs: 0,
      // VW-3 (Orion 7908492c): a walk toward a TOPIC id must not hop-cache the
      // target, which is no node: below cap that dials the topic id, at cap it
      // counts a vitality-swap-skipped row naming it. Carried on the wire, so
      // every hop on a kernel that reads it skips the cache too.
      noCache:     opts?.noCache === true,
    };
    // 4.123.0: the acked walk by default; LOOKUP_WALK false = the recursive walk.
    const result = domain.LOOKUP_WALK ? await this._lookupWalkOrigin(ctx0) : await this._lookupStep(ctx0);

    // ── LEARN: LTP reinforcement on fast paths ─────────────────────
    if (result.found && result.trace.length > 0) {
      const hopCount = result.trace.length;
      domain._emaHops = domain._emaHops === null
        ? hopCount : 0.9 * domain._emaHops + 0.1 * hopCount;
      domain._emaTime = domain._emaTime === null
        ? result.totalTimeMs : 0.9 * domain._emaTime + 0.1 * result.totalTimeMs;
      if (result.totalTimeMs <= domain._emaTime) {
        this._reinforceWave(result.trace);
      }
    }

    // ── Row 9 (Hold-and-Fill v0.15, axona-docs e4809d2): the hop_cache SENDER.
    // The receiver has existed since the hop-cache design (every node admits
    // a `hop_cache {target}` frame through _considerCandidate) and nothing
    // ever sent one: the only emitter on this path was lateral_spread, from
    // the node that admitted the target, to its own region-mates. So a
    // lookup that passed through useful nodes taught them nothing. Now the
    // ORIGINATOR of a SUCCESSFUL lookup tells the hops on its trace about the
    // target it found, nearest the target first, at most LATERAL_K of them,
    // once per successful lookup. The sender checks the maintenance arm
    // flag itself (v0.4: standing on the lookup path is not a gate, as
    // lateral_spread shows): with the fill unarmed nothing is sent.
    if (result.found) this._sendHopCache(targetKey, result.trace);

    const hops = result.path.length - 1;
    this._bumpLookupStats(result.found, hops, result.totalTimeMs);
    domain._emit({
      type: 'lookup-completed', timestamp: Date.now(),
      sourceId: node.id, targetKey,
      hops, time: result.totalTimeMs, found: result.found,
    });

    return {
      path:    result.path,
      hops,
      time:    result.totalTimeMs,
      found:   result.found,
      stalled: !!result.stalled,      // (c): no unvisited candidate remained — terminal, not the cap
      reason:  result.reason ?? (result.found ? 'found' : null),   // 4.122.0: why it failed
      fail:    result.fail ?? null,                                // 4.122.0: send-failed detail
      closest: result.closest ?? null, // (c): the visited id nearest the target
    };
  }

  async subscribe(topicName, handler) {
    // Phase 1: subscribe through the engine-owned AxonaManager for
    // this node.  Future phases move this into the peer itself.
    const axon = this._engine.axonFor(this._node);
    return axon.subscribe(this._node.id, topicName, handler);
  }

  async unsubscribe(sub) {
    if (!sub) return;
    const axon = this._engine.axonFor(this._node);
    return axon.unsubscribe(sub);
  }

  async publish(topicName, payload) {
    const axon = this._engine.axonFor(this._node);
    return axon.publish(topicName, payload);
  }

  // ─── Unified pub/sub (v1.0 API) ────────────────────────────────────
  //
  // Replaces the legacy AxonaManager.pubsubPublish(bigintTopicKey, json)
  // and AxonaManager.pubsubSubscribe(bigintTopicKey) entrypoints with a
  // string-topic API:
  //
  //   const msgId = await peer.pub(topic, message);
  //   const sub   = await peer.sub(topic, envelope => …, { since });
  //   await sub.stop();
  //
  // topic is a string at the API boundary; we hash it via
  // deriveTopicId(peer.nodeIdHex, topic) → 66-char hex topic ID, which
  // is what flows through AxonaManager.  Apps don't see the topic ID
  // unless they introspect it on the subscription handle.
  //
  // The envelope shape (delivered to subscribers) is:
  //   { msgId, ts, topic, message, publisher }
  // A2 (#24) extends this with signature + signerPubkey once signing
  // is wired through pub().

  /**
   * Next per-publisher monotonic sequence number (finding C-2).
   *
   * Seeded from the wall clock and never decreasing, so the publisher's
   * stream stays monotonic ACROSS process restarts without persisting a
   * counter: after a restart, `Date.now()` is already past every seq this
   * identity emitted before (assuming the clock didn't move backwards), so
   * root axons' per-publisher high-water marks still advance.  The
   * `+1`/`Math.max` guarantees strict monotonicity even for multiple
   * publishes within the same millisecond.
   *
   * @returns {number}
   */
  _nextPubSeq() {
    const next = Math.max((this._pubSeq || 0) + 1, Date.now());
    this._pubSeq = next;
    return next;
  }

  /**
   * Publish a message on `topic`.  Resolves with the content-derived
   * msgId once the publish has been handed to the K-closest replica
   * set (today's AxonaManager semantics).
   *
   * Signed by default with the peer's identity; opt-out via
   * `{ sign: false }` for anonymous broadcast.
   *
   * @param {string}  topic     application-level topic name
   * @param {*}       message   JSON-serializable payload
   * @param {object}  [opts]
   * @param {boolean} [opts.sign=true]
   * @returns {Promise<string>} msgId — sha256 of the canonical envelope.
   */
  /**
   * Resolve a topic descriptor { region?, owner?, name, write? } → the canonical
   * resolved descriptor + topic id (hex + BigInt). The single entrypoint every
   * pub/sub/pull/kill/unpub/host/unhost uses, so they all address identically and
   * a root can recompute the same id from the signed descriptor. @internal
   */
  async _resolveTopicOrThrow(topic, op) {
    if (typeof topic === 'string' && isHexId(topic)) {
      // A bare topic ID is a READ handle, not a write credential. Publishing (and
      // owner ops like kill/unpub) need the descriptor { region?, owner?, name,
      // write? } so the storing node can recompute the id and verify the write
      // policy (signer === owner). A hash can't reveal its owner, so the id alone
      // can't prove authorization — see Topic-IDs doc.
      throw new PublishError(ErrorCodes.PUBLISH_INVALID_TOPIC,
        `peer.${op}: a bare topic ID is a read-only handle (use it with sub/pull/metrics); ` +
        `publishing needs the descriptor { region?, owner?, name, write? } to verify the write policy`,
        { context: { topic } });
    }
    if (!topic || typeof topic !== 'object' || typeof topic.name !== 'string' || topic.name.length === 0) {
      throw new PublishError(ErrorCodes.PUBLISH_INVALID_TOPIC,
        `peer.${op}: topic must be an object { name, region?, owner?, write? }`,
        { context: { topic } });
    }
    // When the app omits the region, default it to THIS peer's own node region
    // (the top byte of its node/transport ID) — a real, routable cell. Never
    // derived from the author. selfRegion is ignored when topic.region is given.
    const selfRegion = (this._node && typeof this._node.id === 'bigint')
      ? extractS2Prefix(this._node.id) : null;
    let r;
    try {
      r = await resolveTopic(topic, selfRegion);
    } catch (cause) {
      const code = /region is required/.test(cause.message)
        ? ErrorCodes.TOPIC_REGION_REQUIRED : ErrorCodes.PUBLISH_INVALID_TOPIC;
      throw new PublishError(code, `peer.${op}: ${cause.message}`, { cause, context: { topic } });
    }
    r.topicIdBig = asId(r.topicId);
    return r;
  }

  /**
   * Resolve a topic for a READ operation (sub / pull / metrics), accepting
   * EITHER a structured descriptor `{ region?, owner?, name, write? }` OR a bare
   * 66-hex topic ID — the shareable read handle produced by `deriveTopicId`.
   *
   * The topic ID is sufficient to read because subscription/pull only need the
   * routing key; the descriptor fields aren't required to receive (subscribers
   * verify signers themselves). Publishing is different — it requires the
   * descriptor (see `_resolveTopicOrThrow`), because the storing node must
   * recompute the id from the descriptor to enforce the write policy.
   */
  async _resolveReadTopic(topic, op) {
    if (typeof topic === 'string') {
      const id = topic.trim().toLowerCase();
      if (!isHexId(id)) {
        throw new PublishError(ErrorCodes.PUBLISH_INVALID_TOPIC,
          `peer.${op}: a string topic must be a ${id.length}-char hex topic ID — ` +
          `pass the full 66-hex id, or a descriptor object { region?, owner?, name, write? }`,
          { context: { topic } });
      }
      return {
        region: parseInt(id.slice(0, 2), 16),
        owner: null, name: null, write: null,
        topicId: id, topicIdBig: asId(id), byId: true,
      };
    }
    return this._resolveTopicOrThrow(topic, op);
  }

  async pub(topic, message, opts = {}) {
    const desc = await this._resolveTopicOrThrow(topic, 'pub');
    const am   = this._requireAxonaManager('pub');
    await this._assertRegionPopulated(am, desc.topicIdBig, PublishError, 'pub');   // REGION ROLES (default on since 4.165.0)

    // Signer (design v0.3 §5/§6): opts.signWith is an AUTHOR identity, or the
    // ANONYMOUS sentinel for a deliberately unsigned publish. There is NO default
    // author and NO fallback to the node key — omitting a signer is an error, never
    // silent anonymity. Run many personas through one peer by varying { signWith }.
    const anon   = opts.signWith === ANONYMOUS;
    const signId = anon ? null : (opts.signWith ?? null);
    if (!anon && !signId) {
      throw new PublishError(ErrorCodes.PUBLISH_NO_PUBLISH_IDENTITY,
        'peer.pub: name a signer — pass { signWith: <authorIdentity> }, or { signWith: ANONYMOUS } to ' +
        'publish unsigned. There is no default author, and the node key never signs publishes (key separation).',
        { context: { topic: desc.name } });
    }
    if (signId && (!signId.privateKey || typeof signId.pubkeyHex !== 'string')) {
      throw new PublishError(ErrorCodes.PUBLISH_SIGN_FAILED,
        'peer.pub: { signWith } must be an author identity exposing privateKey + pubkeyHex',
        { context: { topic: desc.name } });
    }
    // Owner-only topic: only the owner key may publish. Fail fast here (the root
    // enforces the same at ingress, so this just turns a silent drop into an error).
    // Compare the author's PUBLIC id (authorId) to the topic owner. In prod
    // authorId === pubkeyHex; in a shrunk sim profile authorId is the truncated
    // id the descriptor owner is also keyed on.
    const signerAuthorId = signId ? (signId.authorId ?? signId.pubkeyHex) : null;
    if (desc.write === 'owner' && signId && signerAuthorId.toLowerCase() !== desc.owner) {
      throw new PublishError(ErrorCodes.WRITE_POLICY_VIOLATION,
        `peer.pub: owner-only topic '${desc.name}' — only the owner key may publish ` +
        `(signer ${signerAuthorId.slice(0, 12)}… ≠ owner ${desc.owner.slice(0, 12)}…)`,
        { context: { topic: desc.name } });
    }

    let envelope;
    try {
      envelope = await buildEnvelope({
        topic:    { region: desc.region, owner: desc.owner, name: desc.name, write: desc.write },
        message,
        seq:      this._nextPubSeq(),
        identity: signId,
        sign:     !anon,
      });
    } catch (cause) {
      throw new PublishError(ErrorCodes.PUBLISH_SIGN_FAILED,
        `peer.pub: building envelope failed (${cause.message})`,
        { cause, context: { topic: desc.name } });
    }

    let json;
    try { json = JSON.stringify(envelope); }
    catch (cause) {
      throw new PublishError(ErrorCodes.PUBLISH_INVALID_MESSAGE,
        `peer.pub: message is not JSON-serializable (${cause.message})`,
        { cause, context: { topic: desc.name } });
    }
    // 4.164.0 THE FRAME IS THE LIMIT. The envelope rides inside a routed frame
    // as a JSON string value, so its quotes and backslashes are escaped again
    // and non-Latin text costs up to three bytes a unit. Measure what it will
    // cost on the wire, in UTF-8 bytes, and keep WIRE_FRAME_RESERVE for the
    // frame's own fields. Before 4.164.0 this compared `json.length` with 15 KiB:
    // a count of 16-bit units taken BEFORE the nesting, which let a legal publish
    // leave at about twice its checked size.
    const bodyBytes = wireBodyBytes(json);
    if (bodyBytes > WIRE_BODY_MAX) {
      throw new PublishError(ErrorCodes.PUBLISH_PAYLOAD_TOO_LARGE,
        `peer.pub: this message costs ${bodyBytes} bytes inside a frame; the limit is ${WIRE_BODY_MAX} ` +
        `(a ${WIRE_FRAME_CEILING}-byte frame on the wire, less ${WIRE_FRAME_RESERVE} for routing fields). ` +
        `Chunk large payloads with @axona/protocol/std/chunk.js (publishChunkedBytes).`,
        { context: { topic: desc.name, size: json.length, bodyBytes, max: WIRE_BODY_MAX, frameCeiling: WIRE_FRAME_CEILING } });
    }
    if (this._maxPublishBytes != null && json.length > this._maxPublishBytes) {
      throw new PublishError(ErrorCodes.PUBLISH_PAYLOAD_TOO_LARGE,
        `peer.pub: enveloped message ${json.length}B exceeds this app's own limit ${this._maxPublishBytes}B (maxPublishBytes). ` +
        `Chunk large payloads with @axona/protocol/std/chunk.js (publishChunkedBytes).`,
        { context: { topic: desc.name, size: json.length, max: this._maxPublishBytes } });
    }

    if (typeof am._latStage === 'function') am._latStage(envelope.msgId, 'pub:built');

    // Lookup-assisted publish (v4.3.1): warm the true-root hint before the first
    // publish so the PUB routes straight to the topic's emergent root instead of
    // stranding on the single-pass greedy walk (a one-shot publish never re-routes,
    // so a cold-hint strand = lost message). Bounded; no-op once warm.
    if (typeof am.warmRootHint === 'function') {
      try { await am.warmRootHint(desc.topicIdBig); } catch { /* proceed greedy */ }
    }

    // postHash = envelope.msgId makes the replay cache searchable by content hash
    // for peer.pull (A3). v0.3: no publisher anchor, no publishId — dedup is the
    // content-addressed msgId; placement is the topic id's region byte.
    am.pubsubPublish(desc.topicIdBig, json, { postHash: envelope.msgId });
    return envelope.msgId;
  }

  /**
   * Retract a previously-published message (Phase A #2) — "unsend".
   *
   * Only the ORIGINAL creator can kill a message: the kill is signed with
   * this peer's identity, and the topic's root axons accept it only if the
   * signing key matches the signer of the cached message. So you can only
   * kill messages you yourself signed. The kill is routed to the topic's
   * K-closest root axons, which drop it from their replay cache, record a
   * short-lived tombstone (so a lagging replica can't resurrect it), and
   * forward a delete marker to current subscribers — whose `sub` handlers
   * receive `{ topic, msgId, deleted: true }` so they can drop their local
   * copy.
   *
   * Best-effort, not a cryptographic unsend: a subscriber that already has
   * the plaintext can keep it; an offline subscriber may never see the
   * purge. And an anonymous (`sign:false`) message can't be killed — it has
   * no provable creator.
   *
   * @param {string} topic    the topic the message was published to
   * @param {string} msgId    the msgId returned by `peer.pub` (64-char hex)
   * @param {object} [opts]
   * @param {string|null} [opts.publisher]  topic-id mode; MUST match `pub`
   * @returns {Promise<{ ok: boolean }>}  ok:true once the kill is dispatched
   */
  async kill(topic, msgId, opts = {}) {
    if (typeof msgId !== 'string' || !/^[0-9a-f]{64}$/.test(msgId)) {
      throw new KillError(ErrorCodes.KILL_INVALID_MSGID,
        `peer.kill: msgId must be a 64-char hex string (the value peer.pub returned)`,
        { context: { topic, msgId } });
    }
    // A kill is authorized by AUTHORSHIP: the root accepts it only if its signer
    // matches the signer of the cached message. So a kill is signed by the SAME
    // author key that published the message — pass it as { signWith } (v0.3 §5).
    const author = opts.signWith;
    if (!author || !author.privateKey || typeof author.pubkeyHex !== 'string') {
      throw new KillError(ErrorCodes.KILL_SIGN_FAILED,
        'peer.kill: a kill must be signed by the author key that published the message — pass { signWith }',
        { context: { topic } });
    }
    const desc = await this._resolveTopicOrThrow(topic, 'kill');
    const am   = this._requireAxonaManager('kill');
    let kill;
    try {
      kill = await buildKill({ topicId: desc.topicId, msgId, seq: this._nextPubSeq(), identity: author });
    } catch (cause) {
      throw new KillError(ErrorCodes.KILL_SIGN_FAILED,
        `peer.kill: signing the kill failed (${cause.message})`,
        { cause, context: { topic, msgId } });
    }
    am.pubsubKill(desc.topicIdBig, kill);
    return { ok: true };
  }

  /**
   * @deprecated (v4.3.0) touch() is a NO-OP in the routing-only kernel (TTL extension
   * was never implemented; `_onTouch` does nothing) and is removed from the docs. The
   * method + wire type are retained as a harmless no-op for compatibility; do not use.
   * Keep a message alive past the 24h hold by re-publishing it.
   *
   * Touch a message (Phase A #7) — a keep-alive gated by TOPIC OWNERSHIP.
   * Always signed (for freshness); routed to the topic's K-closest roots,
   * each of which (if it holds the message) resets the message's hold-time
   * expiry to `now + hold` (bounded by its absolute 48h ceiling), moves it to
   * the head of the replay queue, and makes it the last entry to be evicted.
   * Use it to keep a still-relevant message (a pinned status, a current value)
   * alive past its default hold without re-publishing.
   *
   * Authority is self-authenticating and by topic, not by message authorship:
   * on an **open** topic (public, or a synthetic regional anchor) **anyone**
   * may touch; on an **owned** topic only the **owner** may (the touch signer's
   * pubkey must hash to the owner's nodeId suffix). Pass the same `publisher`
   * you published under so the right topic id is derived.
   *
   * @param {string} topic   the topic the message was published to
   * @param {string} msgId   64-char hex (the value `pub` returned)
   * @param {object} [opts]
   * @param {string|null} [opts.publisher]  same addressing mode used for pub
   * @returns {Promise<{ ok: true }>}
   */
  async touch(topic, msgId, opts = {}) {
    if (typeof msgId !== 'string' || !/^[0-9a-f]{64}$/.test(msgId)) {
      throw new TouchError(ErrorCodes.TOUCH_INVALID_MSGID,
        `peer.touch: msgId must be a 64-char hex string (the value peer.pub returned)`,
        { context: { topic, msgId } });
    }
    // Signed for freshness; authority is by topic — anyone may touch an OPEN topic,
    // only the owner an OWNED one (verified at the root). Pass the author as { signWith }.
    const author = opts.signWith;
    if (!author || !author.privateKey || typeof author.pubkeyHex !== 'string') {
      throw new TouchError(ErrorCodes.TOUCH_SIGN_FAILED,
        'peer.touch: a touch must be signed — pass { signWith } (an author key; on an owned topic it must be the owner)',
        { context: { topic } });
    }
    const desc = await this._resolveTopicOrThrow(topic, 'touch');
    const am   = this._requireAxonaManager('touch');
    let touch;
    try {
      touch = await buildTouch({ topicId: desc.topicId, msgId, seq: this._nextPubSeq(), identity: author });
    } catch (cause) {
      throw new TouchError(ErrorCodes.TOUCH_SIGN_FAILED,
        `peer.touch: signing the touch failed (${cause.message})`,
        { cause, context: { topic, msgId } });
    }
    am.pubsubTouch(desc.topicIdBig, touch);
    return { ok: true };
  }

  // peer.unpub() — REMOVED in v4.3.0 (decision 2026-06-25: keep kill, drop unpub).
  // It was a thin cache-clear, not a real owner topic-tombstone (no propagation, a
  // surviving replica or a new publish resurrected the feed). Per-message retraction
  // is peer.kill(); a whole feed is retired by killing its messages or letting the
  // 24h TTL expire. If atomic owner feed-destroy is ever needed, build it properly as
  // an owner-signed topic-tombstone — don't revive this.

  /**
   * Subscribe to `topic`.  Handler is invoked with the full envelope
   * `{ msgId, ts, topic, message, publisher }` for each delivery.
   *
   * @param {string}                       topic
   * @param {(envelope: object) => void}   handler
   * @param {object}                       [opts]
   * @param {'all'|'latest'|number}        [opts.since]  replay control:
   *   - omitted/undefined → live tail (future messages only)
   *   - 'latest'          → most recent cached message + future
   *   - 'all'             → everything in replay cache + future
   *   - timestamp (number) → messages newer than the timestamp + future
   * @returns {Promise<Subscription>}
   */
  async sub(topic, handler, opts = {}) {
    if (typeof handler !== 'function') {
      throw new SubscribeError(ErrorCodes.SUBSCRIBE_HANDLER_MISSING,
        'peer.sub: handler must be a function', { context: { topic } });
    }
    // Accepts a structured topic { region?, owner?, name, write? } OR a bare
    // 66-hex topic ID (the shareable read handle from deriveTopicId). To read
    // someone's owned feed by descriptor, pass their owner Author ID + the
    // feed's region + name + write:'owner' (the full descriptor that produced
    // the id) — or just the id they shared with you.
    const desc       = await this._resolveReadTopic(topic, 'sub');
    const am         = this._requireAxonaManager('sub');
    const topicIdBig = desc.topicIdBig;
    await this._assertRegionPopulated(am, topicIdBig, SubscribeError, 'sub');   // REGION ROLES (default on since 4.165.0)

    // Apply `since` mode by seeding AxonaManager's per-topic lastSeenTs
    // BEFORE the subscribe call.  AxonaManager passes lastSeenTs in the
    // subscribe envelope; the receiving axon's replay cache filters
    // strictly above it.
    this._applySince(am, topicIdBig, opts.since);

    // Register the handler and the dispatch hook before the network
    // call so deliveries that arrive between submit and resolve are
    // routed correctly.  Subscription's internal `_topicId` is BigInt
    // (kernel form); the public `sub.topicId` getter returns hex.
    const sub = new Subscription({
      peer: this, topicId: topicIdBig, topicName: desc.name ?? ('#' + desc.topicId.slice(0, 10)), handler, opts,
    });
    if (!this._subscriptions.has(topicIdBig)) this._subscriptions.set(topicIdBig, new Set());
    this._subscriptions.get(topicIdBig).add(sub);
    this._installDeliveryHook(am);

    // v4.64.0: NO lookup-assisted warm on subscribe. The SUBSCRIBE routes greedily
    // toward the topic id and every hop routes by its own synaptome; a pre-warmed
    // root hint would only pin a waypoint the neuromorphic layer may have already
    // restructured around, turning an optimal path into a poor one on resubscribe.
    // (The PUBLISH path still warms — see peer.pub — because a one-shot PUB has no
    // renewal to re-route it.)
    // 6c (Orion 6C-1): a standing lease is declared while ANY local subscription
    // to the topic asks for one.
    am.pubsubSubscribe(topicIdBig, { replayLatest: opts.since === 'latest', standing: [...this._subscriptions.get(topicIdBig)].some((s) => !!s._opts?.standing) });

    // Demand-driven metrics: subscribing to a metricTopic(dataId) turns metrics ON
    // for the underlying DATA topic — a renewable METRICSON lease routed to that
    // topic's root, which then publishes snapshots to this metric topic. ANY node
    // that roots the data topic honors it (no special/relay node); the lease lapses
    // when the last metric subscriber unsubscribes. See AxonaManager metrics block.
    if (isMetricTopicName(desc.name) && typeof am.pubsubMetricsOn === 'function') {
      const dataIdHex = dataTopicIdOf(desc);
      if (dataIdHex) {
        const dataBig = asId(dataIdHex);
        this._ensureMetricsPublisher(am);
        if (!this._metricDataByMetricTopic) this._metricDataByMetricTopic = new Map();
        this._metricDataByMetricTopic.set(topicIdBig, dataBig);
        am.pubsubMetricsOn(dataBig);
      }
    }

    this._markPersistDirty('subscriptions');
    return sub;
  }

  // Register (once) the hook the kernel calls to publish a metric snapshot: any
  // root with an active metrics lease produces a snapshot, and we publish it to
  // the derived metric topic — ANONYMOUS (the metric topic is open + advisory, so
  // no node exposes an author key just to emit infra stats).
  _ensureMetricsPublisher(am) {
    if (this._metricsPublisherSet || typeof am.setMetricsPublisher !== 'function') return;
    this._metricsPublisherSet = true;
    am.setMetricsPublisher((dataTopicIdHex, snapshot) =>
      this.pub(metricTopic(dataTopicIdHex), JSON.stringify(snapshot), { signWith: ANONYMOUS }));
  }

  /**
   * Unsubscribe from `topic` by name — the counterpart to `peer.sub`.
   *
   * Convenience over `subscription.stop()`: stops EVERY local subscription
   * this peer holds for the topic (you don't need to have kept the handle),
   * and — once the last one goes — sends the network unsubscribe so the
   * topic's root axons drop this peer from their subscriber set.  That
   * routed/​direct unsubscribe is self-only by construction: a peer may only
   * remove its OWN subscriberId (the B-1 invariant enforced at ingress), so
   * `unsub` can never be used to silence another peer.
   *
   * Idempotent: unsubscribing a topic you're not subscribed to is a no-op
   * that returns `{ ok: true, removed: 0 }`.
   *
   * `opts.publisher` selects the topic-id derivation mode — it MUST match
   * what you passed to `sub` (default = this peer's own feed, `null` =
   * public topic, a hex id = someone else's feed), or the derived topicId
   * won't match your subscription.
   *
   * @param {string} topic
   * @param {object} [opts]
   * @param {string|null} [opts.publisher]
   * @returns {Promise<{ ok: boolean, removed: number }>}
   */
  async unsub(topic, opts = {}) {
    // Derive the topicId exactly as sub() does so we target the same feed:
    // a descriptor OR the bare 66-hex topic id (the shareable read handle).
    // GH #64: this went through the descriptor-only resolver, so a reader who
    // subscribed by the id they were given could never unsubscribe from it.
    const desc       = await this._resolveReadTopic(topic, 'unsub');
    const topicIdBig = desc.topicIdBig;

    const set = this._subscriptions.get(topicIdBig);
    if (!set || set.size === 0) return { ok: true, removed: 0 };
    // Snapshot first — sub.stop() → _unsubscribeInternal mutates the set,
    // and the final removal triggers the network-level pubsubUnsubscribe.
    const subs = [...set];
    for (const sub of subs) await sub.stop();
    return { ok: true, removed: subs.length };
  }

  /**
   * Host a topic — store and serve it for other peers WITHOUT subscribing as
   * a consumer. This is the relay/infrastructure primitive: it makes the node
   * a willing root/replica so publishes land on it and subscribers can pull
   * replays from it, but it registers NO handler and delivers nothing to a
   * local application. Decoupled from `sub()` on purpose — hosting is "I'll
   * serve this for others," subscribing is "I want to receive this."
   *
   * Two forms:
   *   • `host()`           — host this node's own keyspace neighborhood: get
   *                          recruited as a root for whatever topics land near
   *                          this node's id ("host whatever lands near me").
   *   • `host(topic, opts)` — host one specific topic. `opts.publisher` selects
   *                          the topic-id derivation exactly like `sub()`
   *                          (default = this node's feed, `null` = public
   *                          topic, hex = someone else's feed).
   *
   * Wire-compatible with every existing kernel (reuses `subscribe-k`), so it
   * needs no flag day. Idempotent.
   *
   * @param {string} [topic]
   * @param {object} [opts]
   * @param {string|null} [opts.publisher]
   * @returns {Promise<{ ok: boolean, scope: 'keyspace'|'topic', topicId?: string }>}
   */
  async host(topic, opts = {}) {
    const am = this._requireAxonaManager('host');
    if (topic === undefined) {
      am.pubsubHostKeyspace(true);
      this._markPersistDirty('hosting');
      return { ok: true, scope: 'keyspace' };
    }
    const desc = await this._resolveTopicOrThrow(topic, 'host');
    // REGION ROLES (David 2026-11-13, answer 1): hosting holds the topic, so it
    // is a role, and a role stays in the topic's region.
    if (typeof am._regionIneligible === 'function' && am._regionIneligible(desc.topicIdBig)) {
      throw new PublishError(ErrorCodes.ROLE_OUT_OF_REGION,
        `peer.host: this node is in region 0x${extractS2Prefix(this._node.id).toString(16)} and the topic is in region 0x${extractS2Prefix(desc.topicIdBig).toString(16)}; a topic is hosted only by nodes in its own region`,
        { context: { topicRegion: extractS2Prefix(desc.topicIdBig), selfRegion: extractS2Prefix(this._node.id) } });
    }
    // ADDRESS RULE — hosting and owning are DISJOINT properties.
    //
    // A node may host a topic only if its own ADDRESS puts it in that topic's
    // keyspace neighbourhood. Owning a topic, publishing to it, caring about it,
    // or being its only publisher are NOT reasons to host it — and were the
    // reasons an app (this codebase's own MCP peer) hand-hosted its own channel
    // and quietly became a competing root for it.
    //
    // Why this has to be enforced, not documented: pubsubHost() joins the topic
    // tree, which creates a ROLE, and a role changes routing decisions —
    // wireHandlers gives a via-routed packet to a node BECAUSE it holds a role,
    // and the PUB path stamps with an existing role rather than resolving the
    // true root. So hosting a distant topic is exactly how you mint an interloper
    // root: it captures writes that readers, who route by the keyspace, never see.
    //
    // The test is deliberately CONSERVATIVE — refuse only when the node can
    // positively demonstrate it does not belong: K other nodes all strictly
    // closer to the topic than itself. A sparse or cold table (fewer than K
    // known candidates) cannot prove exclusion, so it is allowed — small
    // networks, sim transports and fresh nodes keep working. `host()` with no
    // topic (keyspace hosting) never reaches here; that IS the address rule.
    const near = await this._hostNeighbourhoodCheck(desc.topicIdBig);
    if (!near.ok) {
      throw new PublishError(ErrorCodes.HOST_NOT_IN_NEIGHBOURHOOD,
        `peer.host: this node is not in the keyspace neighbourhood of topic ${desc.topicId.slice(0, 12)}… — ` +
        `${near.closer} known nodes are closer. Hosting is decided by ADDRESS, never by ownership or interest; ` +
        `call host() with no topic to host this node's own neighbourhood.`,
        { context: { topicId: desc.topicId, closerNodes: near.closer, selfDistanceRank: near.rank } });
    }

    this._applySince(am, desc.topicIdBig, opts.since);
    am.pubsubHost(desc.topicIdBig);
    this._markPersistDirty('hosting');
    return { ok: true, scope: 'topic', topicId: desc.topicId };
  }

  /**
   * REGION ROLES (regionRoles.js; David 2026-11-13, answer 3): "No nodes found
   * in region is a sufficient error. The app can switch regions if needed."
   *
   * A pre-send guard for pub, sub and the two reads, armed only. A node IN
   * the topic's region is itself a node in that region and never refuses. Any
   * other node needs a LIVE node in the region: a peer it holds an open
   * channel to, or a hop that took its routed walk toward the topic. Every
   * in-region node is closer to the topic than every node outside it, so a
   * walk that can reach the region visits a node in it.
   *
   * WHAT IT IS NOT: proof the region is empty. It is what THIS node's channels
   * and its routed walk reached. An id in a table, or on a walk's path as the
   * hop a send failed to, is not a node. No open channel, a walk that fails
   * or times out, or one nobody took is "cannot say" and does not refuse. A
   * walk's verdict is reused for 5 s, so a publisher in a loop walks once.
   */
  async _assertRegionPopulated(am, topicIdBig, ErrCls, opName) {
    if (!am || am._regionRoles !== true) return;
    const selfId = this._node?.id;
    let topicRegion, selfRegion = null;
    try { topicRegion = extractS2Prefix(asId(topicIdBig)); } catch { return; }
    try { selfRegion = (typeof selfId === 'bigint') ? extractS2Prefix(selfId) : null; } catch { selfRegion = null; }
    if (selfRegion === topicRegion) return;
    const refuse = () => {
      throw new ErrCls(ErrorCodes.REGION_UNPOPULATED,
        `peer.${opName}: no nodes found in region 0x${topicRegion.toString(16)}; a topic is served only by nodes in its own region`,
        { context: { topicRegion, selfRegion } });
    };
    // LIVENESS (4.143.0; Orion 2d4ece07, David 2026-11-14 "Build the liveness
    // rule"). Through 4.142.0 this check read an ID as a node: an id returned
    // by findKClosest, or any id on the walk's path. On testnet 2026-11-13 a
    // host killed hours earlier was still named by a neighbour's table, and
    // the walk's path ends at the hop its send FAILED to, so a region whose
    // nodes were all dead read as populated and the app was told nothing.
    // Evidence now is a node that ANSWERED:
    //   1. A channel this node holds open, to a peer not marked dead. No RPC.
    //      None at all: cannot say. One in the topic's region: populated.
    //   2. Otherwise the ROUTED walk, and only the hops that took it. The
    //      final path element is dropped when the walk ended `node-down`, or
    //      ended `send-failed` at exactly that element (fail.next): it was
    //      chosen, never reached. ANY remaining hop in the region is a live
    //      node there (the last answered hop alone is not the test: a region
    //      with one live node hands the walk on, out of the region).
    //   A walk that fails, times out, ends `walk-deadline`, or leaves no
    //   answered hop is "cannot say": no error, nothing cached. And a walk
    //   that did not run to its end (see below) may say "populated" and may
    //   never say "empty".
    let peers;
    try { peers = this._usablePeers(); } catch { return; }                       // cannot ask: do not refuse
    if (!Array.isArray(peers) || peers.length === 0) return;                     // holds no live channel: cannot say
    // THE FAST PATH'S EVIDENCE AND ITS AGE (Aster 19657f77). "Open" is the
    // transport's word: connected, not marked dead, and not SUSPECT (stale by
    // the heartbeat) whichever pool the peer is in. It is as old as the
    // transport's own detection of a dead channel: a channel to a node that
    // died reads connected until the heartbeat or a failed send says
    // otherwise (measured on testnet 2026-11-14: 10.2 s on a bridge's channel
    // to a killed node, 19 s on a node's own direct channel). For that long this path can
    // answer "populated" for a region whose one known node just died. The
    // walk is not asked to confirm it: a send to that same peer would be the
    // only better evidence, and pub/sub is about to make it.
    for (const p of peers) {
      try {
        if (typeof p?.id !== 'bigint' || p.id === selfId || extractS2Prefix(p.id) !== topicRegion) continue;
        if (typeof this._isStalePeer === 'function' && this._isStalePeer(p.id)) continue;   // suspect: not evidence
        return;
      } catch { /* unreadable id: not a node in the region */ }
    }
    const now = Date.now();
    const cache = (this._regionSeen ??= new Map());
    const c = cache.get(topicRegion);
    if (c && now - c.at < REGION_SEEN_TTL_MS) { if (c.found) return; refuse(); }
    let walked = null, timer = null;
    const walkMs = Number.isFinite(this._regionWalkMs) && this._regionWalkMs > 0 ? this._regionWalkMs : 3000;
    try {
      walked = await Promise.race([
        this.lookup(asId(topicIdBig), { noCache: true }),
        new Promise((res) => { timer = setTimeout(() => res('__timeout__'), walkMs); if (timer && typeof timer.unref === 'function') timer.unref(); }),
      ]);
    } catch { walked = null; }
    finally { if (timer) clearTimeout(timer); }
    if (walked === '__timeout__' || !walked || !Array.isArray(walked.path) || walked.reason === 'walk-deadline') return;
    const answered = [];
    for (const raw of walked.path) {
      let id; try { id = asId(raw); } catch { continue; }
      if (typeof id !== 'bigint' || id === selfId) continue;
      answered.push(id);
    }
    if (answered.length) {
      const last = answered[answered.length - 1];
      let lastHex = null; try { lastHex = toHex(last).slice(0, 12); } catch { lastHex = null; }
      if (walked.reason === 'node-down' || (walked.reason === 'send-failed' && typeof walked.fail?.next === 'string' && lastHex !== null && lastHex === walked.fail.next)) answered.pop();
    }
    if (answered.length === 0) return;                                           // nobody took the walk: cannot say
    let found = false;
    for (const id of answered) {
      try { if (extractS2Prefix(id) === topicRegion) { found = true; break; } } catch { /* not a node in the region */ }
    }
    // AN INCOMPLETE WALK REFUSES NOTHING (4.146.0; David 2026-11-14 "Correct the
    // liveness rule"). Through 4.145.0 a walk cut short by a failed send or a
    // down node, with its unreached hop dropped, was read as "no node in the
    // region answered" and REFUSED. On testnet 2026-11-14 20:16Z a node whose
    // only peer was the bridge walked bridge → an old node → a dead member,
    // the send failed, and the app was told region 0x80 was empty while three
    // hosts were alive in it. A walk that stopped early says nothing about
    // what lies past the stop. Only a walk that ran to its end may refuse:
    // one that STALLED (no unvisited peer was closer) or found its target.
    // Every other ending (send-failed, node-down, the hop cap, a stop, a
    // thrown step, no reason at all) is "cannot say": no error, nothing kept.
    if (!found && !(walked.reason === 'stalled' || walked.stalled === true || walked.found === true)) return;
    cache.set(topicRegion, { found, at: Date.now() });
    if (!found) refuse();
  }

  /**
   * ADDRESS RULE test for host(topic): is this node in the topic's keyspace
   * neighbourhood?
   *
   * Deliberately asymmetric — it answers "can we PROVE this node does not
   * belong?", not "is this node definitely the best holder?". Refusing requires
   * positive evidence: at least K OTHER nodes strictly closer to the topic id
   * than we are. Anything less (sparse table, cold start, tiny network, sim
   * transport, lookup failure) is allowed, because a node that cannot see the
   * neighbourhood cannot be shown to be outside it — and a false refusal would
   * break legitimate hosting on small or freshly-joined networks.
   *
   * K matches the cohort candidate width the repair plane already uses for
   * "who could hold this topic" ((rootReplicas + 1) * 2), so the guard and the
   * replication machinery share one notion of neighbourhood instead of drifting.
   *
   * findKClosest(self-adjacent target) may include our own id; self is excluded
   * from the closer-count so we never count ourselves against ourselves.
   *
   * @param {bigint} topicIdBig
   * @returns {Promise<{ok: boolean, closer: number, rank: number|null}>}
   */
  async _hostNeighbourhoodCheck(topicIdBig) {
    const selfId = this._node?.id;
    if (typeof selfId !== 'bigint') return { ok: true, closer: 0, rank: null };  // no address → cannot judge

    const replicas = (typeof this._rootReplicas === 'number' && this._rootReplicas >= 0) ? this._rootReplicas : 2;
    const K = Math.max(3, (replicas + 1) * 2);

    let candidates;
    try { candidates = await this.findKClosest(topicIdBig, K + 1); }              // +1: self may occupy a slot
    catch { return { ok: true, closer: 0, rank: null }; }                          // lookup failed → allow
    if (!Array.isArray(candidates)) return { ok: true, closer: 0, rank: null };

    const selfDist = selfId ^ topicIdBig;
    let closer = 0;
    let others = 0;
    for (const raw of candidates) {
      let id;
      try { id = (typeof raw === 'bigint') ? raw : BigInt('0x' + String(raw)); } catch { continue; }
      if (id === selfId) continue;                                                // never count self against self
      others++;
      if ((id ^ topicIdBig) < selfDist) closer++;
    }
    // Too few OTHER nodes known to establish exclusion → allow.
    if (others < K) return { ok: true, closer, rank: closer + 1 };
    return { ok: closer < K, closer, rank: closer + 1 };
  }

  /**
   * Stop hosting — the counterpart to `host()`. `unhost()` with no topic
   * turns off keyspace hosting; `unhost(topic)` drops one hosted topic.
   * Does NOT touch your subscriptions. Idempotent.
   *
   * @param {string} [topic]
   * @param {object} [opts]
   * @param {string|null} [opts.publisher]
   * @returns {Promise<{ ok: boolean, scope: 'keyspace'|'topic' }>}
   */
  async unhost(topic, opts = {}) {
    const am = this._requireAxonaManager('unhost');
    if (topic === undefined) {
      am.pubsubHostKeyspace(false);
      this._markPersistDirty('hosting');
      return { ok: true, scope: 'keyspace' };
    }
    const desc = await this._resolveTopicOrThrow(topic, 'unhost');
    am.pubsubUnhost(desc.topicIdBig);
    this._markPersistDirty('hosting');
    return { ok: true, scope: 'topic' };
  }

  /** @internal — called by Subscription.stop() */
  async _unsubscribeInternal(sub) {
    // sub._topicId is the BigInt key (kernel form); sub.topicId getter
    // returns hex (display form).  Use BigInt for Map lookup.
    const key = sub._topicId;
    const set = this._subscriptions.get(key);
    if (set) {
      set.delete(sub);
      if (set.size > 0) {
        // 6c (Orion 6C-1): the lease follows the subscriptions that remain.
        try {
          const ms = this._requireAxonaManager('unsubscribe').mySubscriptions.get(key);
          if (ms) ms.standing = [...set].some((s) => !!s._opts?.standing);
        } catch { /* unsubscribe is best-effort */ }
      }
      if (set.size === 0) {
        this._subscriptions.delete(key);
        try {
          const am = this._requireAxonaManager('unsubscribe');
          am.pubsubUnsubscribe(key);
          // If this was a metric-topic subscription, drop the metrics lease on the
          // underlying data topic so its root stops publishing (soft-state turn-off).
          const dataBig = this._metricDataByMetricTopic?.get(key);
          if (dataBig !== undefined && typeof am.pubsubMetricsOff === 'function') { am.pubsubMetricsOff(dataBig); this._metricDataByMetricTopic.delete(key); }
        } catch { /* unsubscribe is best-effort */ }
      }
      this._markPersistDirty('subscriptions');
    }
  }

  /**
   * Pull a specific message by content hash.  The msgId is what
   * peer.pub() returned to the publisher and what subscribers receive
   * as `envelope.msgId`.
   *
   * Bounded by the K-closest set's replay cache window (~100 messages
   * per topic, ~60s grace).  Older messages return null and that's
   * expected — pull is for "did I miss this one?" not durable storage.
   *
   * Because msgId is content-derived and the topic is publisher-
   * scoped, the caller passes `{ topic, publisher }` so we can route
   * the request to the right K-closest set.
   *
   * @param {string} msgId
   * @param {object} opts
   * @param {string} opts.topic       application topic name
   * @param {string} opts.publisher   66-char hex node ID of the topic owner
   * @param {number} [opts.timeoutMs=1000]
   * @returns {Promise<object | null>} envelope or null
   */
  async pull(msgId, { topic, timeoutMs = 1000 } = {}) {
    // Phase A #6: msgId is OPTIONAL — pass null (or omit) to fetch the topic's
    // most-recent message; pass a 64-char hex msgId for a specific one.
    const wantsLatest = msgId === null || msgId === undefined;
    if (!wantsLatest && (typeof msgId !== 'string' || msgId.length !== 64)) {
      throw new PullError(ErrorCodes.PULL_INVALID_MSGID,
        `peer.pull: msgId must be a 64-char hex string, or null/omitted for the latest message`,
        { context: { msgId } });
    }
    const am = this._requireAxonaManager('pull');
    if (typeof am.requestPull !== 'function') {
      throw new PullError(ErrorCodes.PULL_AXONS_UNREACHABLE,
        'peer.pull: AxonaManager does not support requestPull',
        { context: {} });
    }
    const desc       = await this._resolveReadTopic(topic, 'pull');
    const topicIdBig = desc.topicIdBig;
    // REGION ROLES (David 2026-11-13: "a read in a region with no nodes raises
    // the same error"). Default off; the same guard as pub and sub.
    await this._assertRegionPopulated(am, topicIdBig, PullError, 'pull');
    const outcome = await am.requestPull(topicIdBig, wantsLatest ? null : msgId, { timeoutMs });
    // requestPull is TAGGED as of Q1. peer.pull keeps its documented envelope|null
    // shape so existing callers are unaffected; peer.pullOutcome() exposes the full
    // outcome for callers that must distinguish timeout from empty from invalid.
    const result = outcome && outcome.kind === 'response' ? outcome.envelope : null;
    if (!result) return null;

    // requestPull returns the parsed payload — which is the JSON we
    // wrote in pub(): the envelope itself.  Some legacy AxonaManagers
    // return a SignedPost shape; we surface either, leaving
    // verification to the caller via verifyEnvelope().
    if (result && typeof result === 'object' &&
        typeof result.msgId === 'string' &&
        typeof result.ts === 'number') {
      return result;
    }
    // Legacy / unknown shape — return as-is so caller can inspect.
    return result;
  }

  /**
   * Declare THIS author's class (voluntary self-asserted provenance). Publishes a
   * signed `axona:author-class:v1` attestation to the author's own owner-only
   * profile topic — so only that author can set its own class, and any reader can
   * resolve it from the Author ID alone. NOT a gate: nothing reads it before
   * routing. A human-facing app wires its "I am human" toggle to this; infra nodes
   * self-identify (a bridge declares 'bridge', a relay 'relay'); an automated
   * app/feed declares 'service'.
   * @param {'agent'|'human'|'service'|'instrument'|'bridge'|'relay'} cls
   * @param {object} o
   * @param {object} o.signWith            the author identity to declare for + sign with
   * @param {string} [o.operator]          self-asserted operator (pubkey/handle); unverified
   * @param {object} [o.operatorSignWith]  an operator identity → attaches a verified countersignature (v1.1)
   * @param {string} [o.label]
   * @returns {Promise<{ msgId:string, attestation:object }>}
   */
  async setAuthorClass(cls, { signWith, operator = null, operatorSignWith = null, label = null } = {}) {
    if (!signWith || typeof signWith.pubkeyHex !== 'string') {
      throw new PublishError(ErrorCodes.PUBLISH_NO_PUBLISH_IDENTITY,
        'peer.setAuthorClass: signWith must be an author identity', { context: {} });
    }
    const attestation = await buildAuthorClass({ class: cls, operator, label, signWith, operatorSignWith });
    const msgId = await this.pub(authorClassTopic(signWith.pubkeyHex), JSON.stringify(attestation), { signWith });
    return { msgId, attestation };
  }

  /**
   * Like pull(), but returns the TAGGED outcome instead of collapsing it:
   *   { kind:'response', envelope }       a responder answered and holds this
   *   { kind:'response', envelope:null }  a responder answered and holds nothing
   *   { kind:'timeout', timeoutMs }       nobody answered in time
   *   { kind:'invalid-response', reason } a reply arrived and would not parse
   *
   * pull() cannot express the difference and never could — it returns null for the
   * last three. Callers that must not treat silence as absence should use this.
   * NOTE: envelope:null is ONE RESPONDER's negative, not proof the network is empty.
   */
  async pullOutcome(msgId, { topic, timeoutMs = 1000 } = {}) {
    // Mirrors pull()'s validation (Aster, Q1 review). Two public entry points onto
    // the same read must not disagree about what a valid msgId is — the lenient one
    // becomes the way callers accidentally bypass the check.
    const wantsLatestEarly = msgId === null || msgId === undefined;
    if (!wantsLatestEarly && (typeof msgId !== 'string' || msgId.length !== 64)) {
      throw new PullError(ErrorCodes.PULL_INVALID_MSGID,
        'peer.pullOutcome: msgId must be a 64-char hex string, or null/omitted for the latest message',
        { context: { msgId } });
    }
    const am = this._requireAxonaManager('pullOutcome');
    const desc = await this._resolveReadTopic(topic, 'pullOutcome');
    await this._assertRegionPopulated(am, desc.topicIdBig, PullError, 'pullOutcome');   // REGION ROLES: the same guard as pull (two entry points onto one read must not disagree)
    const wantsLatest = msgId === null || msgId === undefined;
    return am.requestPull(desc.topicIdBig, wantsLatest ? null : msgId, { timeoutMs });
  }

  /**
   * Resolve an author's self-declared class from its Author ID alone. Pulls the
   * author's owner-only profile topic and verifies the attestation. Returns
   * `{ class:'agent'|'human'|'service'|'instrument'|'bridge'|'relay'|'unstated', operator, operatorVerified, label, ts }`;
   * any missing/invalid/unparseable attestation resolves to `'unstated'` (never a
   * default class). `operatorVerified` is true only for a valid v1.1 countersignature.
   * @param {string} authorId 64-hex Author ID
   */
  async getAuthorClass(authorId, { timeoutMs = 1000 } = {}) {
    if (typeof authorId !== 'string' || authorId.length !== 64) {
      throw new PullError(ErrorCodes.PULL_INVALID_MSGID,
        'peer.getAuthorClass: authorId must be a 64-char hex Author ID', { context: { authorId } });
    }
    const env = await this.pull(null, { topic: authorClassTopic(authorId), timeoutMs });
    if (!env || env.message == null) return { class: 'unstated', operator: null, operatorVerified: false };
    let att;
    try { att = typeof env.message === 'string' ? JSON.parse(env.message) : env.message; }
    catch { return { class: 'unstated', operator: null, operatorVerified: false, reason: 'unparseable' }; }
    const v = await verifyAuthorClass(att, { expectedAuthor: authorId });
    if (!v.ok) return { class: 'unstated', operator: null, operatorVerified: false, reason: v.reason };
    return { class: v.class, operator: v.operator, operatorVerified: v.operatorVerified, label: v.label, ts: v.ts, author: v.author };
  }

  /**
   * One-shot read of a topic's latest metrics snapshot. Works for BOTH open and
   * owned data topics (their metric topic is open + advisory either way).
   *
   * Mechanism: metrics are DEMAND-DRIVEN (v4.12.0) — subscribing to
   * metricTopic(dataId), which this call does internally, routes a renewable
   * METRICSON lease to the data topic's root(s); while leased, each rooting node
   * publishes a signed snapshot every ~20s. Under the v4.10.0 cohort model EVERY
   * co-hosting root publishes its own snapshot, so this call collects them across
   * a short window and AGGREGATES: `subscribers` is summed (each root reports its
   * own subset), `current_count`/`seq`/`bytes` are maxed (they converge across the
   * cohort via anti-entropy; max tolerates a lagging member).
   *
   * TIMING: on a COLD topic (no recent watcher) the first snapshot arrives ~2-20s
   * after demand turns on — beyond the default 1500ms window — so the first call
   * returns stale:true unless a snapshot from a prior watcher is still in the 48h
   * replay cache. Retry, pass a wider timeoutMs (25_000 spans one cadence), or —
   * for a live dashboard — **prefer `sub(metricTopic(dataId), …)` directly**;
   * this one-shot is a convenience.
   *
   * @param {string} topic
   * @param {object} [opts]
   * @param {number} [opts.timeoutMs=1500]  window to collect cohort snapshots
   * @returns {Promise<{ current_count:number, seq:number, subscribers:number,
   *   bytes:number, publishes:number, ts:number|null, signer:string|null,
   *   cohortSize:number, stale:boolean }>}
   *   `current_count` = messages currently in cache (live, non-expired/non-killed);
   *   `seq` = the root's dense message counter (monotonic high-water — total events
   *   ever emitted, incl. kills); `subscribers` = topic-wide total across the cohort;
   *   `cohortSize` = # of distinct roots that reported; `stale:true` ⇒ no snapshot
   *   seen. Advisory: the metric topic is open, so check `signer` for provenance.
   */
  async metrics(topic, { timeoutMs = 1500 } = {}) {
    const desc   = await this._resolveReadTopic(topic, 'metrics');
    const mTopic = metricTopic(desc.topicId);     // open, derived; same for owned + open data topics
    // Collect every cohort member's snapshot over the window, keyed by the computing
    // node (`by`), keeping each node's freshest. One snapshot = one partial cohort view,
    // so we wait the full window rather than taking the first.
    const byNode = new Map();
    let handle = null;
    await new Promise((resolve) => {
      // NOTE: do NOT unref this timer — it is the sole resolver of the collection
      // window (the callback only accumulates), so it must keep the loop alive for
      // the full window; unref'ing lets the process exit before it fires (hang).
      const timer = setTimeout(resolve, timeoutMs);
      this.sub(mTopic, (env) => {
        let s = env?.message;
        if (typeof s === 'string') { try { s = JSON.parse(s); } catch { return; } }
        if (!s || typeof s !== 'object') return;
        const ts = Number(s.ts ?? env?.publishTs ?? 0);
        const by = s.by ?? env?.signerPubkey ?? s.signer ?? 'unknown';
        const prev = byNode.get(by);
        // Prefer the envelope's cryptographic signer over the self-asserted body field.
        if (!prev || ts >= prev._ts) byNode.set(by, { ...s, signer: env?.signerPubkey ?? s.signer ?? null, _ts: ts });
      }, { since: 'all' }).then((h) => { handle = h; }).catch(() => { clearTimeout(timer); resolve(); });
    });
    try { if (handle && typeof handle.stop === 'function') await handle.stop(); } catch { /* */ }

    const snaps = [...byNode.values()];
    if (snaps.length === 0) {
      return { current_count: 0, seq: 0, subscribers: 0, bytes: 0, publishes: 0, ts: null, signer: null, cohortSize: 0, stale: true };
    }
    const max = (f) => snaps.reduce((m, s) => Math.max(m, Number(s[f] ?? 0)), 0);
    const sum = (f) => snaps.reduce((a, s) => a + Number(s[f] ?? 0), 0);
    const newest = snaps.reduce((a, b) => (b._ts >= a._ts ? b : a));
    return {
      current_count: max('current_count'),   // converges across cohort → max
      seq:           max('seq'),             // monotonic counter → max is the true high-water
      subscribers:   sum('subscribers'),     // per-member subset → sum = topic-wide total
      bytes:         max('bytes'),
      publishes:     max('publishes'),        // present only if a publisher tracks it; else 0
      ts:            newest.ts ?? null,
      signer:        newest.signer ?? null,
      cohortSize:    snaps.length,            // # of distinct roots that reported
      stale:         false,
    };
  }

  /**
   * Enumerate the topics this peer currently ROOTS, each with its signed topic
   * descriptor and a locally-computed metric snapshot — synchronous, no network
   * (metrics() reads the published snapshot instead). The producer side of the
   * derived-metric-topic convention (`metricTopic()`): an infrastructure root
   * walks this on a timer, skips only metric topics (recursion guard), and
   * republishes each topic's snapshot to metricTopic(topicId) — owned AND open
   * (v4.3.0: owned topics' metrics are public too, so anyone can subscribe).
   *
   * @returns {Array<{ topicId:string, descriptor:object|null,
   *                   current_count:number, subscribers:number, bytes:number }>}
   *          Empty if no AxonaManager is wired (e.g. a routing-only peer).
   */
  rootedTopics() {
    const am = this._axonaManager;
    if (!am || typeof am.rootedTopics !== 'function') return [];
    return am.rootedTopics();
  }

  // ─── Direct messaging (v1.0 API) ──────────────────────────────────
  //
  // Three primitives that ride directly on the underlying Transport
  // contract without going through pub/sub:
  //
  //   await peer.send(targetId, message)    — RPC; awaits reply
  //   peer.notify(targetId, message)        — fire-and-forget
  //   peer.onMessage(handler)               — receive direct msgs
  //
  // `targetId` is the 66-char hex node ID of the peer. The peer must
  // already be in the synaptome (transport.openConnection completed)
  // — direct messaging assumes a working channel.  Routing to peers
  // we haven't established a channel with is the responsibility of
  // higher layers (e.g. AxonaPeer.lookup); that's not in scope here.
  //
  // Wire type used between peers is 'axona:direct' so it doesn't
  // collide with the existing typed transport surfaces (lookup_step,
  // reinforce, pubsub:*, etc.).

  /**
   * Send a direct message to `targetId` and await the remote handler's
   * return value (RPC-style).
   *
   * @param {string} targetId 66-char hex node ID
   * @param {*}      message  JSON-serializable
   * @returns {Promise<*>}     remote handler's return value
   */
  async send(targetId, message) {
    if (!isHexId(targetId)) {
      throw new TypeError(`peer.send: targetId must be 66-char hex, got ${typeof targetId}`);
    }
    const t = this._requireTransport('send');
    // Public API: hex.  Transport contract: BigInt.  Convert at boundary.
    return t.send(fromHex(targetId), 'axona:direct', { from: this._nodeIdHex(), message });
  }

  /**
   * Fire-and-forget direct message.  Resolves once enqueued, NOT
   * when delivered.
   *
   * @param {string} targetId
   * @param {*}      message
   * @returns {Promise<void>}
   */
  async notify(targetId, message) {
    if (!isHexId(targetId)) {
      throw new TypeError(`peer.notify: targetId must be 66-char hex, got ${typeof targetId}`);
    }
    const t = this._requireTransport('notify');
    // Public API: hex.  Transport contract: BigInt.  Convert at boundary.
    return t.notify(fromHex(targetId), 'axona:direct', { from: this._nodeIdHex(), message });
  }

  /**
   * Register a handler for inbound direct messages.  At most one
   * handler — calling onMessage again replaces the previous handler.
   *
   * The handler signature is `(senderId, message) => reply | void`:
   *   - For peer.send() callers: any value returned (or its promise)
   *     becomes the resolution of the caller's send().
   *   - For peer.notify() callers: the return value is discarded.
   *
   * @param {(senderId: string, message: any) => any} handler
   */
  onMessage(handler) {
    if (typeof handler !== 'function') {
      throw new TypeError('peer.onMessage: handler must be a function');
    }
    this._directMessageHandler = handler;
    this._installDirectHandlers();
  }

  _installDirectHandlers() {
    if (this._directHandlersInstalled) return;
    const t = this._transport;
    if (!t || !_canReceiveDispatch(t)) return;

    registerFrame(t, 'axona:direct', async (fromId, payload) => {
      const h = this._directMessageHandler;
      if (!h) return undefined;
      // The wire fromId is the transport's notion:
      //   - web transport (bound): BigInt nodeId
      //   - web transport (pre-bind): meshId string
      //   - sim transport: hex string
      // The user-facing senderId surface is always hex.  payload.from
      // is the sender's self-reported hex id — we prefer the transport's
      // since it's bound at handshake time.
      const senderId =
        (typeof fromId === 'bigint')                  ? toHex(fromId) :
        (typeof fromId === 'string' && isHexId(fromId)) ? fromId :
        (payload?.from ?? null);
      return await h(senderId, payload?.message);
    }, { registry: this._b6door, transportKind: 'request' });
    registerFrame(t, 'axona:direct', (fromId, payload) => {
      const h = this._directMessageHandler;
      if (!h) return;
      const senderId =
        (typeof fromId === 'bigint')                  ? toHex(fromId) :
        (typeof fromId === 'string' && isHexId(fromId)) ? fromId :
        (payload?.from ?? null);
      try { h(senderId, payload?.message); }
      catch { /* notification handler errors swallow */ }
    }, { registry: this._b6door, transportKind: 'notification' });
    this._directHandlersInstalled = true;
  }

  // ─── Diagnostics + log/error/upgrade event surfaces (A6) ──────────
  //
  // Apps consume these for observability:
  //
  //   peer.health()         → snapshot of synaptome / axon / connections
  //                            / replay-cache / wireVersion / uptime
  //   peer.onLog(level, h)  → 'debug' | 'info' | 'warn' | 'error'
  //   peer.onError(h)       → fires on background AxonaError emissions
  //   peer.onUpgradeRequired(h) → fires on version-handshake mismatch
  //
  // The underlying log/error/upgrade events come from the transport
  // layer (today via the `log` callback we passed to the factory).
  // The peer offers a typed event surface on top so apps don't need
  // to wire transport-specific callbacks themselves.

  /**
   * Synchronous diagnostic snapshot.  Stable shape:
   *
   *   {
   *     nodeId:           '<hex>',
   *     synaptomeSize:    number,
   *     peers:            string[],
   *     subscriptions:    number,
   *     axonRoles:        Array<{topic, isRoot, nature, holder, subscribers,
   *                              children, cacheSize, lastReplicaAt,
   *                              lastReplicaAgeMs}>,
   *     axonRolesComplete: boolean,   // false = inspection failed/unavailable
   *     wireVersion:      string | null,
   *     started:          boolean,
   *     transport:        { boundCount, meshChannels, meshOpen,
   *                         meshBound, bridgeState } | null,
   *     meshDegraded:     boolean,
   *   }
   *
   * `transport` is populated only for transports that expose the web
   * observability surface (boundPeers / .mesh / .webrtc); it is null
   * for the sim/node transports.  `meshDegraded` is the routing-truth
   * invariant: data channels are OPEN but the axona/4 handshake has not
   * bound them into the synaptome — i.e. the mesh looks connected at the
   * WebRTC layer while carrying no authenticated routing.  This is the
   * exact condition the v2.4.0 demo bug hid behind a healthy-looking dot
   * grid.  A single true tick can be a normal mid-handshake transient;
   * consumers should treat a value that stays true across several polls
   * as the real signal.
   *
   * Heavy implementations (per-replay-cache byte sizes, traffic
   * counters) can be added later.  This is intentionally cheap so
   * apps can poll it on a UI tick.
   *
   * @returns {object}
   */

  // REF-1.1 M1 canary surface. Delegates to the peer's AxonaManager. Both are
  // read-only shadow inspectors — no effect on dispatch. `frameRegistryShadow()`
  // returns { built, rows, traces } (built=false unless constructed with
  // frameRegistry:true); `frameRegistrySummary()` returns the shadow INVARIANT
  // counters { built, rows, total, faults, dropped, faultKinds, verdicts, byType,
  // ringSize } — the numbers the telemetry-only canary reports (invariant holds iff
  // faults===0 and no 'threw'/'trace-fault' verdict). Empty/inert if not armed.
  //
  // The pre-lazy-build fallbacks below MUST return the SAME key set the built
  // manager returns (council F2, 6dd4344): a canary reading summary.dropped before
  // _requireAxonaManager must get 0, not undefined. Keep these shapes in lockstep
  // with AxonaManager.frameRegistryShadow / frameRegistrySummary.
  frameRegistryShadow() {
    const am = this._axonaManager;
    return (am && typeof am.frameRegistryShadow === 'function')
      ? am.frameRegistryShadow()
      : { built: false, rows: 0, traces: [] };
  }

  frameRegistrySummary() {
    const am = this._axonaManager;
    return (am && typeof am.frameRegistrySummary === 'function')
      ? am.frameRegistrySummary()
      : { built: false, observing: false, rows: 0, total: 0, faults: 0, unobserved: 0, covered: 0, dropped: 0, faultKinds: {}, verdicts: {}, byType: {}, ringSize: 0 };
  }

  health() {
    const am = this._axonaManager
            ?? (this._engine?.axonaManagerFor?.(this._node))
            ?? this._engine?._axonaManagers?.get?.(this._node.id)
            ?? null;
    // AN EMPTY INVENTORY AND A FAILED ONE MUST NOT LOOK ALIKE (Aster, 655).
    //
    // This used to swallow an inspection failure into an empty array, so
    // "this node holds no roles" and "I could not read this node's roles"
    // produced byte-identical output. A census that unions axonRoles across
    // the fleet would silently count a throwing node as a clean zero — the
    // false-empty this project keeps paying for, one layer up from the false
    // zero. axonRolesComplete says which one you are looking at.
    const axonRoles = [];
    let axonRolesComplete = false;
    if (am && typeof am.inspectRoles === 'function') {
      try {
        for (const r of am.inspectRoles()) {
          // CARRY THE WHOLE ROW, DO NOT RE-NARROW IT (2026-10-01).
          //
          // inspectRoles() already computes nature, holder, subscribers and the
          // replica stamps, and this loop used to copy four fields and drop the
          // rest one line later. The cost was not theoretical: a relay's
          // SIGUSR1 health-dump is the only role-level view that exists on a
          // relay — relays serve no /diag — so "does this node hold a role with
          // no subscribers and no messages" was unanswerable anywhere outside a
          // bridge, on 52 of the fleet's 54 nodes, because of this discard.
          //
          // subscribers is the field that question turns on. nature separates a
          // standby BACKUP (retained deliberately, exempt from the empty/idle
          // reapers) from a ROOT holding nothing. lastReplicaAgeMs says when
          // this observer last recorded a replica — activity evidence, and NOT
          // proof the principal still exists or that the topic is non-empty
          // (Aster, council 650). Null means never stamped, never "infinitely
          // old".
          axonRoles.push({
            topic:            r.topicId,
            isRoot:           !!r.isRoot,
            nature:           r.nature ?? null,
            holder:           r.holder ?? null,
            subscribers:      typeof r.subscribers === 'number' ? r.subscribers : null,
            children:         Array.isArray(r.children) ? r.children.length : 0,
            cacheSize:        r.replayCacheSize ?? r.cacheSize ?? 0,
            lastReplicaAt:    r.lastReplicaAt ?? null,
            lastReplicaAgeMs: r.lastReplicaAgeMs ?? null,
            backupOf:         typeof r.backupOf === 'string' ? r.backupOf : null,   // 4.176.0: the sender a backup reports; null otherwise. Operator-only surface.
          });
        }
        axonRolesComplete = true;
      } catch { /* best-effort; axonRolesComplete stays false */ }
    }
    let hosting = null;
    if (am && typeof am.inspectHosting === 'function') {
      try { hosting = am.inspectHosting(); } catch { /* best-effort */ }
    }
    // Axonic admission (v4.46.0). Surfaced because a node that is silently
    // refusing — or silently floored past its own budget — is exactly the state
    // we spent a diagnosis cycle unable to see on prod (roles=0 while rooting,
    // then roles=720 with no way to know it had declared itself full).
    let admission = null;
    let rewarm = null;   // R5
    if (am && typeof am.inspectAdmission === 'function') {
      try { admission = am.inspectAdmission(); } catch { /* best-effort */ }
      try { rewarm = am.inspectRewarm?.() ?? null; } catch { /* best-effort */ }   // R5
    }
    // ── transport / routing-truth observability ──────────────────────
    // Web transport exposes boundPeers() (authenticated nodeIds), .mesh
    // (DC-level peer snapshot), and .webrtc (mesh-only bind set).  Sim
    // and node transports lack these — `transport` stays null for them.
    let transport = null;
    let meshDegraded = false;
    const t = this._transport;
    if (t) {
      let boundCount = null, meshChannels = null, meshOpen = null, meshBound = null;
      try {
        if (typeof t.boundPeers === 'function') boundCount = t.boundPeers().length;
      } catch { /* best-effort */ }
      try {
        if (t.mesh && typeof t.mesh.getPeers === 'function') {
          const mp = t.mesh.getPeers();
          meshChannels = mp.length;
          meshOpen     = mp.filter(p => p && p.state === 'open').length;
        }
      } catch { /* best-effort */ }
      try {
        if (t.webrtc && typeof t.webrtc.boundPeers === 'function') {
          meshBound = t.webrtc.boundPeers().length;
        }
      } catch { /* best-effort */ }
      let signaling = null;
      try {
        if (typeof t.signalStats === 'function') signaling = t.signalStats();
      } catch { /* best-effort */ }
      if (meshChannels !== null || boundCount !== null) {
        transport = {
          boundCount, meshChannels, meshOpen, meshBound,
          bridgeState: t.bridgeState ?? null,
          signaling,   // W1: mesh-vs-bridge signaling split ({meshMsgs,bridgeMsgs,bridgeMsgFraction,...})
        };
        // Open data channels with materially fewer authenticated binds
        // ⇒ routing is not flowing despite a connected-looking mesh.
        // Require a gap of ≥2 so a single in-flight handshake doesn't
        // trip the flag.
        if (meshOpen !== null && meshBound !== null) {
          meshDegraded = meshOpen >= 2 && (meshOpen - meshBound) >= 2;
        }
      }
    }

    let degree = null;   // G3: M / I / usable from the ONE iterator the selectors read
    try { degree = this._degreeReport(); } catch { degree = null; }
    return {
      nodeId:        this._nodeIdHex(),
      synaptomeSize: this._node?.synaptome?.size ?? 0,
      degree,
      peers:         this.peers(),
      subscriptions: this._subscriptions.size,
      axonRoles,
      axonRolesComplete,   // false = could not read them, NOT "there are none"
      hosting,
      admission,
      rewarm,              // R5: mesh re-warm asks + backoff
      wireVersion:   this._transport?.wireVersion ?? null,
      // Emit-side lookahead census (4.81.0). Cheap to read and it travels with
      // the rest of health, so a relay's SIGUSR1 dump can carry it without a
      // second mechanism.
      lookahead:     (() => { try { return this.lookaheadStats(); } catch { return null; } })(),
      servingCapable: (() => { try { return { ...(this._servingCapableStats ?? { calls: 0, capable: 0, incapable: 0, exception: 0 }), now: this._servingCapable() }; } catch { return null; } })(),   // R4
      perimeter:     (() => { try { return this.perimeterStats(); } catch { return null; } })(),   // Perimeter v0.1–v0.3
      pex:           (() => { try { return this.pexStats(); } catch { return null; } })(),         // P2 peer exchange (4.126.0)
      noPath:        (() => { try { return this.noPathStats(); } catch { return null; } })(),      // P3 no-path deferral (4.126.0)
      started:       this._started === true,
      transport,
      meshDegraded,
    };
  }

  /**
   * Subscribe to log-level events.
   * @param {'debug'|'info'|'warn'|'error'} level
   * @param {(msg: string, context?: object) => void} handler
   * @returns {() => void} unsubscribe
   */
  onLog(level, handler) {
    if (!['debug', 'info', 'warn', 'error'].includes(level)) {
      throw new TypeError(`peer.onLog: level must be one of debug|info|warn|error, got ${String(level)}`);
    }
    if (typeof handler !== 'function') {
      throw new TypeError('peer.onLog: handler must be a function');
    }
    if (!this._logHandlers) this._logHandlers = new Map();
    if (!this._logHandlers.has(level)) this._logHandlers.set(level, new Set());
    const set = this._logHandlers.get(level);
    set.add(handler);
    this._installTransportLogHook();
    return () => set.delete(handler);
  }

  /**
   * Subscribe to background AxonaError emissions (things the kernel
   * surfaces asynchronously rather than throwing — e.g. transport
   * failures during heartbeat, persistence-layer warnings).
   *
   * @param {(err: AxonaError) => void} handler
   * @returns {() => void} unsubscribe
   */
  onError(handler) {
    if (typeof handler !== 'function') {
      throw new TypeError('peer.onError: handler must be a function');
    }
    if (!this._errorHandlers) this._errorHandlers = new Set();
    this._errorHandlers.add(handler);
    return () => this._errorHandlers.delete(handler);
  }

  /**
   * Subscribe to wire-version handshake mismatches.  Handler receives
   * the UpgradeRequiredError with full context (reason, server
   * version, client version, downloadUrl).
   *
   * @param {(err: AxonaError) => void} handler
   * @returns {() => void} unsubscribe
   */
  onUpgradeRequired(handler) {
    if (typeof handler !== 'function') {
      throw new TypeError('peer.onUpgradeRequired: handler must be a function');
    }
    if (!this._upgradeHandlers) this._upgradeHandlers = new Set();
    this._upgradeHandlers.add(handler);
    return () => this._upgradeHandlers.delete(handler);
  }

  // ── internal: emit helpers + transport log hook ────────────────────

  /** @internal — kernel/transport modules call this. */
  _emitLog(level, msg, context) {
    const set = this._logHandlers?.get(level);
    if (!set || set.size === 0) return;
    for (const h of set) { try { h(msg, context); } catch { /* swallow */ } }
  }

  /** @internal — kernel modules call this on background errors. */
  _emitError(err) {
    if (!this._errorHandlers || this._errorHandlers.size === 0) return;
    for (const h of this._errorHandlers) { try { h(err); } catch { /* swallow */ } }
    // UpgradeRequired errors fan to their own channel too.
    if (err?.code === 'UPGRADE_REQUIRED' && this._upgradeHandlers) {
      for (const h of this._upgradeHandlers) { try { h(err); } catch { /* swallow */ } }
    }
  }

  _installTransportLogHook() {
    if (this._transportLogHooked) return;
    const t = this._transport;
    if (!t) return;
    // Transports accept a log(event, data) callback at construction.
    // For the kernel-side event surface we wrap any pre-existing log
    // hook (preserved via t._log if present) so both consumers still
    // get fed.  Falls back gracefully on transports without _log.
    const orig = (typeof t._log === 'function') ? t._log : (() => {});
    t._log = (event, data) => {
      try { orig(event, data); } catch { /* keep going */ }
      // Heuristic: events containing 'failed' or 'error' route to warn.
      const level = (event.includes('failed') || event.includes('error'))
        ? 'warn' : 'debug';
      this._emitLog(level, event, data);
    };
    this._transportLogHooked = true;
  }

  _requireTransport(callerName) {
    const t = this._transport ?? this._engine?.transport ?? null;
    if (!t) {
      throw new Error(`peer.${callerName}: no transport available; ` +
        'pass {transport} to the AxonaPeer constructor');
    }
    return t;
  }

  // ── AxonaManager glue ────────────────────────────────────────────

  // Forward AxonaManager's 24 security drop-path logs (bad-signature, stale,
  // oversize, posthash-mismatch, unauthorized kill/touch/unpub, …) to this
  // peer's onLog surface. Idempotent per manager instance; defensively
  // optional so an older vendored AxonaManager without setLogSink is a no-op.
  _wireManagerLog(am) {
    if (am && typeof am.setLogSink === 'function' && this._managerLogWired !== am) {
      am.setLogSink((level, msg, context) => this._emitLog(level, msg, context));
      this._managerLogWired = am;
    }
    // Wire the metrics publisher eagerly so ANY node that ever roots a topic with
    // an active metrics lease publishes its snapshots — including a headless host()
    // relay that never subscribes to a metric topic itself.
    if (am) this._ensureMetricsPublisher(am);
    return am;
  }

  _requireAxonaManager(callerName) {
    if (this._axonaManager) return this._wireManagerLog(this._axonaManager);
    // Fallback 1: ask the engine for this node's AxonaManager.  Different
    // engine builds expose this differently; we probe in priority
    // order and cache the result.
    const engine = this._engine;
    let am = null;
    if (typeof engine?.axonaManagerFor === 'function') {
      am = engine.axonaManagerFor(this._node);
    } else if (engine?._axonaManagers instanceof Map) {
      am = engine._axonaManagers.get(this._node.id);
    }
    // Fallback 2: build one ourselves.  Standalone consumers (the
    // browser pub/sub demo, kernel smoke tests, anyone constructing
    // an AxonaPeer with just { domain, node, identity, transport })
    // shouldn't have to hand-wire a dht adapter — peer.pub / peer.sub
    // should just work after peer.start().  The adapter we build here
    // mirrors browser_engine.axonFor in axona-peer (the proven
    // production wiring): reachable-only findKClosest to dodge
    // ghost-peer drops, and sendDirect with a routed __tunneled_direct__
    // fallback for K-closest axons we don't have a direct channel to.
    if (!am) {
      am = this._buildDefaultAxonaManager();
    }
    if (!am) {
      throw new PublishError(ErrorCodes.PUBLISH_INVALID_TOPIC,
        `peer.${callerName}: no AxonaManager available; ` +
        'pass {axonaManager} to the AxonaPeer constructor or wire engine.axonaManagerFor()',
      );
    }
    this._axonaManager = am;
    return this._wireManagerLog(am);
  }

  /**
   * Construct an AxonaManager wired to a dht adapter that uses this
   * peer's reachable peer set (self + bound transport peers + learned
   * synaptome).  Used as the default when no explicit AxonaManager and
   * no engine.axonaManagerFor are available — typically browser apps
   * that talk to bridge.axona.net directly via webTransport.
   *
   * The two production hardenings this adapter ships with:
   *
   *   findKClosest — local-only, never probes the network.  Network
   *     probes return ghost IDs from prior tab sessions still cached
   *     in remote synaptomes; pub/sub messages routed at a ghost
   *     terminate at a live peer with no role for the topic, so
   *     deliveries silently drop.  Using only locally-known peers
   *     guarantees publisher + subscriber land on the same axon set.
   *
   *   sendDirect — directly-bound peers go through peer.sendDirect
   *     (one transport.notify hop).  Anyone else falls back to a
   *     routed `__tunneled_direct__` envelope that the receiver
   *     unwraps into its own direct-handler table.  Makes K-closest
   *     axons reachable even when the local transport only has a
   *     channel to the bridge.
   *
   * @returns {AxonaManager}
   */
  _buildDefaultAxonaManager() {
    const peer = this;
    const node = this._node;
    if (!node) return null;
    // Only auto-build when there's a transport to route over.  Smoke
    // tests that construct an AxonaPeer with a mock node (no transport,
    // no synaptome) keep getting the explicit "no AxonaManager" error
    // — they're exercising the validation surface, not the runtime.
    if (!node.transport) return null;
    const selfId = peer.getNodeId();

    const dht = {
      // CAPABILITY DECLARATION (v4.58.0). routeMessage below is async and reports
      // its outcome by RESOLVING {consumed:true|false,...} — it never throws to
      // signal a routing failure. Saying so explicitly is the contract: the
      // pub/sub planes credit a replica, and unpin a dead waypoint, only on a
      // verdict, and they will not INFER that this adapter reports one from the
      // fact that it happens to. Undeclared is a construction error, not a
      // degraded mode. See src/pubsub/dispatch.js.
      verdictsSupported: true,
      getSelfId:    () => peer.getNodeId(),
      // Locally-known mesh neighbors (authenticated bound peers; synaptome as
      // fallback for transports without a bound list). Used by the root-beacon
      // to reach the topic's neighborhood. Local-only — never probes the network.
      neighbors: () => {
        const out = new Set();
        try {
          if (node.transport && typeof node.transport.boundPeers === 'function') {
            for (const p of node.transport.boundPeers()) if (typeof p === 'bigint') out.add(p);
          }
        } catch { /* best-effort */ }
        if (out.size === 0) {
          for (const syn of node.synaptome?.values?.() ?? []) if (typeof syn.peerId === 'bigint') out.add(syn.peerId);
        }
        return [...out];
      },
      // 4.154.0: is there an open, healthy channel to this peer right now? The
      // transport's own evidence (not marked dead, channel open, not stale), the
      // same test BOUND_TARGET_DELIVER uses. Local, no message sent.
      isLive: (idBig) => { try { return peer._boundTargetOk(idBig) === true; } catch { return false; } },
      // The bridge node id (signaling infra, never a topic root). Lets AxonaManager
      // exclude it from the reachable-closest test in its root-claim fallback, the
      // same way findKClosest/routeMessage already skip it.
      bridgeId: () => null,   // EXPERIMENT 2026-09-19 (David): the bridge is an ordinary DHT node
      // VW-1 (Orion 7908492c): the transport's real bridge id, read only by the
      // closer-born paths (CB-1 under cutover, the 3d hint refresh), which never
      // nominate the bridge. bridgeId above stays null for every other path.
      bridgeNodeId: () => { try { const b = node.transport?.bridgeNodeIdBig; return (b != null) ? asId(b) : null; } catch { return null; } },
      // Per-channel write-flight-ack capability (4.62.2 R13/R15/R17), read by
      // pickCapableAdjacent for D0 delegation. The web transport sets this from a
      // verified CAP_ATTEST; transports without a mesh (sim/node-WS/bridge) expose
      // no isCapable, so this returns false and pickCapableAdjacent fails closed.
      isCapable: (hex) => node.transport?.isCapable?.(hex) ?? false,
      // R4 (Routed-Walk-Terminals v0.6): can THIS node serve — hold a root,
      // answer a lookup, deliver to subscribers? AxonaManager gates every root
      // birth and promote() on it; route_msg gates "terminal" on it.
      servingCapable: () => peer._servingCapable(),
      // Mesh re-warm hook (task #332 facet 2): refreshTick calls this when the
      // mesh stays starved. Two complementary paths: ask the bridge to resend
      // its peer-list (a dissolved mesh leaves an EMPTY routing table, so
      // self-lookup finds nobody — the resent list re-initiates WebRTC the
      // same way join did), then self-integrate (idempotent, never throws)
      // to adopt whatever the table now knows.
      reintegrate: () => {
        try { node.transport?.requestPeerIntroductions?.(); } catch { /* best-effort */ }
        return peer._selfIntegrate().catch(() => 0);
      },
      findKClosest: async (targetIdBig, K = 5) => {
        // AxonaManager now passes BigInt targetId; the adapter is
        // BigInt-throughout.  No hex conversion needed.
        if (typeof targetIdBig !== 'bigint') {
          throw new TypeError(
            `default-dht.findKClosest: targetId must be bigint, got ${typeof targetIdBig}`,
          );
        }
        const dist = new Map();
        // The bridge is signaling infra, NEVER a topic root. It must be excluded
        // here too — this local adapter is what AxonaManager's _rootHint_ prefers,
        // and the bridge is in every peer's synaptome (bootstrap link). Without
        // this skip, any topic XOR-closest to the bridge resolves its root hint TO
        // the bridge, the SUB/PUB re-homes toward it, the bridge can't serve as a
        // root → the tree never forms (the same strand the iterative findKClosest
        // [bridgeId skip] and the greedy route hop already guard against).
        if (typeof selfId === 'bigint') {
          dist.set(selfId, selfId ^ targetIdBig);
        }
        for (const syn of node.synaptome?.values?.() ?? []) {
          const pid = syn.peerId;
          if (typeof pid === 'bigint' && !dist.has(pid)) {
            dist.set(pid, pid ^ targetIdBig);
          }
        }
        for (const syn of node.incomingSynapses?.values?.() ?? []) {
          const pid = syn.peerId;
          if (typeof pid === 'bigint' && !dist.has(pid)) {
            dist.set(pid, pid ^ targetIdBig);
          }
        }
        return [...dist.entries()]
          .sort((a, b) => a[1] < b[1] ? -1 : 1)
          .slice(0, K)
          .map(([pid]) => pid);
      },
      routeMessage: (...args) => peer.routeMessage(...args),
      sendDirect: async (peerIdBig, type, payload) => {
        // AxonaManager calls with BigInt peerId.
        if (peerIdBig === selfId) {
          const h = peer._directHandlers?.get(type);
          if (!h) return false;
          try {
            await h(payload, {
              // Routed-handler meta carries hex fromId (display surface).
              fromId: toHex(selfId),
              type,
            });
            return true;
          } catch (err) {
            if (typeof console !== 'undefined') {
              console.error('AxonaPeer default-dht self-sendDirect threw:', err);
            }
            return false;
          }
        }
        if (node.transport?.isConnected?.(peerIdBig)) {
          return peer.sendDirect(peerIdBig, type, payload);
        }
        // Tunnel via routed delivery — fire-and-forget; report
        // success so AxonaManager's child-dead detection doesn't
        // false-positive while the walk is in flight.  The
        // `targetId` wire field is hex (wire form).
        peer.routeMessage(peerIdBig, '__tunneled_direct__', {
          targetId:     toHex(peerIdBig),
          innerType:    type,
          innerPayload: payload,
        }).catch(err => {
          if (typeof console !== 'undefined') {
            console.error('AxonaPeer default-dht routed sendDirect failed:', err);
          }
        });
        return true;
      },
      // REF-1.1 E3b.2c: the peer's onRoutedMessage is sealed — this default-DHT
      // adapter (one of the three module-identity-frozen mechanism shims) reaches
      // the routed primitive through the allowlisted capability reader, not a raw
      // public method. AxonaManager installs its pub/sub routed handlers via this.
      onRoutedMessage: (type, h) => readDispatchCapability(peer).routed(type, h),
      onDirectMessage: (type, h) => peer.onDirectMessage(type, h),
      // Robust ITERATIVE lookup (α-parallel, escapes the greedy local minima that
      // strand subscribers on a sparse mesh). Every consumer — rootElection's
      // _rootHint_ self-closest escape and _verifyRoots, repairPlane's
      // _emptyRootProbe and pubsubLeaveHandoff heir fallback — reads the
      // LookupResult shape `{ found, path, hops }` with the terminus at
      // path[path.length-1]. Task #354: this adapter used to return the bare
      // closest id, so `r.path` was never an array and ALL of those healing
      // mechanisms silently no-opped on standalone peers (a spurious/interloper
      // root claim was never self-verified away; the iterative strand-escape
      // never fired) — the warm-topic live-delivery gap's enabling bug.
      // Contract note: path[] here is the K closest nodes found
      // (farthest→closest), not the traversal hops. Consumers use it as
      // "terminus + nearby candidates"; EMPTY_ROOT_PROBE_FANOUT-aligned K so
      // the empty-root probe sees real holder candidates.
      lookup: async (targetIdBig) => {
        if (typeof targetIdBig !== 'bigint') return null;
        try {
          const arr = await peer.findKClosest(targetIdBig, 4);
          if (!Array.isArray(arr) || arr.length === 0) return { found: false, path: [], hops: 0, time: 0 };
          const path = arr.slice().reverse();            // ascending distance → terminus last
          return { found: true, path, hops: path.length - 1, time: 0 };
        } catch { return { found: false, path: [], hops: 0, time: 0 }; }
      },
      // The DHT WALK (peer.lookup, lookup_walk): each hop forwards over ITS OWN
      // channels, so it reaches past the asker's neighbours' neighbours, which
      // findKClosest above cannot (it asks only peers this node holds a channel
      // to). Used by the root self-verify under the manager option verifyWalk
      // (Closer-Born v0.6, David 2026-11-03 "go ahead with the farther-reaching
      // verify"); `path` lists the visited nodes.
      walk: async (targetIdBig) => {
        if (typeof targetIdBig !== 'bigint') return null;
        try { return await peer.lookup(targetIdBig, { noCache: true }); } catch { return null; }
      },
    };

    // REF-1.1 E3b.4 (SEAL — Aster boundary ruling 39012d73 / option 1): the
    // default-DHT adapter is the receiver AxonaManager registers its 19 B1 pub/sub
    // frames on. registerFrame now MANDATES a deposited capability — no literal-name
    // fallback — so this adapter DEPOSITS its routed capability at construction, here,
    // as a named registrar (one of the module-identity-frozen mechanism shims). The
    // deposited closure delegates to the sealed peer's routed primitive through the
    // allowlisted reader, exactly as the public onRoutedMessage above does; the public
    // method is retained only for AxonaManager's readiness guard (AxonaManager.js:116).
    // B1 binding stays on the adapter — it is NOT moved to the peer (option 1, not 2).
    depositDispatchCapability(dht, {
      routed: (type, h) => readDispatchCapability(peer).routed(type, h),
    });

    // Receiver end of the routed fallback.  Mirrors browser_engine.
    // meta.targetId arrives over the wire as hex; convert to BigInt
    // before comparing to selfId.
    registerFrame(peer, '__tunneled_direct__', async (payload, meta) => {
      const targetBig =
        (typeof meta?.targetId === 'bigint')   ? meta.targetId :
        (typeof meta?.targetId === 'string' && isHexId(meta.targetId))
                                               ? fromHex(meta.targetId) :
        null;
      if (targetBig == null) return 'forward';
      if (targetBig !== selfId) return 'forward';
      const handler = peer._directHandlers?.get(payload.innerType);
      if (!handler) return 'consumed';
      try {
        await handler(payload.innerPayload, {
          fromId: meta?.fromId,
          type:   payload.innerType,
        });
      } catch (err) {
        if (typeof console !== 'undefined') {
          console.error('AxonaPeer default-dht tunneled-direct dispatch threw:', err);
        }
      }
      return 'consumed';
    }, { registry: peer._b6door, transportKind: 'routed' });

    const am = new AxonaManager({
      dht,
      identity: this._identity || null,   // transport keypair — signs D1 INGEST-ACK proofs
      ...(this._rootReplicas != null ? { rootReplicas: this._rootReplicas } : {}),
      ...(this._armFrameRegistry ? { frameRegistry: true } : {}),  // REF-1.1 M1 shadow (default-off)
      ...(this._mergeCapable != null ? { mergeCapable: !!this._mergeCapable } : {}),   // dual-root 4(d), default-off
    });
    // ARM the periodic refreshTick (kernel v4.9.1). Earlier this was deliberately
    // left un-armed ("apps subscribe after the mesh stabilises"), but that left the
    // whole periodic healing layer — adaptive renewal/re-home, persistent pub/kill
    // retry, and the reachable-root fallback — running ONLY on subscribe/publish
    // events, never on cadence. On a real WebRTC mesh that under-heals: a subscriber
    // stranded at a transient local-minimum (or whose root churns between its sparse
    // sub/pub events) never re-resolves until the app happens to act again. Arming the
    // tick is what those mechanisms were designed around. Idempotent + unref()'d, so
    // it never holds the process open. The bridge already arms its own (bridge_axona_node).
    // The sim/engine path (axonaManagerFor) does NOT reach here, so it keeps its
    // injected clock and manual tick — only the standalone (browser/relay) peers arm.
    am.start();
    return am;
  }

  _installDeliveryHook(am) {
    if (this._deliveryHookInstalled) return;
    if (typeof am.onPubsubDelivery !== 'function') return;
    am.onPubsubDelivery((topicId, json, publishId, publishTs, seq) => {
      this._dispatchDelivery(topicId, json, publishId, publishTs, seq);
    });
    this._deliveryHookInstalled = true;
  }

  _dispatchDelivery(topicId, json, publishId, publishTs, seq) {
    const set = this._subscriptions.get(topicId);
    if (!set || set.size === 0) return;
    let envelope;
    try {
      envelope = JSON.parse(json);
      // TOPIC TERMINATED (Topic Lifetime 4.5, axona-docs 11288d7): the root ended
      // the generation and the kernel has already ended its own subscription.
      // Each app handler receives ONE `{ terminated: true, generation }` row and
      // its Subscription is stopped here; an app that still wants the topic
      // subscribes again and forms the next generation. Ended, not paused.
      if (envelope && typeof envelope === 'object' && envelope.terminated === true) {
        for (const sub of set) {
          sub._deliver({ topic: sub.topicName ?? null, terminated: true, generation: envelope.generation ?? null, ts: publishTs, seq });
          sub._stopped = true;
        }
        this._subscriptions.delete(topicId);
        return;
      }
      // Kill / retraction (Phase A #2): a delete marker is delivered on the
      // same handler so apps can drop their local copy.  It carries no
      // message/ts — deliver it as-is, { msgId, topic, deleted: true }, and
      // skip the normal envelope shape check.
      if (envelope && typeof envelope === 'object' && envelope.deleted === true &&
          typeof envelope.msgId === 'string') {
        // A kill is a publish with a delete side-effect: it carries the SAME
        // root-assigned `ts` (the kill's killTs stamp) so apps order it on the one
        // topic timeline exactly like a message.
        for (const sub of set) sub._deliver({ msgId: envelope.msgId, topic: envelope.topic ?? null, deleted: true, ts: publishTs, seq });
        return;
      }
      // Defence: enforce envelope shape so apps always see consistent
      // fields even if a malformed peer sends garbage.
      // v0.3: the envelope's topic is the signed descriptor object
      // { region, owner, name, write } — not a bare string. Require the
      // descriptor's name to be a string so apps see a consistent shape.
      if (!envelope || typeof envelope !== 'object' ||
          typeof envelope.msgId !== 'string' ||
          typeof envelope.ts !== 'number' ||
          typeof envelope.topic !== 'object' || envelope.topic === null ||
          typeof envelope.topic.name !== 'string' ||
          !('message' in envelope)) {
        throw new Error('malformed envelope');
      }
    } catch {
      // Fall back to a synthetic envelope carrying the raw json as
      // message and the AxonaManager's publishId as msgId — at least
      // the handler still fires with something it can inspect.
      envelope = {
        msgId:    publishId,
        ts:       publishTs,
        seq,
        topic:    null,
        message:  json,
      };
    }
    // ROOT TIME IS THE SINGLE ORDERING AUTHORITY. Overwrite the envelope's `ts`
    // (the publisher's signed, clock-skew-prone claim) with the root-assigned
    // monotonic stamp, so every subscriber ranks messages identically regardless
    // of publisher clocks. The publisher's ts still gates envelope FRESHNESS at the
    // root ingress (C-2 anti-replay); by the time a message is delivered the root
    // has serialized it onto the topic timeline, and THAT stamp is what apps must
    // order + replay (`since`) by. (Kills carry the same stamp — see the delete
    // branch above.) Guarded so a missing stamp never clobbers ts with undefined.
    if (envelope.topic !== null) { envelope.publisherTs = envelope.ts; envelope.publisherSeq = envelope.seq; } if (Number.isFinite(publishTs)) envelope.ts = publishTs;   // 4.177: BOTH publisher values kept together, before either restamp, so verifyDelivered(row) needs no pull (the synthetic fallback has none to keep)
    // The dense per-topic root counter (gap detection): env.seq jumps ⇒ a message
    // was missed. Guarded so a missing counter never clobbers with undefined.
    if (Number.isFinite(seq)) envelope.seq = seq;
    // Kernel keeps loopback semantics — a publisher's own publishes
    // do bounce back through the K-closest tree and deliver to its
    // own subscriptions.  Tests rely on this for single-peer e2e
    // verification, and applications that want to hide self-
    // publishes in the UI can filter on envelope.signerPubkey ===
    // identity.pubkeyHex in their own handler.
    for (const sub of set) sub._deliver(envelope);
  }

  _applySince(am, topicId, since) {
    // The AxonaManager tracks lastSeenTs per topic in _lastSeenTsByTopic.
    // The subscribe call reads this and includes it in the outbound
    // subscribe envelope; the axon's replay filter applies it strictly.
    // We seed it here based on the `since` mode.
    if (!am._lastSeenTsByTopic) return;     // unknown AxonaManager build
    if (since === undefined) {
      // Live tail: only future messages.  Seed with a sentinel just
      // below the current time so cached messages are filtered out.
      am._lastSeenTsByTopic.set(topicId, Date.now());
      return;
    }
    if (since === 'all') {
      // Full replay: forget ALL retained per-topic consumption state, not just
      // the ts floor. Zeroing lastSeenTs alone is silently overridden by a
      // retained `have` digest (roots then replay nothing) and by the
      // _appDelivered dedup (replayed messages dropped before the handler) —
      // the "re-subscribed topic never re-delivers" / "missed alert until
      // reload" bug. pubsubResetTopicConsumption clears have + ts + this
      // topic's app-dedup together.
      if (typeof am.pubsubResetTopicConsumption === 'function') {
        am.pubsubResetTopicConsumption(topicId);
      } else {
        am._lastSeenTsByTopic.set(topicId, 0);     // older kernel: best-effort
      }
      return;
    }
    if (since === 'latest') {
      // The newest retained message regardless of age + live tail. The floor is
      // "future only" (now); the root replays the single newest cache entry via
      // the replayLatest flag (set in sub()). The pre-v4.3.0 `now - 1000` was a
      // 1-second cache window that MISSED any message last published more than
      // ~1s before subscribe — the "subscribe latest, no callback" bug.
      am._lastSeenTsByTopic.set(topicId, Date.now());
      return;
    }
    if (typeof since === 'number') {
      am._lastSeenTsByTopic.set(topicId, since);
      return;
    }
    throw new SubscribeError(ErrorCodes.SUBSCRIBE_INVALID_TOPIC,
      `peer.sub: invalid since value: ${String(since)}`,
      { context: { since } });
  }

  /**
   * This node's id, 66-char hex. PUBLIC (4.176.0). It names this peer for as
   * long as this peer lives and no longer: a new peer has a new id. Never
   * persist it, and never chain one to the next. null if the node has no id.
   */
  get nodeId() { try { return this._nodeIdHex(); } catch { return null; } }

  /**
   * Is this peer SERVED on `topic`, now? PUBLIC (4.176.0); the managed session
   * in std asks it before an application flushes an outbox. True when:
   *   - this node is the topic's ROOT, and not a role staged for a merge; or
   *   - Topic Lifetime armed: the attachment names a parent and a generation
   *     and a reply to this node's own request COMMITTED it. sub() writes the
   *     attachment record before it sends the SUB, so the record alone proves
   *     nothing (Orion eb617ade); or
   *   - Topic Lifetime off: an upstream is pinned.
   * A backup, read-holder or staging role with no attachment is not evidence.
   * It proves a subscription seat. It does NOT prove the application has
   * processed replay through its checkpoint.
   */
  async isSeated(topic) {
    let am;
    try { am = this._requireAxonaManager('isSeated'); } catch { am = this._axonaManager; }
    if (!am) return false;
    let tb;
    try { tb = (await this._resolveReadTopic(topic, 'isSeated')).topicIdBig; } catch { return false; }
    if (!am.mySubscriptions?.has(tb)) return false;
    const role = am.axonRoles?.get(tb);
    if (role?.isRoot && !role.staging) return true;
    if (am._topicLifetime) { const at = am._attach?.get(tb); return !!(at && at.from && at.gen && at.committed > 0); }
    return !!(am._upstream?.get(tb)?.length);
  }

  _nodeIdHex() {
    const id = this._node.id;
    if (typeof id === 'string' && isHexId(id)) return id;
    if (typeof id === 'bigint') return toHex(id);
    throw new PublishError(ErrorCodes.PUBLISH_INVALID_TOPIC,
      `peer.pub: node.id must be 66-char hex or bigint, got ${typeof id}`,
      { context: { id } });
  }

  // ─── Identity & observability ──────────────────────────────────────

  getNodeId() {
    return this._node.id;
  }

  /**
   * Phase 2: own the synaptome-snapshot construction directly off the
   * local NeuronNode.  No engine round-trip.  Returns the per-node
   * snapshot — peer ids, weights, latencies, stratum indices.  The
   * application gets a frozen view; the protocol mutates the
   * underlying state independently.
   */
  getSynaptome() {
    if (!this._node) return [];
    return this._node.getSynaptomeSnapshot();
  }

  /**
   * Phase 5b: bump this peer's lookup-stat accumulators.  Called at the
   * end of lookup() with the outcome.  Replaces the engine-side
   * `_bumpLookupStats(node, ...)` Map write — same shape, but data
   * lives on the peer where the read site (getMetrics) consumes it.
   */
  _bumpLookupStats(found, hops, latency) {
    const s = this._stats;
    s.attempted++;
    if (found) {
      s.succeeded++;
      s.sumHops    += hops;
      s.sumLatency += latency;
    }
  }

  /**
   * Phase 5b: reset stat accumulators.  Called by the engine's cycle
   * snapshot (snapshotMetrics with reset=true) on each tick.
   */
  _resetStats() {
    const s = this._stats;
    s.attempted = 0; s.succeeded = 0; s.sumHops = 0; s.sumLatency = 0;
  }

  /**
   * Phase 5b — lookup stats are now peer-owned in `this._stats`.  The
   * engine's `_nodeStats` Map is vestigial (no kernel reader).
   * `snapshotMetrics` on the engine resets via the peer's own
   * `_resetStats()` instead of writing to the map.
   */
  getMetrics() {
    const node = this._node;
    if (!node) return null;
    const stats = this._stats;
    const cycleStats = {
      lookupsAttempted: stats.attempted,
      lookupsSucceeded: stats.succeeded,
      avgHops:    stats.succeeded > 0 ? stats.sumHops    / stats.succeeded : 0,
      avgLatency: stats.succeeded > 0 ? stats.sumLatency / stats.succeeded : 0,
    };
    const traffic = {
      msgsSent:     node.msgsSent     | 0,
      msgsReceived: node.msgsReceived | 0,
      byType:       node.msgsByType ? { ...node.msgsByType } : {},
    };
    return {
      simEpoch:             this._domain.simEpoch,
      synaptomeSize:        node.synaptome.size,
      incomingSynapsesSize: node.incomingSynapses.size,
      temperature:          node.temperature ?? this._domain.T_INIT,
      cycleStats,
      traffic,
    };
  }

  // ─── Read-only candidate scoring (Phase 2) ─────────────────────────
  //
  // These methods are pure functions of this peer's local state
  // (synaptome, incomingSynapses) plus the routing target.  They take
  // no `node` parameter — `this._node` is the receiver.  The engine's
  // versions of the same names delegate here via `_peerFor(node)`.

  /**
   * Vitality score for a synapse.  weight × recency, where recency
   * decays exponentially from the synapse's last reinforcement epoch.
   * LTP-locked synapses (inertia > current epoch) get recency = 1.0.
   */
  _vitality(syn) {
    let recency;
    if (syn.inertia > this._domain.simEpoch) {
      recency = 1.0;
    } else {
      const elapsed = this._domain.simEpoch - syn.inertia;
      recency = Math.max(0.1, Math.exp(-elapsed / this._domain.RECENCY_HALF_LIFE));
    }
    return syn.weight * recency;
  }

  /**
   * Two-hop AP scoring with parallel `lookahead_probe` RPCs.  Body
   * matches AxonaEngine._bestByTwoHopAP byte-for-byte; only
   * the receiver changes (was `current` parameter, now `this._node`).
   * The engine method now delegates here.
   */
  async _bestByTwoHopAP(candidates, targetKey, currentDist) {
    const ranked = candidates.map(s => {
      const ap = Number(currentDist - (s.peerId ^ targetKey)) / s.latency;
      return { s, ap };
    }).sort((a, b) => b.ap - a.ap);

    const probeSet = ranked.slice(0, this._domain.LOOKAHEAD_ALPHA).map(x => x.s);

    // Short-circuit: any probe whose first-hop sits exactly on the
    // target wins outright (zero remaining XOR distance).
    for (const first of probeSet) {
      if ((first.peerId ^ targetKey) === 0n) return first;
    }

    // Parallel lookahead probes.  Each rejected probe is treated like
    // an empty-forward response — the source projects the second-hop
    // latency as 0 and distance as the first-hop's own distance to
    // target, the same fallback as `if (!fwd.length)` in the legacy
    // code path.
    const settled = await Promise.allSettled(
      probeSet.map(first =>
        this._node.transport.send(first.peerId, 'lookahead_probe', {
          target:   targetKey,
          fromDist: first.peerId ^ targetKey,
        })
      )
    );

    let bestSyn = null, bestAP2 = -Infinity;
    for (let i = 0; i < probeSet.length; i++) {
      const first = probeSet[i];
      const firstDist = first.peerId ^ targetKey;
      const r = settled[i];

      let twoHopDist, secondLat;
      if (r.status !== 'fulfilled' || !r.value || r.value.terminal) {
        twoHopDist = firstDist;
        secondLat  = 0;
      } else {
        twoHopDist = r.value.peerId ^ targetKey;
        this._nominateCandidate(r.value.peerId, 'lookahead');   // row 12: NEIGHBOURS source (inert unless the fill is armed)
        secondLat  = r.value.latency;
      }

      const ap2 = Number(currentDist - twoHopDist) / (first.latency + secondLat);
      if (ap2 > bestAP2) { bestAP2 = ap2; bestSyn = first; }
    }
    return bestSyn ?? this._node.bestByAP(candidates, targetKey, 0);
  }

  /**
   * Pure synchronous greedy 1-hop nextHop selector.  Used by
   * `routeMessage` to find a first-hop closer to target than self.
   * Returns peerId or null if no synapse makes XOR progress.
   */
  /**
   * R4 (Routed-Walk-Terminals v0.6): can this node SERVE a message that ends
   * here — hold a root, answer a lookup, deliver to subscribers? The transport
   * answers: the web composite (browsers AND relays) says meshBoundCount() is at
   * least its serve floor; the bridge's node says seated and not neverRoot.
   *
   * THE EXCEPTION BRANCH, named as one in the design: a transport with no
   * servingCapable() is treated as capable, because refusing every terminal on
   * a transport nobody can assess would strand every walk through it. It is
   * logged ONCE and counted, so if such a transport ever appears in production
   * the log line and the counter say what was admitted and why. None exists
   * today (the sim transport in tests is one).
   */
  _servingCapable() {
    const st = (this._servingCapableStats ??= { calls: 0, capable: 0, incapable: 0, exception: 0 });
    st.calls++;
    const t = this._node?.transport;
    if (typeof t?.servingCapable !== 'function') {
      st.exception++;
      if (!this._servingCapableUnknownLogged) {
        this._servingCapableUnknownLogged = true;
        this._emitLog?.('warn', 'serving-capable-unknown', { transport: t?.constructor?.name ?? typeof t, treatedAs: 'capable' });
      }
      return true;
    }
    let ok = false;
    try { ok = !!t.servingCapable(); } catch { ok = false; }
    if (ok) st.capable++; else st.incapable++;
    return ok;
  }

  /**
   * R4: where a node that cannot serve sends a walk that would otherwise end
   * here. The bridge's own node first, when the transport names it and holds
   * it (a door-only node's one capable neighbour); else the XOR-closest
   * connected, non-dead peer off the walk's path, whatever its distance — the
   * path memory (R3) keeps that from becoming a loop; else null, and the
   * caller stops the walk with `no-capable-terminal`.
   */
  _capableFallbackHop(targetId, exclude) {
    const node = this._node; const t = node?.transport;
    if (!node) return null;
    const connOk = (typeof t?.isConnected === 'function') ? t.isConnected.bind(t) : null;
    const dead = node._deadPeers;
    const eligible = (id) => id !== node.id && !(exclude && exclude.has(id)) && !(dead && dead.has(id)) && !(connOk && !connOk(id));
    let b = null;
    try { b = (t && t.bridgeNodeIdBig != null) ? asId(t.bridgeNodeIdBig) : null; } catch { b = null; }
    if (b !== null && eligible(b)) return b;
    const target = asId(targetId);
    let best = null, bestDist = null;
    for (const { id } of this._usablePeers({ exclude })) {   // G3: M ∪ I
      const d = id ^ target;
      if (bestDist === null || d < bestDist) { bestDist = d; best = id; }
    }
    return best;
  }

  _greedyNextHopToward(targetId) {
    if (!this._node?.alive) return null;
    const target = asId(targetId);   // wire→internal id gate
    // Only forward to a synapse we are ACTUALLY connected to.  A dead synapse
    // (e.g. the bridge after it dies — peers keep the synapse until anneal
    // cleans it) is XOR-near many targets and would be picked as the greedy
    // best, then transport.send() throws and the single-path forward gives up
    // one hop short.  Skipping unconnected synapses lets routing pick the
    // next-best LIVE hop and route around the dead node — essential for
    // bridgeless peer-relay right after the central bridge drops.
    // G3: the usable set — M ∪ I, deduplicated, one filter (dead, connected,
    // and SUSPECT for I; for M too when the pools are armed).
    let bestPeerId = null;
    let bestDist   = this._node.id ^ target;
    for (const { id } of this._usablePeers()) {
      const d = id ^ target;
      if (d < bestDist) { bestDist = d; bestPeerId = id; }
    }
    return bestPeerId;
  }

  /**
   * Bounded 2-hop "anyone closer than me?" check.  Parallel
   * `lookahead_probe` RPCs to each first-hop synapse; aggregates the
   * 2-hop responses + incomingSynapses-as-reverse-routing.
   *
   * Returns the **first-hop synapse** (a peer we are DIRECTLY connected to)
   * that leads to the closest 2-hop node strictly closer than self — i.e. the
   * NEXT HOP to forward to, NOT the 2-hop destination.  This is the routed-
   * message forwarder's fallback when greedy finds no 1-hop progress; the
   * caller does `transport.send(<return>, 'route_msg', …)`, so it MUST be an
   * adjacent peer.  Returning the 2-hop node here (the old behaviour) made the
   * forwarder send route_msg to a peer it has no channel to → the send threw
   * and routing died one hop short — breaking peer-relayed signaling whenever
   * greedy fell through to the 2-hop path.  Each candidate first hop is one
   * that just ANSWERED a probe, so the channel to it is proven live.
   * Returns null if this peer is a true 2-hop terminal.
   */
  /**
   * Two-hop lookahead — R2 of Routed-Walk-Terminals v0.5 (axona-docs 10f43fc).
   *
   * Called when greedy found nobody closer. Returns `{ first, via }` — the
   * ADJACENT peer to forward to and the two-hop node that peer named — or
   * null when the round produced no node closer than self.
   *
   * What changed and why (2026-10-11, measured on two probe runs of 1000
   * routed walks from 50 relays):
   *   - The probe set passes the SAME filter greedy applies: connected, not
   *     dead, not on the walk's path. The old fan-out mapped the whole
   *     synaptome unfiltered, so a silent synapse was probed every time.
   *   - The round LOCKS on the first reply whose two-hop node is closer than
   *     self and stops; it never waits for the slowest probe. The old
   *     Promise.allSettled waited DEFAULT_REQUEST_TIMEOUT_MS on one silent
   *     peer, which equals the upstream request timeout, so the origin
   *     reported `exhausted` at hop 0 after 4999–6126 ms in 650 of 800 walks.
   *   - A round that has no closer reply ends at LOOKAHEAD_MS with null.
   *   - The free pass over incomingSynapses runs FIRST, since it costs no
   *     network: a reverse channel closer than self is the answer.
   * This is a semantics change, stated in the design: best-among-all-settled
   * bought XOR progress with wall-clock; first-closer-wins buys the fastest
   * closer hop. Progress over the PAIR (first, via) is strict; the first hop
   * alone need not be closer, and R3's path memory is what stops a pair from
   * trading the frame when `via` is gone.
   *
   * WE ARE THE DESTINATION: return null without probing (council 2026-09-08).
   * Both scoring tests are `d < myDist` and myDist is 0 here, so nothing can
   * win; the result is fixed before the first packet leaves.
   *
   * EMIT-SIDE CENSUS — see lookaheadStats(). This is the only emitter.
   */
  async _findCloserInTwoHops(targetId, { exclude = null } = {}) {
    const node = this._node;
    const target = asId(targetId);   // wire→internal id gate
    const myDist = node.id ^ target;
    const LS = (this._lookaheadStats ??= newLookaheadStats());
    LS.calls++;
    if (myDist === 0n) { LS.bypassedAtDestination++; return null; }

    const t = node.transport;
    const connOk = (typeof t?.isConnected === 'function') ? t.isConnected.bind(t) : null;
    const dead   = node._deadPeers;
    const onPath = (id) => !!(exclude && exclude.has(id));
    const eligible = (id) => id !== node.id && !onPath(id) && !(dead && dead.has(id)) && !(connOk && !connOk(id));

    // 1. The free pass. Adjacent reverse channels cost no network: G3 reads
    //    the INCOMING pool (class-I bound peers, the usable filter applied)
    //    first — in production that is the only reverse set that exists —
    //    and then incomingSynapses, the simulator engines' reverse index,
    //    which no kernel path populates. The nearest eligible one closer
    //    than self is the answer.
    let incomingBest = null, incomingDist = myDist;
    // (A bare stub `this` without the iterator — the lookahead fences drive
    // this method with one — reads as an unarmed node: no I set.)
    const usable = (typeof this._usablePeers === 'function') ? this._usablePeers({ exclude }) : null;
    for (const { id, cls } of usable ?? []) {
      if (cls !== 'I') continue;
      const d = id ^ target;
      if (d < myDist) LS.incomingCandidateLinks++;
      if (d < incomingDist) { incomingDist = d; incomingBest = id; }
    }
    for (const syn of node.incomingSynapses.values()) {
      const d = syn.peerId ^ target;
      if (d < myDist) LS.incomingCandidateLinks++;
      if (d < incomingDist && eligible(syn.peerId)) { incomingDist = d; incomingBest = syn.peerId; }
    }
    if (incomingBest !== null) {
      LS.incomingCouldAnswerCalls++; LS.incomingWonFinalCalls++; LS.answeredByIncoming++;
      return { first: incomingBest, via: null };
    }

    // 2. Filter parity with greedy (route_msg handler and _greedyNextHopToward):
    //    the probe set is the FULL usable union — the usable M set (the same
    //    iterator; skip counters kept for the census) plus every usable I
    //    peer (Aster b583c31c P1: an incoming peer that is not itself closer
    //    can still name a closer second hop, so it is probed like any other
    //    adjacent peer).
    const usableM = usable ? new Set(usable.filter((u) => u.cls === 'M').map((u) => u.id)) : null;
    const probeTargets = [];
    for (const syn of node.synaptome.values()) {
      const id = syn.peerId;
      if (dead && dead.has(id))        { LS.probesSkippedDead++;        continue; }
      if (connOk && !connOk(id))       { LS.probesSkippedUnconnected++; continue; }
      if (onPath(id))                  { LS.probesSkippedOnPath++;      continue; }
      if (usableM && !usableM.has(id)) { LS.probesSkippedUnconnected++; continue; }   // SUSPECT under armed pools
      probeTargets.push(id);
    }
    if (usable) for (const u of usable) if (u.cls === 'I') probeTargets.push(u.id);
    if (probeTargets.length === 0) { LS.answeredNull++; return null; }
    LS.probingCalls++;
    LS.probesEmitted += probeTargets.length;

    // XOR RANK, FOR ACCOUNTING ONLY — the order probes are sent is unchanged.
    const rawRank = new Array(probeTargets.length);
    const ranks   = new Array(probeTargets.length);
    {
      const byDist = probeTargets.map((p, i) => [i, p ^ target]);
      byDist.sort((a, b) => (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0));
      for (let r = 0; r < byDist.length; r++) {
        const idx = byDist[r][0];
        rawRank[idx] = r;
        ranks[idx]   = rankBin(r);
        LS.rankSent[ranks[idx]]++;
        // With filter parity this cannot happen: a target nearer than self is
        // one greedy would have taken. If it counts, the filter is wrong.
        if (byDist[r][1] < myDist) LS.targetsNearerThanSelf++;
      }
    }

    // 3. The round: lock on the first closer reply, bounded by LOOKAHEAD_MS.
    const roundMs = Number(this._domain?.LOOKAHEAD_MS) > 0 ? Number(this._domain.LOOKAHEAD_MS) : 1500;
    const t0 = Date.now();
    const result = await new Promise((resolve) => {
      let done = false, pending = probeTargets.length;
      const finish = (v) => { if (done) return; done = true; clearTimeout(timer); resolve(v); };
      // The round timer is NOT unref'd: a walk in progress is work, and a
      // process whose only pending handle is this round must not exit under
      // it (fence_lookahead_round check 6 found exactly that on 2026-10-11).
      const timer = setTimeout(() => { LS.roundsTimedOut++; finish(null); }, roundMs);
      probeTargets.forEach((peerId, i) => {
        let p;
        try { p = Promise.resolve(t.send(peerId, 'lookahead_probe', { target, fromDist: myDist })); }
        catch (e) { p = Promise.reject(e); }
        p.then((v) => {
          if (done) return;                       // late reply: the round is over
          LS.probesFulfilled++;
          if (!v || v.terminal) { LS.probesTerminal++; LS.rankTerminal[ranks[i]]++; return; }
          let viaBig = null;
          try { viaBig = asId(v.peerId); } catch { viaBig = null; }
          const d = (viaBig === null) ? myDist : (viaBig ^ target);
          if (d < myDist) {
            LS.probesCloserThanMe++; LS.rankCloser[ranks[i]]++;
            // answeredWithinK now means: the rank of the CHOSEN first hop.
            LS.callsWithAnyCloser++;
            for (const k of K_PROBES) if (rawRank[i] < k) LS.answeredWithinK[k]++;
            finish({ first: peerId, via: viaBig });
          } else {
            LS.rankNonCloser[ranks[i]]++;
          }
        }, () => {
          if (done) return;
          LS.probesRejected++; LS.rankRejected[ranks[i]]++;
        }).finally(() => { pending--; if (!done && pending === 0) finish(null); });
      });
    });
    LS.lookaheadRoundMs[roundBin(Date.now() - t0)]++;
    if (result === null) LS.answeredNull++; else LS.answeredByProbe++;
    return result;
  }

  /**
   * Did the lookahead fan-out earn its traffic?
   *
   * Kernel 4.80.0 measured the RECEIVE side: `lookahead_probe` is 83% of all
   * inbound mesh frames (three windows: 80.4%, 83.1%, 83.5%), a steady ~9.9
   * probes/sec from every peer, against 0.4 routed messages/sec. Per-peer rate
   * is constant as the mesh grows, so a node's probe load is O(N) and the
   * network's is O(N-squared) — roughly 54,000 probe messages/sec across a
   * 75-node mesh.
   *
   * That says what the traffic COSTS. It cannot say what it BUYS, because a
   * receiver cannot see whether the sender's fan-out changed the sender's
   * routing decision. This counts that, at the only site that emits probes:
   *
   *   probesEmitted / probingCalls   how wide each fan-out actually is
   *   probesCloserThanMe             replies naming a node closer than me —
   *                                  the only replies that can change anything
   *   answeredByProbe                calls where the fan-out supplied the answer
   *   answeredByIncoming             calls answered by incomingSynapses, which
   *                                  costs NO network — the probes bought nothing
   *   answeredNull                   calls that found nobody closer at all
   *
   * `usefulProbeRate` is answeredByProbe / probingCalls. If it is near zero at
   * steady state on a warm mesh, the fan-out is paying O(N-squared) for an
   * answer it rarely provides — and the design question becomes how to keep the
   * sparse-mesh escape without paying for it continuously. If it is high, the
   * traffic is load-bearing and the fix has to be cheaper probing, not less.
   *
   * Counts only: no ids, no targets, no payloads.
   *
   * @param {{reset?: boolean}} [opts]
   */
  lookaheadStats(opts = {}) {
    const s = this._lookaheadStats;
    const sinceMs = Math.max(1, Date.now() - s.since);
    const probing = s.probingCalls || 0;
    const out = {
      sinceMs,
      calls: s.calls,
      bypassedAtDestination: s.bypassedAtDestination,   // the 4.78.0 fence, counted
      probingCalls: probing,
      probesEmitted: s.probesEmitted,
      probesPerCall: probing ? +(s.probesEmitted / probing).toFixed(1) : 0,
      probesEmittedPerSec: +(s.probesEmitted / (sinceMs / 1000)).toFixed(1),
      probesFulfilled: s.probesFulfilled,
      probesRejected: s.probesRejected,
      probesTerminal: s.probesTerminal,
      probesCloserThanMe: s.probesCloserThanMe,
      answeredByProbe: s.answeredByProbe,
      answeredByIncoming: s.answeredByIncoming,
      answeredNull: s.answeredNull,
      // R2/R3 (v0.5): the filter's skips, the round clock, the via commitment.
      probesSkippedUnconnected: s.probesSkippedUnconnected,
      probesSkippedDead: s.probesSkippedDead,
      probesSkippedOnPath: s.probesSkippedOnPath,
      roundsTimedOut: s.roundsTimedOut,
      lookaheadRoundMs: ROUND_LABELS.map((label, i) => ({ bucket: label, rounds: s.lookaheadRoundMs[i] })),
      viaHonoured: s.viaHonoured,
      viaUnavailable: s.viaUnavailable,
      usefulProbeRate: probing ? +(s.answeredByProbe / probing).toFixed(4) : 0,
      closerReplyRate: s.probesFulfilled ? +(s.probesCloserThanMe / s.probesFulfilled).toFixed(4) : 0,
      // THE TOP-K QUESTION. rate = closer replies / probes sent, per XOR-rank
      // bucket. Concentrated in the low ranks => a narrow K keeps the answers.
      // Flat => top-K cannot work, whatever K is chosen.
      byRank: RANK_LABELS.map((label, i) => ({
        rank: label,
        sent: s.rankSent[i],
        closer: s.rankCloser[i],
        // Partitioned, because closer/sent alone cannot separate "the target was
        // dead" from "the target was alive and had nothing".
        rejected: s.rankRejected[i],
        terminal: s.rankTerminal[i],
        nonCloser: s.rankNonCloser[i],
        // PRIMARY. closer / sent — the rate a selection decision actually faces.
        rate: s.rankSent[i] ? +(s.rankCloser[i] / s.rankSent[i]).toFixed(4) : 0,
        // PRIMARY. closer / replies that came back at all. Excludes only the
        // UNREACHABLE.
        //
        // A TERMINAL REPLY IS EVIDENCE, NOT ABSENCE (Aster fc8146ed, ratified
        // Orion 3d723228). It is a live peer answering "I have nothing closer" —
        // proof that this target was reached and had no escape, which is exactly
        // the population a narrowing decision must weigh. The previous
        // `rateOfAnswerable` conditioned terminal replies OUT of the
        // denominator, which inflates the apparent hit rate by discarding the
        // negative evidence. Removed rather than kept alongside: a
        // more-flattering ratio sitting next to the honest ones gets quoted.
        rateOfReplies: (s.rankSent[i] - s.rankRejected[i]) > 0
          ? +(s.rankCloser[i] / (s.rankSent[i] - s.rankRejected[i])).toFixed(4)
          : 0,
      })).filter(b => b.sent > 0),
      // TOP-K CANDIDATE SURVIVAL, per CALL rather than per reply. `retained` is
      // the fraction of answerable calls whose NEAREST closer reply falls inside
      // K. Counting lost replies instead overstates the damage, because a call
      // needs one closer reply and may receive several.
      //
      // IT IS AN UPPER BOUND, NOT A DELIVERY RESULT (Aster fc8146ed, ratified
      // Orion 3d723228). These are calls observed under a FULL fan-out. A run
      // actually truncated to K would differ in timing and straggler behaviour,
      // and this says nothing about whether the message then arrives. Read it as
      // "could a K-wide fan-out have had a candidate", never as "a K-wide
      // fan-out works".
      callsWithAnyCloser: s.callsWithAnyCloser,
      topK: K_PROBES.map(k => ({
        k,
        answered: s.answeredWithinK[k],
        retained: s.callsWithAnyCloser
          ? +(s.answeredWithinK[k] / s.callsWithAnyCloser).toFixed(4) : 0,
      })),
      // Was the raw synaptome ever holding a peer greedy would have taken?
      // Non-zero falsifies "greedy failed, so every probe target is farther".
      targetsNearerThanSelf: s.targetsNearerThanSelf,
      // The free pass, measured independently of what the probes did.
      // Units in the names. Links are summed over calls; Calls are comparable to
      // probingCalls. Do not divide a Links count by a call count.
      incomingCandidateLinks: s.incomingCandidateLinks,
      incomingCouldAnswerCalls: s.incomingCouldAnswerCalls,
      incomingWonFinalCalls: s.incomingWonFinalCalls,
      // The free-answer fraction, now dimensionally valid: calls over calls.
      incomingCouldAnswerRate: s.calls
        ? +(s.incomingCouldAnswerCalls / s.calls).toFixed(4) : 0,
    };
    if (opts.reset) this._resetLookaheadStats();
    return out;
  }

  _resetLookaheadStats() {
    this._lookaheadStats = newLookaheadStats();
  }

  onEvent(handler) {
    if (typeof handler !== 'function') {
      throw new TypeError('AxonaPeer.onEvent: handler must be a function');
    }
    this._eventListeners.add(handler);
    return () => this._eventListeners.delete(handler);
  }

  // ─── Mesh introspection (v1.0 API) ─────────────────────────────────
  //
  // Three primitives apps use to track who's in their synaptome:
  //
  //   peer.peers()        → string[] of 66-char hex nodeIds
  //   peer.onPeerJoin(cb) → fires (peerId, ctx) on synapse admission
  //   peer.onPeerLeave(cb)→ fires (peerId, ctx) on synapse eviction
  //
  // Both event helpers return an unsubscribe function.  `ctx` is the
  // underlying event object so callers can inspect the addedBy /
  // reason without going to the lower-level onEvent stream.

  /**
   * Current synaptome membership as hex node IDs.
   * @returns {string[]}
   */
  peers() {
    const syn = this._node?.synaptome;
    if (!syn || typeof syn.keys !== 'function') return [];
    const out = [];
    for (const id of syn.keys()) {
      if (typeof id === 'string' && isHexId(id))      out.push(id);
      else if (typeof id === 'bigint')                out.push(toHex(id));
    }
    return out;
  }

  /**
   * @param {(peerId: string, event?: object) => void} handler
   * @returns {() => void} unsubscribe
   */
  onPeerJoin(handler) {
    if (typeof handler !== 'function') {
      throw new TypeError('peer.onPeerJoin: handler must be a function');
    }
    return this._onPeerLifecycleEvent('peer-joined', handler);
  }

  /**
   * @param {(peerId: string, event?: object) => void} handler
   * @returns {() => void} unsubscribe
   */
  onPeerLeave(handler) {
    if (typeof handler !== 'function') {
      throw new TypeError('peer.onPeerLeave: handler must be a function');
    }
    return this._onPeerLifecycleEvent('peer-left', handler);
  }

  _onPeerLifecycleEvent(eventType, handler) {
    const filter = (ev) => {
      if (!ev || ev.type !== eventType) return;
      const peerId = ev.peerId;
      const hex =
        (typeof peerId === 'string' && isHexId(peerId)) ? peerId :
        (typeof peerId === 'bigint')                    ? toHex(peerId) :
        null;
      if (hex === null) return;
      try { handler(hex, ev); }
      catch { /* listener errors are app-level; swallow */ }
    };
    this._eventListeners.add(filter);
    return () => this._eventListeners.delete(filter);
  }

  // ─── Internal: event filtering ────────────────────────────────────

  /**
   * @private
   * Decide whether a global engine event mentions this peer.  Phase 1
   * filter; refined in Phase 3 when the per-node event-emit sites
   * land directly on AxonaPeer.
   */
  _eventMentionsSelf(ev) {
    if (!ev || typeof ev !== 'object') return false;
    const me = this._node.id;
    // Common fields across the ProtocolEvent union.  Check all that
    // are documented in src/contracts/types.js; if the event doesn't
    // carry any of them it's a global event (cycle-snapshot) and
    // every per-peer instance receives it.
    return (
      ev.nodeId    === me ||
      ev.peerId    === me ||
      ev.observerId === me ||
      ev.sourceId  === me ||
      ev.type === 'cycle-snapshot'
    );
  }

  // ─── Write operations (Phase 3) ────────────────────────────────────
  //
  // Methods that mutate this peer's local state.  Bodies are copied
  // from AxonaEngine verbatim; `node` → `this._node`,
  // `this.X` (engine config) → `this._engine.X`, `this._vitality(node, s)`
  // → `this._vitality(s)` (peer's own method).  The engine retains
  // 1-line delegators for backward compat with internal callers.

  /**
   * B-3: route a gossip-introduced peer through FIRST-PARTY verification
   * before it can become a synapse.
   *
   * On identity-binding transports (web/node: boundPeers + onPeerBound +
   * openConnection) a peer named in triadic_introduce / hop_cache /
   * lateral_spread is NOT inserted from the message.  If we already hold an
   * authenticated channel to it, we admit it via the verified path; else we
   * open a connection (budgeted) and let the axona/4 handshake bind its
   * identity — `onPeerBound` then admits it.  A peer that can't prove the
   * claimed nodeId never binds and is never admitted, so forged gossip
   * cannot poison the routing table (eclipse).
   *
   * On transports without an identity-binding layer (the in-process sim /
   * benchmark engine) the prior vitality-based direct admission is preserved
   * unchanged — those environments have no identity to verify and are not a
   * security boundary.
   *
   * @param {bigint} peerId
   * @param {string} source  provenance tag ('triadic'|'hopCache'|'lateralSpread')
   */
  /**
   * ELIGIBLE(id) of the mark automaton (Hold-and-Fill v0.7 "Marks", row 10),
   * the one predicate nomination and dialing use. A table installed as a
   * bare Set by another owner answers by membership, as before.
   * @param {bigint} id
   */
  _isEligibleCandidate(id) {
    const marks = this._node?._deadPeers;
    if (!marks) return true;
    if (typeof marks.eligible === 'function') return marks.eligible(id);
    return !marks.has(id);
  }

  async _considerCandidate(peerId, source) {
    const node = this._node;
    // Row 12: the outcome is returned for the fill's bookkeeping —
    //   'skip'     nothing to do (held already, ineligible, guard refused, probe cap)
    //   'bound'    bound and admitted (already bound, or the bound-only open succeeded)
    //   'held'     a relay dial went out; the token is held until bind / deadline / sweep
    //   'deferred' capacity refused at the allocation boundary; nothing consumed (case 45)
    //   'failed'   no dial could be issued; the token ended as a cancel (counted)
    //   'added'    non-binding transport: the legacy vitality insert
    if (!node?.synaptome || typeof peerId !== 'bigint') return 'skip';
    if (peerId === node.id || node.synaptome.has(peerId)) return 'skip';
    // Row 10: a marked identity is dialed on its schedule only; an unmarked
    // one is not dialed while a full state holds.
    if (!this._isEligibleCandidate(peerId)) { this._dialIneligible = (this._dialIneligible || 0) + 1; return 'skip'; }
    const t = node.transport;
    const bindingCapable = t
      && typeof t.onPeerBound   === 'function'
      && typeof t.boundPeers    === 'function'
      && typeof t.openConnection === 'function';

    if (bindingCapable) {
      // Already authenticated? admit through the verified path immediately.
      let bound = false;
      try { bound = t.boundPeers().some(p => p === peerId); } catch { /* ignore */ }
      if (bound) { this._seedSynaptomeWithSponsor(peerId); return 'bound'; }
      // Budgeted probe: trigger a connection; the handshake binds identity
      // and onPeerBound admits on success. Never binds ⇒ never admitted.
      if ((this._verifyProbes ?? 0) >= MAX_VERIFY_PROBES) return 'skip';
      // Slice 3: the attempt guard (opt-in). Without it, a never-binding
      // candidate is re-probed on every nomination forever — the c16d12b
      // storm. With it: in-flight dedup, bounded retry with backoff, expiry
      // on exhaustion; the dht:presence record is the release valve.
      // Row 8: the fail-safe deadline for attempts whose signal never came.
      this._attemptGuard?.sweep?.();
      if (this._attemptGuard && !this._attemptGuard.allow(peerId)) return 'skip';
      this._verifyProbes = (this._verifyProbes ?? 0) + 1;
      const k = this._attemptGuard?.begin(peerId);
      // Row 10's CONSUME at ISSUE sits where the dial actually goes out
      // (Aster a2c1d79f R8-1). On a transport WITH connectViaRelay (web) the
      // open below is bound-only and issues nothing on the wire; consuming
      // before it moved a due exhausted mark's window forward so the
      // post-await eligibility re-read then refused the dial the mark had
      // just permitted — the consume is at the relay issue below. On a
      // transport WITHOUT connectViaRelay (the sim, a legacy node transport)
      // the open IS the dial, so the consume stays here (row 10's fence).
      // R2-I1 (Aster 2e8142a5): under the fill, availability (cap − admitted
      // − other attempts in flight) is read here, BEFORE the open and before
      // anything is consumed, on both paths. On the RELAY path it is read
      // again at the relay issue below, after the awaited open; where the
      // open IS the dial there is no second read (Vega 7702b4de): the
      // consume has run, and a failed open then ends as a counted failure
      // when the identity is still eligible, or is released on the
      // post-open eligibility re-read when the consume moved its window (a
      // just-refilled exhausted mark; R11-1) — never a deficit deferral. No
      // availability here: the token is RELEASED (no count), nothing
      // consumed, the caller keeps the nomination. Legacy (unarmed) paths
      // unchanged.
      if (this._fillArmed() && !this._isReturnCandidate(peerId) && this._fillAvailability(true) <= 0 && !this._improveAdmits(peerId)) {   // Perimeter v0.1 §6: a predicted displacement is covered; 4.163.0: the return's ONE candidate has a reserved slot
        this._verifyProbes = Math.max(0, (this._verifyProbes ?? 1) - 1);
        this._attemptGuard?.release?.(peerId, k);
        this._dialDeferredDeficit = (this._dialDeferredDeficit ?? 0) + 1;
        return 'deferred-deficit';
      }
      const openIsTheDial = typeof t.connectViaRelay !== 'function';
      if (openIsTheDial) { try { this._node?._deadPeers?.consume?.(peerId); } catch { /* bookkeeping only */ } }
      let opened = false;
      try { opened = await t.openConnection(peerId); }
      catch { /* unverifiable → not admitted */ }
      finally { this._verifyProbes = Math.max(0, (this._verifyProbes ?? 1) - 1); }
      // Row 8 (Hold-and-Fill v0.15, case 16): ONE token per attempt, ended
      // EXACTLY ONCE at BIND, CANCEL or DEADLINE. Until this change the
      // token ended here, before the relay dial below went out, so the dial
      // ran outside the guard: the identity read as not in flight, a second
      // nomination could dial it again, and the bind or timeout of the real
      // channel counted nothing. Now: a bound-only open that succeeded IS the
      // bind; a relay dial that was issued keeps the token, which the
      // peer-bound handler ends on bind and the negotiation-failed handler
      // (row 13) ends on deadline, with the guard's sweep as the fail-safe;
      // a dial that could not be issued ends the token here as a failure,
      // which is what the guard counted before (its brake on a never-binding
      // candidate when relay is disabled). Deferring without a count when the
      // relay is merely throttled is row 12's reservation step.
      if (opened) { this._attemptGuard?.end(peerId, true, Date.now(), k); return 'bound'; }
      // R11-1 (Aster d787d245), the same boundary here: the open was awaited
      // and a loss may have marked the identity meanwhile; re-read
      // eligibility before any effect. Nothing went out: the token is
      // RELEASED without counting an attempt.
      if (!this._isEligibleCandidate(peerId)) { this._dialIneligibleAfterOpen = (this._dialIneligibleAfterOpen ?? 0) + 1; this._attemptGuard?.release?.(peerId, k); return 'skip'; }
      // R2-I1: availability re-read after the awaited open, at the relay
      // issue — on the RELAY path only (Vega 7702b4de): where the open is the
      // dial the consume has already run and the open was the attempt, so a
      // failed open falls through to end(false) below when the identity is
      // still eligible (the re-read above released it otherwise), as before.
      if (!openIsTheDial && this._fillArmed() && !this._isReturnCandidate(peerId) && this._fillAvailability(true) <= 0 && !this._improveAdmits(peerId)) {
        this._attemptGuard?.release?.(peerId, k);
        this._dialDeferredDeficit = (this._dialDeferredDeficit ?? 0) + 1;
        return 'deferred-deficit';
      }
      // AUTONOMOUS BRIDGELESS CONNECT.  openConnection only succeeds for a
      // peer the transport already has a (bridge-assigned) binding for; a peer
      // discovered purely peer-to-peer (triadic_introduce / hop_cache /
      // lateral_spread) has none, so without the bridge it could never be
      // connected.  When the transport supports peer-relay (web transport with
      // meshRelay on), fall back to forming the edge by relaying the WebRTC
      // signaling THROUGH the mesh — no bridge required.  The axona/4 handshake
      // on the resulting channel binds the identity and onPeerBound admits it,
      // so a forged introduction still can't poison the table.  This is what
      // makes new-connection formation independent of the bridge in steady
      // state; connectViaRelay itself no-ops when meshRelay is disabled, when
      // we're not yet meshed (cold bootstrap still needs the rendezvous), or
      // when a channel/binding to the peer already exists.
      let issued = false, inc = null, deferred = false;
      if (typeof t.connectViaRelay === 'function') {
        let r = false;
        try { r = t.connectViaRelay(toHex(peerId)); }
        catch { r = false; /* best-effort; falls back to bridge if relay can't route */ }
        if (r === null) deferred = true;                       // row 12 (R12-2): capacity refused at the allocation boundary; nothing started
        else { issued = r !== false && r != null; inc = (typeof r === 'string') ? r : null; }   // row 8: the started negotiation's incarnation
        // Row 10: CONSUME at ISSUE — in the same synchronous step as the
        // issue, and only for a dial that went out (R12-2): a capacity
        // refusal consumes no attempt and moves no mark window.
        if (issued) { try { this._node?._deadPeers?.consume?.(peerId); } catch { /* bookkeeping only */ } }
      }
      if (issued) {
        this._attemptGuard?.attach?.(peerId, k, inc);                                     // correlate the token with THIS channel
        this._guardTokensHeld = (this._guardTokensHeld ?? 0) + 1;
        return 'held';                                                                    // token lives: bind / deadline / sweep
      }
      if (deferred) {
        // Case 45 at the allocation boundary: the token is RELEASED (no
        // attempt counted), the mark is untouched, and the caller keeps the
        // candidate nominated for a later tick.
        this._attemptGuard?.release?.(peerId, k);
        this._dialDeferredAtIssue = (this._dialDeferredAtIssue ?? 0) + 1;
        return 'deferred';
      }
      this._attemptGuard?.end(peerId, false, Date.now(), k);                              // cancel: nothing went out
      return 'failed';
    }

    // Non-binding transport: preserve prior vitality-based direct admit.
    const stratum = this._clz(node.id ^ peerId);
    const syn = new Synapse({ peerId, latencyMs: 0, stratum });
    syn.weight   = 0.5;
    syn.inertia  = this._domain.simEpoch;
    syn._addedBy = source;
    await this._addByVitality(syn);
    return 'added';
  }

  /**
   * Admission by vitality. BELOW CAP this is an admit of a bound candidate:
   * open (bound-only on the web transport) and insert. AT CAP it was a swap
   * (delete the lowest-vitality victim, close it, insert the candidate) and
   * is SKIPPED BEFORE THE OPEN (Hold-and-Fill v0.5 row 6, axona-docs
   * 4334504; Aster 76bc93dd item 5, Vega 79ccdf05 row 5): no open, no
   * delete, no insert, counted `vitality-swap-skipped`. An unbound candidate
   * never had a channel; a bound one stays bound and is reconciled by the
   * fill (row 7) when it is armed. The at-cap replacement is Phase 2's swap
   * rule, which asks the duty gate; until it exists a node at cap holds.
   */
  async _addByVitality(newSyn) {
    const node   = this._node;
    const domain = this._domain;
    const cap = this._capM();

    if (node.synaptome.size >= cap) {
      this._vitalitySwapSkipped = (this._vitalitySwapSkipped || 0) + 1;
      this._emitLog?.('info', 'vitality-swap-skipped', {
        candidate: toHex(newSyn.peerId), size: node.synaptome.size, cap, source: newSyn._addedBy ?? null,
      });
      return false;
    }

    const opened = await node.transport.openConnection(newSyn.peerId);
    if (!opened) return false;
    if (!this._legacyInsertAllowed(newSyn.peerId, 'vitality')) return false;   // G6: an I channel enters the table only by reclass

    const measuredLat = node.transport.getLatency(newSyn.peerId);
    newSyn.latency = (measuredLat >= 0) ? measuredLat : 200;

    node.addSynapse(newSyn);
    return true;
  }

  /**
   * Row 9: the hop_cache sender. GATED on the maintenance arm flag
   * (`synaptomeMaintain`, armed by the launcher with the fill). Sends
   * `hop_cache { target, depth: 0 }` to at most LATERAL_K distinct hops of the
   * trace, nearest the target first, never to self or to the target, once
   * per call. Opportunistic: a hop whose channel is not open is skipped by
   * the transport and the lookup's result is unaffected. THE COUNTS ARE
   * ATTEMPTS (Aster a8cd8f25): notify() on the web transport returns without
   * sending for an absent binding or a closed channel, and the composite
   * returns on no route; nothing here knows whether a frame left or arrived.
   * @param {bigint} targetKey
   * @param {Array<{fromId: bigint}>} trace
   * @returns {number} notify attempts issued
   */
  _sendHopCache(targetKey, trace) {
    if (!this._maintainCfg) return 0;
    const node = this._node; const t = node?.transport;
    if (!t || typeof t.notify !== 'function' || !Array.isArray(trace)) return 0;
    const selfId = node.id; const K = this._domain?.LATERAL_K ?? 3;
    const hops = []; const seen = new Set();
    for (let i = trace.length - 1; i >= 0 && hops.length < K; i--) {
      const hop = trace[i]?.fromId;
      if (typeof hop !== 'bigint' || hop === selfId || hop === targetKey || seen.has(hop)) continue;
      seen.add(hop); hops.push(hop);
    }
    for (const hop of hops) {
      t.notify(hop, 'hop_cache', { target: targetKey, depth: 0 })
        .catch(() => { /* opportunistic — see _reinforceWave comment */ });
    }
    this._hopCacheAttempts = (this._hopCacheAttempts ?? 0) + hops.length;
    this._hopCacheLast = { target: targetKey, hops, attempted: hops.length };
    if (hops.length) this._emitLog?.('info', 'hop-cache-attempted', { target: toHex(targetKey), hops: hops.length });
    return hops.length;
  }

  /** LTP reinforcement wave along a successful lookup trace.  The
   *  first trace entry's `fromId` is this peer itself (we're the
   *  lookup source); skip the self-notify — transport.notify doesn't
   *  support self-loops, and any local LTP for our own synapse is
   *  handled inline by _lookupStep without going through the wire. */
  _reinforceWave(trace) {
    const selfId = this._node.id;
    for (let i = trace.length - 1; i >= 0; i--) {
      const { fromId, synapse } = trace[i];
      if (fromId === selfId) continue;
      // LTP reinforcement is opportunistic.  When the trace hop's
      // channel isn't open (common when lookup_step used routed
      // delivery rather than a direct send to that hop) the notify
      // throws and we silently skip — the lookup itself succeeded.
      // Without silencing, at scale (25K × 5000 warmup lookups) the
      // synchronous console.error spam becomes the wall-clock
      // bottleneck.
      this._node.transport.notify(fromId, 'reinforce', { synapsePeerId: synapse.peerId })
        .catch(() => { /* opportunistic — see comment */ });
    }
  }

  /**
   * Triadic-closure transit-counting.  After TRIADIC_THRESHOLD
   * observations of (origin→nextId) transiting through us, send the
   * origin a 'triadic_introduce' notification.
   */
  _recordTransit(originId, nextId) {
    const node = this._node;
    const key   = `${originId}_${nextId}`;
    const count = (node.transitCache.get(key) ?? 0) + 1;
    if (count >= this._domain.TRIADIC_THRESHOLD) {
      node.transitCache.delete(key);
      node.transport.notify(originId, 'triadic_introduce', { peerId: nextId })
        .catch(() => { /* opportunistic — see _reinforceWave comment */ });
    } else {
      node.transitCache.set(key, count);
      capOldest(node.transitCache, TRANSIT_CACHE_CAP);
    }
  }

  // _tryAnneal lived here until Hold-and-Fill v0.5 row 6 (axona-docs
  // 4334504). It deleted the weakest synapse and closed its channel, THEN
  // tried a candidate through the bound-only openConnection, which returns
  // false for any stranger (webrtc.js:323-325), so under lookup load it
  // pruned the table below cap and replaced nothing (v0.1 "What the code does
  // today", Aster 2552a639: the defect is conditional, a bound-not-in-table
  // candidate could open; Vega 127cb170). Removed, not patched: Rule 1 says
  // no voluntary path removes a peer below cap, and the at-cap replacement
  // anneal was the ancestor of is Phase 2's swap rule, which opens before it
  // deletes and asks the duty gate first. The 'anneal-fired' event has no
  // emitter in the kernel now; the sim engine's own anneal is untouched.

  /**
   * Dead-synapse replacement.  Closes the dead channel, finds a
   * candidate in the same stratum group, opens a fresh channel.
   */
  async _evictAndReplace(deadSyn) {
    const node   = this._node;
    const domain = this._domain;

    node.synaptome.delete(deadSyn.peerId);
    node.connections?.delete(deadSyn.peerId);
    await node.transport.closeConnection(deadSyn.peerId);

    const group = Math.min(domain.STRATA_GROUPS - 1, deadSyn.stratum >>> 2);
    const candidate = await this._localCandidate(group * 4, group * 4 + 3);
    if (!candidate || node.synaptome.has(candidate.id)) return null;

    const opened = await node.transport.openConnection(candidate.id);
    if (!opened) return null;
    if (!this._legacyInsertAllowed(candidate.id, 'evictReplace')) return null;   // G6

    const weights = [];
    for (const s of node.synaptome.values()) weights.push(s.weight);
    weights.sort((a, b) => a - b);
    const medW = weights.length > 0 ? weights[weights.length >> 1] : domain.VITALITY_FLOOR;

    const measuredLat = node.transport.getLatency(candidate.id);
    const latMs   = (measuredLat >= 0) ? measuredLat : 200;
    const stratum = clz264(node.id ^ candidate.id);
    const syn     = new Synapse({ peerId: candidate.id, latencyMs: latMs, stratum });
    syn.weight    = medW;
    syn._addedBy  = 'evictReplace';
    node.addSynapse(syn);
    return syn;
  }

  /**
   * 2-hop neighbourhood scan via parallel `local_probe` RPCs.  Picks
   * a random candidate from the under-represented stratum group [lo, hi].
   * Returns `{id}` or null.
   */
  async _localCandidate(lo, hi) {
    const node   = this._node;
    const domain = this._domain;

    const probeTargets = [...node.synaptome.values()].map(s => s.peerId);
    if (probeTargets.length === 0) return null;

    const settled = await Promise.allSettled(
      probeTargets.map(peerId => node.transport.send(peerId, 'local_probe', null))
    );

    // Dead-peer filter (#48): _localCandidate used to return any peer
    // a probe-target advertised even if WE had just marked that peer
    // dead.  The _evictAndReplace caller would then admit the same
    // dead peer back into the synaptome via _addByVitality, undoing
    // the eviction.  Filter at assembly time — by ELIGIBILITY (row 10),
    // not by mark existence: a marked identity whose schedule has come due
    // is a candidate again; an unmarked one is not while MARKS-FULL or
    // POLICY-FULL holds.
    const candidates = [];
    outer:
    for (const r of settled) {
      if (r.status !== 'fulfilled' || !Array.isArray(r.value)) continue;
      for (const id of r.value) {
        if (id === node.id) continue;
        if (!this._isEligibleCandidate(id)) continue;
        if (node.synaptome.has(id)) continue;
        const stratum = clz264(node.id ^ id);
        if (stratum < lo || stratum > hi) continue;
        candidates.push(id);
        if (candidates.length >= domain.ANNEAL_LOCAL_SAMPLE) break outer;
      }
    }
    if (candidates.length === 0) return null;

    const chosenId = candidates[Math.floor(Math.random() * candidates.length)];
    return { id: chosenId };
  }

  // ─── Routed messaging + pub/sub primitives (Phase 3d–f) ────────────
  //
  // These deliver AxonaManager's pub/sub on top of NH-1's transport
  // contract.  Bodies are copied from the engine verbatim; `node` →
  // `this._node`; the per-peer handler tables continue to live on
  // `this._engine._routedHandlers` / `_directHandlers` until Phase 4
  // splits the storage too.  This is intentional: minimising changes
  // to handler-storage shape during Phase 3 keeps the gate strict.

  /**
   * K-closest iterative search.  Async; uses parallel
   * `find_closest_set` RPCs.  Returns BigInt peer ids sorted by XOR
   * distance to targetId.
   */
  async findKClosest(targetId, K = 5, { alpha = 3, maxRounds = 40 } = {}) {
    const src = this._node;
    if (!src) return [];
    // Accept BigInt (canonical kernel form).  No hex conversion needed.
    const targetBig = (typeof targetId === 'bigint')
      ? targetId
      : (() => { throw new TypeError(`findKClosest: targetId must be bigint, got ${typeof targetId}`); })();

    // The bridge is a connection rendezvous, not a routable DHT node — it must
    // never be returned as a topic's closest node (root hint), or every same-
    // region topic funnels its subscribe-k to the bridge, which can't serve as a
    // root → the tree never forms (captured: SUB/PUB routed to the bridge id,
    // role=— everywhere, 0 delivery on contended regions).
    const distances = new Map();
    const addCandidate = (peerId) => {
      if (typeof peerId !== 'bigint' || distances.has(peerId)) return;
      distances.set(peerId, peerId ^ targetBig);
    };

    addCandidate(src.id);
    for (const syn of src.synaptome.values())         addCandidate(syn.peerId);
    for (const syn of src.incomingSynapses.values())  addCandidate(syn.peerId);

    // ROUTE_TRACE telemetry (no-op off): density of the seed pool + how much of
    // it is already closer than self (0 → sparse-table local minimum).
    const _rt = this._routeTrace ? {
      t0: (globalThis.performance?.now?.() ?? Date.now()),
      seedPool: distances.size, synCount: src.synaptome?.size ?? 0, inCount: src.incomingSynapses?.size ?? 0,
      selfDist: src.id ^ targetBig, probes: 0, fulfilled: 0, rejected: 0, roundsRun: 0,
    } : null;
    if (_rt) { let c = 0; for (const d of distances.values()) if (d < _rt.selfDist) c++; _rt.closerInSeed = c; }

    const visited = new Set();
    let lastPoolSize = 0;
    let stableRounds = 0;

    for (let round = 0; round < maxRounds; round++) {
      if (_rt) _rt.roundsRun = round + 1;
      const sorted = [...distances.entries()]
        .sort((a, b) => a[1] < b[1] ? -1 : 1)
        .map(([peerId]) => peerId);
      const topK = sorted.slice(0, K);
      const topKAllVisited = topK.every(p => visited.has(p));

      let toQuery = topK.filter(p => !visited.has(p)).slice(0, alpha);
      if (toQuery.length < alpha) {
        const remaining = alpha - toQuery.length;
        const beyond = sorted
          .filter(p => !visited.has(p) && !topK.includes(p))
          .slice(0, remaining);
        toQuery = toQuery.concat(beyond);
      }
      if (toQuery.length === 0) break;

      // Never PROBE a known-dead or unconnected peer (the guard greedy already
      // applies): a dead peer's transport.send only rejects after its timeout,
      // and Promise.allSettled below waits for the slowest in the batch. Gated;
      // flag-off is the prior behaviour. Candidates are untouched — only probes.
      const probes = toQuery.filter(p => {
        if (p === src.id) return false;
        if (this._findkSkipDead) {
          if (src._deadPeers && src._deadPeers.has(p)) return false;
          const tr = src.transport;
          if (tr && typeof tr.isConnected === 'function' && !tr.isConnected(p)) return false;
        }
        return true;
      });
      for (const p of toQuery) visited.add(p);   // mark all considered (incl. skipped) so we don't reselect them

      if (probes.length > 0) {
        const settled = await Promise.allSettled(
          probes.map(peerId =>
            src.transport.send(peerId, 'find_closest_set',
              { target: targetBig, K: this._domain._k })
          )
        );
        for (const r of settled) {
          if (r.status !== 'fulfilled' || !Array.isArray(r.value)) continue;
          for (const peerId of r.value) { addCandidate(peerId); this._nominateCandidate(peerId, 'closest-set'); }   // row 12: NEIGHBOURS source (inert unless the fill is armed)
        }
        if (_rt) { _rt.probes += probes.length; for (const r of settled) { if (r.status === 'fulfilled') _rt.fulfilled++; else _rt.rejected++; } }
      }

      const grew = distances.size > lastPoolSize;
      lastPoolSize = distances.size;
      stableRounds = grew ? 0 : stableRounds + 1;
      if (topKAllVisited && stableRounds >= 1) break;
    }

    const _result = [...distances.entries()]
      .sort((a, b) => a[1] < b[1] ? -1 : 1)
      .slice(0, K)
      .map(([peerId]) => peerId);
    if (_rt) {
      const term = _result[0] ?? null;
      this._emitLog('info', 'route-lookup', {
        target: (typeof targetBig === 'bigint' ? targetBig.toString(16).slice(0, 12) : null),
        seedPool: _rt.seedPool, synCount: _rt.synCount, inCount: _rt.inCount, closerInSeed: _rt.closerInSeed,
        rounds: _rt.roundsRun, probes: _rt.probes, fulfilled: _rt.fulfilled, rejected: _rt.rejected,
        elapsedMs: Math.round((globalThis.performance?.now?.() ?? Date.now()) - _rt.t0),
        terminus: (term != null ? term.toString(16).slice(0, 12) : null), terminusIsSelf: (term != null && term === src.id),
      });
    }
    return _result;
  }

  /**
   * Send a routed message starting from this peer.  Greedy 1-hop or
   * 2-hop terminal check; dispatches local routed handler; if not
   * consumed AND not terminal, forwards via route_msg request chain.
   */
  async routeMessage(targetId, type, payload, opts = {}) {
    if (typeof targetId !== 'bigint') {
      throw new TypeError(`peer.routeMessage: targetId must be bigint, got ${typeof targetId}`);
    }
    const originNode = this._node;
    const originId   = opts.fromId ?? nodeIdToHex(originNode.id);

    // SIGNAL RETURN ROUTE (originator): the first reverse hop is taken only
    // while a channel to it is open; the rest rides the frame as `rpath`.
    let nextHopId = null, rpathRest = null;
    if (Array.isArray(opts.rpath) && opts.rpath.length && typeof originNode.transport?.isConnected === 'function') {
      try {
        const f = asId(opts.rpath[0]);
        if (f !== originNode.id && originNode.transport.isConnected(f)) { nextHopId = f; rpathRest = opts.rpath.slice(1, SIGNAL_RPATH_MAX); }
      } catch { /* unreadable entry: no return route */ }
    }
    // BOUND TARGET (4.145.0): the origin holds an open, healthy channel to the target.
    if (nextHopId === null && this._domain?.BOUND_TARGET_DELIVER && this._boundTargetOk(targetId, null)) {
      nextHopId = targetId;
      const BT = (this._boundTargetStats ??= { lookup: 0, route: 0, origin: 0 });
      BT.origin++;
    }
    if (nextHopId === null) nextHopId = this._greedyNextHopToward(targetId);
    let viaNext   = null;
    let isTerminal = nextHopId === null;
    if (isTerminal) {
      // R2/R3: the origin's path is itself.
      const closer = await this._findCloserInTwoHops(targetId, { exclude: new Set([originNode.id]) });
      if (closer && closer.first !== originNode.id) {
        nextHopId  = closer.first;
        viaNext    = closer.via;
        isTerminal = false;
      }
    }

    // R4: terminal only if this node can serve (see the route_msg handler).
    const capable = isTerminal ? this._servingCapable() : true;
    const result = await this._deliverRouted(type, payload, {
      fromId:   originId,
      targetId,
      hopCount: 0,
      isTerminal: isTerminal && capable,
      node:     originNode,
    });

    if (result === 'consumed' || result?.consumed === true) {
      return { consumed: true, atNode: originNode.id, hops: 0, ...(typeof result?.retained === 'boolean' ? { retained: result.retained } : {}) };
    }
    if (isTerminal && capable) {
      return { consumed: false, atNode: originNode.id, hops: 0, terminal: true };
    }
    if (isTerminal && !capable) {
      const st = (this._servingCapableStats ??= { calls: 0, capable: 0, incapable: 0, exception: 0 });
      const fb = this._capableFallbackHop(targetId, new Set([originNode.id]));
      if (fb === null) {
        st.noCapableTerminal = (st.noCapableTerminal | 0) + 1;
        return { consumed: false, atNode: originNode.id, hops: 0, exhausted: true, stopped: 'no-capable-terminal' };
      }
      st.forwardedIncapable = (st.forwardedIncapable | 0) + 1;
      nextHopId = fb; isTerminal = false;
    }

    // Lazy channel-open on the FIRST hop (v4.3.2): the forwarding path
    // (route_msg handler) already opens a channel to an unconnected next hop
    // mid-walk, but the ORIGIN's first send did not — so a pub/sub routed toward
    // a resolved-but-unconnected root (a gossip-known node in the K-closest set
    // that isn't yet a mesh peer), and the root's reverse DELIVER toward a
    // subscriber it isn't connected to, both silently failed → the subscriber
    // never attached (empty `_upstream`), the dominant residual no-delivery case.
    // Open the channel first so the routed SUB/PUB/DELIVER traverses a real link.
    // B1 (Mesh Signaling Route First v0.1): the origin's chosen hop is tentative
    // until the send issues; _findCloserInTwoHops, _deliverRouted and the open
    // are awaits. ON: a dead edge takes the next live usable peer closer than
    // the origin, bounded by that set. OFF: one candidate, as 4.124.0.
    const _rsOn = !!this._domain?.LOOKUP_RESELECT;
    const _rsTried = new Set();
    let _rsN = 0;
    const _rsExclude = new Set([originNode.id]);
    const _rsPick = () => {
      let best = null, bestD = originNode.id ^ targetId;
      for (const { id } of this._usablePeers({ exclude: _rsExclude })) {
        if (_rsTried.has(id)) continue;
        const d = id ^ targetId;
        if (d < bestD) { bestD = d; best = id; }
      }
      return best;
    };
    const _rsConn = (typeof originNode.transport?.isConnected === 'function') ? originNode.transport.isConnected.bind(originNode.transport) : null;
    for (;;) {
    if (typeof originNode.transport.isConnected === 'function'
        && !originNode.transport.isConnected(nextHopId)
        && typeof originNode.transport.openConnection === 'function') {
      try { await originNode.transport.openConnection(nextHopId); }
      catch { /* fall through; send may still route via the bridge/relay sink */ }
    }
    if (_rsOn && _rsConn && !_rsConn(nextHopId)) {
      _rsTried.add(nextHopId); _rsN += 1; viaNext = null; rpathRest = null;
      const n = _rsPick();
      this._emitLog?.('info', 'lookup-reselect', { kind: 'origin', hop: 0, dead: toHex(nextHopId).slice(0, 12), next: n !== null ? toHex(n).slice(0, 12) : null, why: 'dead-after-await', reselects: _rsN });
      if (n !== null) { nextHopId = n; continue; }
      return { consumed: false, atNode: originNode.id, hops: 0, exhausted: true, stopped: 'no-live-hop' };
    }

    // Origin hop (0->1) DELIVER telemetry — same LAT_TRACE gate; pairs with the
    // first forwarder's rx by hopAttemptId. No wire/behaviour change when off.
    const _hopLt = this._axonaManager?._latTrace === true && type === 'pubsub:deliver';
    let _hopId = null, _hopMids = null, _enqT = 0, _sendT = 0;
    if (_hopLt) {
      const _dm = Array.isArray(payload?.msgs) ? payload.msgs : [];
      _hopMids = _dm.map((m) => m?.msgId).filter(Boolean).slice(0, 8);
      _hopId = `h${(this._hopSeq = (this._hopSeq | 0) + 1)}@${toHex(originNode.id).slice(-6)}`;
      _enqT = Date.now();   // transition-ledger: enqueue moment (before the transport handoff)
    }
    try {
      // Wire payload `targetId` is hex (per the v1.5 contract; the
      // receiver handles either form, but hex is the canonical wire
      // shape so this also works over JSON-serialising transports).
      if (_hopLt) _sendT = Date.now();   // hand-to-transport moment
      const downstream = await originNode.transport.send(nextHopId, 'route_msg', {
        type, payload, targetId: toHex(targetId), hops: 1, originId,
        path: [toHex(originNode.id)],                                     // R3
        ...(viaNext != null ? { via: toHex(viaNext) } : {}),              // R2
        ...(rpathRest && rpathRest.length ? { rpath: rpathRest } : {}),   // signal return route
        ...(_hopLt ? { hopAttemptId: _hopId } : {}),
      });
      if (_hopLt) {
        this._axonaManager._deliverHopTx(_hopMids, _hopId, 1, toHex(originNode.id), toHex(nextHopId), 'ok', null);
        const _oc = this._axonaManager._txOutcome(true, null);   // transition-ledger: sender row per msg
        for (const mid of _hopMids) this._axonaManager._txLedger({ msgId: mid, edgeAttemptId: _hopId, from: toHex(originNode.id), to: toHex(nextHopId), hopIdx: 1, enqueueT: _enqT, sendAttemptT: _sendT, ..._oc });
      }
      return downstream;
    } catch (e) {
      if (_hopLt) {
        this._axonaManager._deliverHopTx(_hopMids, _hopId, 1, toHex(originNode.id), toHex(nextHopId), 'fail', String(e?.message || e));
        const _oc = this._axonaManager._txOutcome(false, e);
        for (const mid of _hopMids) this._axonaManager._txLedger({ msgId: mid, edgeAttemptId: _hopId, from: toHex(originNode.id), to: toHex(nextHopId), hopIdx: 1, enqueueT: _enqT, sendAttemptT: _sendT, ..._oc });
      }
      if (_rsOn && isEdgeLoss(e)) {
        _rsTried.add(nextHopId); _rsN += 1; viaNext = null; rpathRest = null;
        const n = _rsPick();
        this._emitLog?.('info', 'lookup-reselect', { kind: 'origin', hop: 0, dead: toHex(nextHopId).slice(0, 12), next: n !== null ? toHex(n).slice(0, 12) : null, why: 'send-threw', reselects: _rsN });
        if (n !== null) { nextHopId = n; continue; }
      }
      return { consumed: false, atNode: originNode.id, hops: 0, exhausted: true };
    }
    }
  }

  // ── Peer-relayed signaling sink (bridgeless connect) ────────────────
  //
  // Registered as the web transport's `setSignalRelay` hook on start().
  // The transport's sendSignal calls this with (toNodeIdHex, signalPayload)
  // when it wants to deliver an SDP/ICE frame; we route it through the mesh
  // as a `mesh:signal` to the target.  Synchronous "took ownership" return:
  //   true  → we will deliver via the mesh (the sink skips the bridge)
  //   false → we can't (not meshed / bad id) — the sink falls back to the
  //           bridge, the cold-bootstrap rendezvous path (design §3.3).
  _relaySignalSink(toHexId, signal) {
    if (!this._started || !this._node?.alive) return false;
    if (typeof toHexId !== 'string') return false;
    if (this._node.synaptome.size === 0) return false;   // not meshed → bridge
    let toBig;
    try { toBig = fromHex(toHexId); } catch { return false; }
    if (toBig === this._node.id) return false;
    // Fire-and-forget; the negotiation's own retry/timeout (mesh layer)
    // re-drives if a frame is lost (design §6).
    this._relayMeshSignal(toBig, toHexId, signal).catch(() => {});
    return true;
  }

  /** Deliver one signaling frame to `toBig` over the mesh as a routed
   *  `mesh:signal`.  Reachability is gated on the iterative lookup
   *  (alpha-parallel, dead-peer-aware — Peer-Relayed-Signaling §8b
   *  finding 6), cached briefly; delivery is route_msg with one retry. */
  async _relayMeshSignal(toBig, toHexId, signal) {
    // Hop trace (4.121.0, David 2026-10-22 "Trace the relayed signal hop by hop
    // first"): the ORIGIN's verdict for each relayed offer/answer — the
    // reachability verdict that gates it, then the route's result. Before this,
    // an unreachable verdict or a failed route left only a domain event no log
    // carried. Offers and answers only; candidates would swamp the log.
    const traced = !!signal && (signal.kind === 'sdp-offer' || signal.kind === 'sdp-answer');
    const t0 = Date.now();
    const pre = this._relayReach ? this._relayReach.get(toBig.toString(16)) : null;
    const wasCached = !!(pre && (t0 - pre.ts) < RELAY_REACH_TTL_MS);
    const origin = (ctx) => { if (traced) this._emitLog?.('info', 'relay-signal-origin', { to: String(toHexId).slice(0, 12), kind: signal.kind, attempt: signal.attempt ?? null, ms: Date.now() - t0, ...ctx }); };
    // 4.163.0 (Bridge-Return v0.4; v0.1 item 3 for this one case): a name a
    // bridge gave us on a return is reached THROUGH that bridge, one hop.
    // Across a split this node's own lookup cannot find it: every peer it
    // holds is on its own side. The own lookup stays the fallback.
    {
      const vkey = String(toHexId).toLowerCase();
      const via = this._brVia?.get(vkey);
      if (via && via.exp > t0 && typeof via.via === 'bigint') {
        try {
          const r = await this.routeMessage(toBig, 'mesh:signal', { from: toHex(this._node.id), signal }, { rpath: [toHex(via.via), vkey] });
          if (r && r.consumed) { origin({ reach: 'return-bridge', result: 'delivered', hops: r.hops ?? null, tries: 1 }); return; }
        } catch { /* fall back to the own lookup */ }
      } else if (via) { this._brVia.delete(vkey); }
    }
    // SIGNAL RETURN ROUTE: a node whose offer reached us has a route TO us;
    // the reverse of its hops is tried first, and the own lookup stays the
    // fallback. Behind SIGNAL_RETURN_ROUTE (default off).
    if (this._domain?.SIGNAL_RETURN_ROUTE && this._sigReturn) {
      const key = String(toHexId).toLowerCase();
      const ret = this._sigReturn.get(key);
      if (ret && ret.exp > t0) {
        const RS = (this._returnRouteStats ??= { honoured: 0, unavailable: 0, originated: 0, delivered: 0, fellBack: 0 });
        RS.originated++;
        try {
          const r = await this.routeMessage(toBig, 'mesh:signal', { from: toHex(this._node.id), signal }, { rpath: ret.rpath });
          if (r && r.consumed) { RS.delivered++; origin({ reach: 'return-route', result: 'delivered', hops: r.hops ?? null, tries: 1 }); return; }
        } catch { /* fall back to the own lookup */ }
        RS.fellBack++;
      } else if (ret) { this._sigReturn.delete(key); }
    }
    if (!(await this._relayReachable(toBig))) {
      this._domain?._emit?.({ type: 'mesh-signal-unreachable', to: toHexId });
      // 4.122.0: name WHY the lookup said no (David: "Log why each lookup fails").
      const v = this._relayReach ? this._relayReach.get(toBig.toString(16)) : null;
      const f = v && v.fail ? v.fail : null;
      origin({
        reach: wasCached ? 'cached-no' : 'lookup-no', result: 'not-sent', lookupWhy: v ? (v.why ?? null) : null,
        ...(f ? { failHop: f.hop ?? null, failAt: f.at ?? null, failNext: f.next ?? null, failConnected: f.connected ?? null, failOpened: f.opened ?? null, failAddedBy: f.addedBy ?? null, failDirect: f.direct ?? null, failIsTarget: f.isTarget ?? null, failErr: f.err ?? null, ...(f.reselects != null ? { failReselects: f.reselects } : {}) } : {}),
      });
      this._onNoPath?.(toBig, toHexId, signal, 'not-sent');   // P3: the offer never left — confirmed non-delivery (optional: fences call this on a stub)
      return;
    }
    const reach = wasCached ? 'cached-ok' : 'lookup-ok';
    // Canonical 66-char hex (the web transport's meshId form) so the
    // responder's answer routes back via fromHex() without a width mismatch.
    const body = { from: toHex(this._node.id), signal };
    let last = null, threw = 0;
    for (let tryN = 0; tryN < 2; tryN++) {
      try {
        const r = await this.routeMessage(toBig, 'mesh:signal', body);
        last = r;
        if (r && r.consumed) {
          origin({ reach, result: 'delivered', hops: r.hops ?? null, tries: tryN + 1 });
          if (signal?.kind === 'sdp-offer') { try { this._attemptGuard?.pathDelivered?.(toBig); } catch { /* bookkeeping only */ } }   // 4.127.0: the path is good
          return;
        }
      } catch { threw++; /* retry */ }
    }
    this._domain?._emit?.({ type: 'mesh-signal-relay-failed', to: toHexId });
    const why = !last ? 'threw' : last.terminal ? 'terminal-not-target' : last.exhausted ? (last.stopped || 'exhausted') : 'not-consumed';
    const at = last && last.atNode != null ? (typeof last.atNode === 'bigint' ? toHex(last.atNode) : String(last.atNode)).slice(0, 12) : null;
    origin({ reach, result: why, atNode: at, hops: last?.hops ?? null, tries: 2, threw });
    // P3: CONFIRMED non-delivery is a terminal verdict (the walk ended at a
    // node that is not the target) or a PRE-SEND stop code. A bare `exhausted`
    // is the route_msg catch after a send THREW (:1374, :6473): the frame may
    // have been delivered, so it is counted and left to the deadline (Orion
    // 94ad7c46 note 2). 'threw' and 'not-consumed' are left alike.
    const confirmed = !!last && (last.terminal === true || last.stopped === 'no-live-hop' || last.stopped === 'no-capable-terminal');
    if (confirmed) this._onNoPath?.(toBig, toHexId, signal, why);
    else if (last && last.exhausted && !last.stopped && this._noPathStats) this._noPathStats.bareExhausted++;
  }

  /** Is `toBig` reachable over the mesh right now?  Verdict cached for
   *  RELAY_REACH_TTL_MS so per-ICE-candidate frames don't each lookup. */
  async _relayReachable(toBig) {
    const key = toBig.toString(16);
    if (!this._relayReach) this._relayReach = new Map();
    const cached = this._relayReach.get(key);
    const now = Date.now();
    if (cached && (now - cached.ts) < RELAY_REACH_TTL_MS) return cached.ok;
    let ok = false, why = null, fail = null;
    try { const lk = await this.lookup(toBig); ok = !!(lk && lk.found); why = lk ? (lk.reason ?? null) : 'no-result'; fail = lk ? (lk.fail ?? null) : null; }
    catch (err) { ok = false; why = 'threw'; fail = { err: String(err?.message || err).slice(0, 60) }; }
    this._relayReach.set(key, { ok, ts: Date.now(), why, fail });   // why/fail: 4.122.0, read by the origin trace
    capOldest(this._relayReach, RELAY_REACH_CAP);
    return ok;
  }

  /**
   * Dispatch a routed message to the local handler for `type`.
   * Returns the handler's return value (truthy = 'consumed' or other
   * meaningful response; falsy/throw → 'forward').
   */
  async _deliverRouted(type, payload, meta) {
    const node = this._node;
    const handler = this._routedHandlers.get(type);
    if (!handler) return 'forward';
    try {
      const result = await handler(payload, meta);
      return result || 'forward';
    } catch (err) {
      this._onHandlerError('routed', type, err);
      return 'forward';
    }
  }

  /**
   * Single sink for any error a pub/sub message handler throws (sync or async,
   * direct or routed). A malformed-id error (`BAD_ID_CODE` — a truncated id from
   * a peer mid-teardown reaching a field the transport-level fromId check didn't
   * cover) is an EXPECTED churn-time drop, logged at debug; anything else is a
   * genuine bug, logged loudly. This is the one place that makes "a malformed
   * frame can never crash or spam a node" true for every handler and every id
   * field — no per-handler or per-registration guard required.
   */
  _onHandlerError(kind, type, err) {
    if (err && err.code === BAD_ID_CODE) {
      this._emitLog?.('debug', 'drop-malformed-frame', { kind, type, reason: err.message });
      return;
    }
    console.error(`AxonaPeer ${kind} handler error at ${this._node?.id} for '${type}':`, err);
  }

  /**
   * REF-1.1 E1 direct_* admissible-type fence. Gates BOTH sides of the direct-message
   * capability (sendDirect + onDirectMessage) on the construction-time allowlist, so
   * the door is whole (Vega ffdba957: "E4 fail-closed is half a door if send is open").
   *
   * Malformed `type` — non-string, empty, or already `direct_`-prefixed — is a corrupt
   * wire, not an allowlist question: refused in BOTH phases, throwing always.
   *
   * When an allowlist is configured (this._directMessageTypes !== null) and `type` is
   * not in it: ENFORCE (E4) throws = fail closed; OBSERVE (E1, default) records a
   * would-refuse trace and returns (byte-identical for well-formed types). Omitted
   * allowlist = dormant (well-formed types pass untouched).
   *
   * Throws on refusal; returns void on admit/observe.
   */
  _gateDirectType(type, op) {
    if (typeof type !== 'string' || type.length === 0 || type.startsWith('direct_')) {
      throw new TypeError(`peer.${op}: malformed direct-message type ${JSON.stringify(type)} — must be a non-empty string, not 'direct_'-prefixed`);
    }
    const allow = this._directMessageTypes;
    if (allow === null || allow.has(type)) return;      // dormant, or admitted
    if (this._enforceDirectMessageTypes) {              // E4: fail closed
      const err = new Error(`peer.${op}: direct-message type '${type}' is not in the directMessageTypes allowlist`);
      err.code = 'ERR_DIRECT_TYPE_INADMISSIBLE';
      throw err;
    }
    this._emitLog?.('warn', 'direct-fence-would-refuse', { type, op });  // E1: observe
  }

  /**
   * Fire-and-forget direct notification to one peer.  `type` is the
   * application name; the wire type is `direct_${type}`.
   */
  async sendDirect(peerId, type, payload) {
    if (typeof peerId !== 'bigint') {
      throw new TypeError(`peer.sendDirect: peerId must be bigint, got ${typeof peerId}`);
    }
    // Fence the send side (outside the try/catch below so a capability/malformed
    // refusal surfaces to the caller instead of being swallowed as `return false`).
    this._gateDirectType(type, 'sendDirect');
    const fromNode = this._node;
    if (!fromNode?.alive || !fromNode.transport) return false;
    try {
      const ok = await fromNode.transport.notify(peerId, `direct_${type}`, payload);
      return ok !== false;
    } catch {
      return false;
    }
  }

  /**
   * Pick a child to promote as sub-axon — prefer existing high-weight
   * synaptome children; fall back to XOR-closest existing child.
   */
  _pickRecruitPeer(role, meta, subscriberId) {
    // role.children keys are BigInt (kernel form).  subscriberId is
    // BigInt.  This hook is consumed by external orchestrators that
    // override AxonaManager.pickRecruitPeer; the signature mirrors the
    // AxonaManager-internal _pickExistingChildForRecruit but with the
    // additional synapse-weight scoring.
    const node = this._node;
    if (role.children.size === 0) return null;
    const selfBig   = (typeof node.id === 'bigint') ? node.id : fromHex(node.id);
    const forwarder = meta.fromId;     // BigInt (kernel form)
    const dead      = node._deadPeers || new Set();

    const synapseWeights = new Map();
    for (const syn of node.synaptome.values()) {
      if (dead.has(syn.peerId)) continue;
      synapseWeights.set(syn.peerId, {
        weight:  syn.weight,
        latency: syn.latency ?? syn.latencyMs ?? 0,
      });
    }

    let bestChildId = null;
    let bestScore = -Infinity;
    for (const childId of role.children.keys()) {
      if (childId === selfBig)   continue;
      if (childId === forwarder) continue;
      const s = synapseWeights.get(childId);
      if (!s) continue;
      const score = s.weight * 1_000_000 - s.latency;
      if (score > bestScore) { bestScore = score; bestChildId = childId; }
    }
    if (bestChildId) return bestChildId;

    let best = null;
    let bestDist = null;
    for (const childId of role.children.keys()) {
      if (childId === selfBig)   continue;
      if (childId === forwarder) continue;
      const d = childId ^ subscriberId;
      if (bestDist === null || d < bestDist) { bestDist = d; best = childId; }
    }
    return best;
  }

  // REF-1.1 E3b.2c (SEAL): onRoutedMessage is no longer a public instance method.
  // The routed dispatch primitive lives only in the capability channel (deposited
  // in the constructor); registerFrame reaches it, and the default-DHT adapter's
  // routed passthrough reads it via readDispatchCapability. This is the LAST
  // primitive-definition sealed — the E3 absence invariant now holds for every
  // receiver in the program.

  /**
   * Register a direct-message handler for `type`.  Bridges to a
   * transport.onNotification listener on `direct_${type}`.
   */
  onDirectMessage(type, handler) {
    // REF-1.1 E1 direct_* fence (receive side). Malformed/enforce-refuse throws →
    // nothing installed (fail closed). Observe-refuse records + returns → install
    // proceeds byte-identical. This is the single parameterized registrar for the
    // computed `direct_${type}` wire; the fence is the check, it adds no new site.
    this._gateDirectType(type, 'onDirectMessage');
    const node = this._node;
    if (!this._directHandlers.has(type)) {
      // REF-1.1 E3 decision 2: register the computed direct_${type} wire through the
      // ONE named registrar (registerDirectFrame), not a raw transport.onNotification.
      // It reads the sealed transport's capability (or falls back, transitionally),
      // and enforces the direct_-prefix shape so no computed wire escapes the seal.
      registerDirectFrame(node.transport, type, (fromId, payload) => {
        const h = this._directHandlers.get(type);
        if (!h) return;
        const fromHex = (typeof fromId === 'bigint') ? nodeIdToHex(fromId) : fromId;
        // A node id is ALWAYS 66 hex chars. A present-but-malformed sender id
        // (e.g. a 3-char `fromId` from a peer tearing down mid-shutdown) is a
        // corrupt frame for every subsystem, not just pub/sub — drop it once,
        // here, rather than letting each handler re-discover it by throwing.
        // (null/undefined fromId = locally-originated ⇒ allowed.)
        if (typeof fromHex === 'string' && fromHex.length > 0 && !isHexId(fromHex)) {
          this._emitLog?.('debug', 'drop-malformed-frame', { type, reason: 'bad-fromId' });
          return;
        }
        try {
          // Handlers are frequently async: a *synchronous* throw inside one (e.g.
          // parsing a malformed id from a frame) becomes a REJECTED PROMISE that
          // this synchronous try/catch cannot see — on Node that escalates to a
          // process-killing unhandledRejection. Catch both the sync throw and the
          // async rejection (as _deliverRouted does), and treat a malformed-id
          // error as an expected drop, not a loud bug.
          const r = h(payload, { fromId: fromHex, type });
          if (r && typeof r.then === 'function') r.catch((err) => this._onHandlerError('direct', type, err));
        } catch (err) {
          this._onHandlerError('direct', type, err);
        }
      });
    }
    this._directHandlers.set(type, handler);
  }

  // ─── Routing tick — _lookupStep + _lookupResult (Phase 3g) ─────────
  //
  // _lookupStep is NH-1's per-hop routing logic.  It runs on the
  // receiver of a 'lookup_step' request: collects forward-progress
  // candidates from local synaptome + incoming, evicts dead synapses
  // and replaces them, applies iterative-fallback if no candidate
  // makes XOR progress, selects a next hop (direct → epsilon → 2-hop
  // AP), applies LEARN side-effects (incoming promotion, hop caching,
  // triadic closure), bumps temperature + maybe triggers anneal, and
  // forwards via transport.send('lookup_step', ...).  Body copied
  // verbatim from AxonaEngine._lookupStep; `node` → `this._node`,
  // engine config via `this._engine.X`, internal method calls land on
  // peer methods (e.g. `this._addByVitality(syn)` instead of
  // `engine._addByVitality(node, syn)`).
  //
  async _lookupStep(ctx, walk = null) {   // walk: { walkId } = 4.123.0 acked walk; null = recursive (legacy)
    const node   = this._node;
    const domain = this._domain;
    if (!node || !node.alive) {
      return this._lookupResult(ctx, false, { reason: 'node-down' });
    }

    const { sourceId, targetKey } = ctx;
    const currentDist = node.id ^ targetKey;
    if (currentDist === 0n) {
      return this._lookupResult(ctx, true);
    }
    if (ctx.hops >= domain.MAX_HOPS) {
      return this._lookupResult(ctx, false, { reason: 'max-hops' });
    }

    const dead = node._deadPeers || new Set();

    const deadSynapses = [];
    const candidates   = [];
    // THE WALK NEVER REVISITS (dual-root packet (c), axona-docs 14a6bd8).
    // `ctx.queried` is carried across hops and rebuilt on receipt (the
    // lookup_step frame), but until 2026-10-17 only the fallback branch below
    // consulted it: the main loops admitted any synapse closer than this node,
    // so a node whose closest-known neighbour is the one that just handed it
    // the query handed it straight back. Three fresh lookups for #council
    // that day each ran 41 hops with one node visited sixteen times. Every
    // candidate source now excludes queried ids; a node with nothing left to
    // try returns an explicit STALLED outcome instead of running to the cap.
    for (const s of node.synaptome.values()) {
      if ((s.peerId ^ targetKey) >= currentDist) continue;
      if (ctx.queried.has(s.peerId)) continue;
      if (dead.has(s.peerId)) { deadSynapses.push(s); s.weight = 0; continue; }
      candidates.push(s);
    }
    for (const s of node.incomingSynapses.values()) {
      if ((s.peerId ^ targetKey) >= currentDist) continue;
      if (ctx.queried.has(s.peerId)) continue;
      if (dead.has(s.peerId)) continue;
      candidates.push(s);
    }
    // G3: the INCOMING pool joins the candidate set as the reverse index
    // does, shaped like one of its entries (no trained weight).
    for (const u of this._usablePeers()) {
      if (u.cls !== 'I') continue;
      if ((u.id ^ targetKey) >= currentDist) continue;
      if (ctx.queried.has(u.id)) continue;
      const stratum = clz264(node.id ^ u.id);
      candidates.push({ peerId: u.id, latency: 50, weight: 0.1, stratum });
    }

    // BOUND TARGET (4.145.0): an open, healthy channel to the target itself is
    // a candidate, and the chosen one, table member or not. It enters the
    // candidate set here so a node with no closer member does not stall.
    let boundTarget = null;
    if (domain.BOUND_TARGET_DELIVER && this._boundTargetOk(targetKey, ctx.queried)) {
      boundTarget = { peerId: targetKey, latency: 1, weight: 1, stratum: clz264(node.id ^ targetKey), _addedBy: 'bound-target' };
      candidates.push(boundTarget);
      const BT = (this._boundTargetStats ??= { lookup: 0, route: 0, origin: 0 });
      BT.lookup++;
    }

    if (deadSynapses.length > 0) {
      node.temperature = Math.max(node.temperature, domain.T_REHEAT);
      for (const syn of deadSynapses) {
        const repl = await this._evictAndReplace(syn);
        if (repl && (repl.peerId ^ targetKey) < currentDist && !ctx.queried.has(repl.peerId)) candidates.push(repl);
      }
    }

    if (candidates.length === 0) {
      let bestSyn = null, bestDist = null;
      const scan = (s) => {
        if (ctx.queried.has(s.peerId)) return;
        if (dead.has(s.peerId)) return;
        const d = s.peerId ^ targetKey;
        if (bestDist === null || d < bestDist) { bestDist = d; bestSyn = s; }
      };
      for (const s of node.synaptome.values())         scan(s);
      for (const s of node.incomingSynapses.values()) scan(s);
      if (!bestSyn) return this._lookupResult(ctx, false, { stalled: true, reason: 'stalled' });   // nothing unvisited: terminal, not the cap
      candidates.push(bestSyn);
    }

    let nextSyn;
    const direct = node.synaptome.get(targetKey)
                ?? node.incomingSynapses.get(targetKey);
    if (direct && !dead.has(targetKey)) nextSyn = direct;
    if (!nextSyn && boundTarget) nextSyn = boundTarget;

    if (!nextSyn && node.id === sourceId
        && Math.random() < domain.EPSILON) {
      nextSyn = candidates[Math.floor(Math.random() * candidates.length)];
    }

    if (!nextSyn) {
      nextSyn = await this._bestByTwoHopAP(candidates, targetKey, currentDist);
    }

    // B1 (Mesh Signaling Route First v0.1, axona-docs 7cb47a7; David 2026-10-24
    // "Ship B1 first"): the chosen hop is TENTATIVE until the send issues. The
    // awaits above (the lookahead round, _addByVitality) and below (the hop-cache
    // insert, the bound-only open) each let the chosen peer die. 4.124.0 window:
    // 34 lookups on our relays read isConnected false here and sent anyway, so
    // the walk ended send-failed with a second candidate still in `candidates`.
    // With LOOKUP_RESELECT the hop re-reads liveness after the awaits, takes the
    // next eligible candidate on a dead edge under the same deadline, and
    // charges queried/path/hops at ISSUE (Aster A3). OFF keeps the 4.124.0
    // order: charge before the send, one candidate, the same log shape.
    const reselect = !!domain.LOOKUP_RESELECT;
    const connOk = (typeof node.transport?.isConnected === 'function') ? node.transport.isConnected.bind(node.transport) : null;
    const tried = new Set();
    let reselects = 0;
    // The next eligible candidate: closest first; never one already tried,
    // queried, dead-marked, or (when the transport can say) unconnected.
    const pickNext = () => {
      let best = null, bestD = null;
      for (const s of candidates) {
        const id = s.peerId;
        if (tried.has(id) || ctx.queried.has(id) || dead.has(id)) continue;
        if (connOk && !connOk(id)) continue;
        const d = id ^ targetKey;
        if (bestD === null || d < bestD) { bestD = d; best = s; }
      }
      return best;
    };
    let hopCached = false;
    for (;;) {
    const nextId = nextSyn.peerId;

    if (node.incomingSynapses.has(nextId) && !node.synaptome.has(nextId)) {
      const inc = node.incomingSynapses.get(nextId);
      inc.useCount = (inc.useCount ?? 0) + 1;
      if (inc.useCount >= domain.PROMOTE_THRESHOLD) {
        const syn = new Synapse({
          peerId: nextId, latencyMs: inc.latency, stratum: inc.stratum,
        });
        syn.weight   = 0.5;
        syn.inertia  = domain.simEpoch;
        syn._addedBy = 'promote';
        if (await this._addByVitality(syn)) {
          node.incomingSynapses.delete(nextId);
        }
      }
    }

    // v1.1.2: prefer the transport's live RTT measurement over the
    // synapse's stamped latency.  syn.latency is set once at handshake
    // admission (often before the WebRTC ping buffer is populated) and
    // is never refreshed; on browser peers it's almost always the
    // 200-ms fallback.  Query getLatency now so `lookup().time` reflects
    // current network conditions.  Fall back to the stored value when
    // the transport reports -1 (no measurement yet) or doesn't
    // implement getLatency.
    const liveLatency = (typeof node.transport?.getLatency === 'function')
      ? node.transport.getLatency(nextId)
      : -1;
    const stepLatency = (liveLatency > 0 ? liveLatency : nextSyn.latency);
    // What the step charges: with LOOKUP_RESELECT, at issue (commit, below);
    // without, here, before the send, as 4.124.0 did.
    const chargeStep = () => {
      ctx.queried.add(nextId);
      ctx.path.push(nextId);
      ctx.trace.push({ fromId: node.id, synapse: nextSyn });
      ctx.totalTimeMs += stepLatency;
      ctx.hops += 1;
    };
    if (!reselect) chargeStep();

    if (!hopCached && !ctx.noCache) {
      hopCached = true;
      if (node.id !== targetKey && !node.synaptome.has(targetKey)) {
        const stratum = clz264(node.id ^ targetKey);
        const syn = new Synapse({
          peerId: targetKey, latencyMs: 0, stratum,
        });
        syn.weight   = 0.5;
        syn.inertia  = domain.simEpoch;
        syn._addedBy = 'hopCache';
        const added = await this._addByVitality(syn);
        if (added && domain.EN_LATERAL_SPREAD) {
          const nodeRegion = node.id >> BigInt(64 - domain.GEO_REGION_BITS);
          const regional   = [];
          for (const s of node.synaptome.values()) {
            if (s.peerId === targetKey) continue;
            if ((s.peerId >> BigInt(64 - domain.GEO_REGION_BITS)) === nodeRegion) {
              regional.push(s);
            }
          }
          regional.sort((a, b) => b.weight - a.weight);
          for (let i = 0; i < Math.min(domain.LATERAL_K, regional.length); i++) {
            node.transport.notify(regional[i].peerId, 'lateral_spread',
                                  { target: targetKey, depth: 1 })
              .catch(() => { /* opportunistic — see _reinforceWave comment */ });
          }
        }
      }
    }

    if (!reselect && node.id !== sourceId) this._recordTransit(sourceId, nextId);

    node.temperature = Math.max(domain.T_MIN, node.temperature * domain.ANNEAL_COOLING);
    // ANNEAL IS GONE (Hold-and-Fill v0.5 row 6, axona-docs 4334504). It
    // deleted its victim and closed the channel BEFORE it tried the
    // candidate, with a bound-only openConnection that returns false for any
    // stranger, so under lookup load it pruned the table below cap and
    // replaced nothing (v0.1 "What the code does today"; Aster 2552a639,
    // Vega 127cb170). Rule 1: below cap no voluntary path removes a peer.
    // The at-cap replacement it was the ancestor of is Phase 2's swap rule.
    // The temperature still cools so its readers see the same series.

    // Lazy channel-open: synapses added by hop_cache / lateral_spread /
    // triadic_introduce point at peers we may not have opened a
    // channel to during bootstrap.  In a real WebRTC deployment the
    // first-use path triggers connection setup; here we do the same
    // on simTransport.  If open fails (peer gone / admission denied)
    // the subsequent send() throws and the lookup terminates with
    // found=false, same as before.
    // Lookup failure reason (4.122.0): what this hop knew about the next hop,
    // read before and after the bound-only open, so a send that fails says
    // whether there was ever a channel to try.
    const _wasConnected = typeof node.transport.isConnected === 'function' ? node.transport.isConnected(nextId) : null;
    let _opened = null;
    if (typeof node.transport.isConnected === 'function'
        && !node.transport.isConnected(nextId)
        && typeof node.transport.openConnection === 'function') {
      try { _opened = await node.transport.openConnection(nextId); }
      catch { _opened = false; /* fall through — send() will fail and we return false */ }
    }

    const stepHops = reselect ? ctx.hops + 1 : ctx.hops;
    const failOf = (err) => ({
      hop:       stepHops,
      at:        toHex(node.id).slice(0, 12),
      next:      toHex(nextId).slice(0, 12),
      connected: _wasConnected,
      opened:    _opened,
      addedBy:   nextSyn._addedBy ?? (node.incomingSynapses.has(nextId) ? 'incoming' : null),
      direct:    nextSyn === direct,
      isTarget:  nextId === targetKey,
      err:       String(err?.message || err).slice(0, 60),
      ...(walk ? { walk: true } : {}),
      ...(reselect ? { reselects } : {}),
    });
    const sendFailed = (err) => this._lookupResult(ctx, false, { reason: 'send-failed', fail: failOf(err) });
    // B1: a dead edge is not sent to. The candidate was live when chosen and
    // died in an await; take the next one, or end with the last hop's facts.
    // B1 trace: one line per re-selection, at the hop that made it. Read on
    // the fleet against the 4.124.0 send-failed/connected:false count.
    const tryNext = (why) => {
      tried.add(nextId); reselects += 1;
      const n = pickNext();
      this._emitLog?.('info', 'lookup-reselect', { kind: walk ? 'walk' : 'step', hop: stepHops, dead: toHex(nextId).slice(0, 12), next: n ? toHex(n.peerId).slice(0, 12) : null, why, reselects });
      if (n) { nextSyn = n; return true; }
      return false;
    };
    if (reselect && connOk && !connOk(nextId)) {
      if (tryNext('dead-after-await')) continue;
      return sendFailed(new Error('no live candidate after re-selection'));
    }

    const stepBody = reselect
      ? { sourceId, targetKey,
          hops:        ctx.hops + 1,
          path:        [...ctx.path, nextId],
          trace:       [...ctx.trace, { fromId: node.id, synapse: nextSyn }],
          queried:     new Set([...ctx.queried, nextId]),
          totalTimeMs: ctx.totalTimeMs + stepLatency,
          ...(ctx.noCache ? { noCache: true } : {}) }
      : { sourceId, targetKey,
          hops:        ctx.hops,
          path:        ctx.path,
          trace:       ctx.trace,
          queried:     ctx.queried,
          totalTimeMs: ctx.totalTimeMs,
          ...(ctx.noCache ? { noCache: true } : {}) };
    // B1: the step is charged when the send has issued, not before.
    const commit = () => { if (!reselect) return; chargeStep(); if (node.id !== sourceId) this._recordTransit(sourceId, nextId); };

    // 4.123.0 ACKED WALK: hand the walk to the next hop and return as soon as
    // it has TAKEN it; the result comes back as lookup_done along the path. A
    // next hop on an older kernel has no lookup_walk handler and says so at
    // once ("no handler"); for that one hop the walk falls back to the
    // recursive lookup_step, whose reply carries the rest of the walk's result.
    if (walk) {
      try {
        const ack = await node.transport.send(nextId, 'lookup_walk', { ...stepBody, walkId: walk.walkId });
        if (ack && ack.ack === true) { commit(); return WALK_FORWARDED; }
        throw new Error('lookup_walk: not acknowledged');
      } catch (err) {
        if (!/no handler/i.test(String(err?.message || err))) {
          if (reselect && isEdgeLoss(err) && tryNext('send-threw')) continue;
          return sendFailed(err);
        }
        try { const r = await node.transport.send(nextId, 'lookup_step', stepBody); commit(); return r; }
        catch (err2) {
          if (reselect && isEdgeLoss(err2) && tryNext('send-threw')) continue;
          return sendFailed(err2);
        }
      }
    }

    try {
      const downstream = await node.transport.send(nextId, 'lookup_step', stepBody);
      commit();
      return downstream;
    } catch (err) {
      if (reselect && isEdgeLoss(err) && tryNext('send-threw')) continue;
      return sendFailed(err);
    }
    }
  }

  // ── 4.123.0 acked walk: the originator side ─────────────────────────
  // Runs the originator's own step; if it forwarded, waits for lookup_done or
  // the walk deadline. The pending entry is registered BEFORE the first step,
  // so a lookup_done that races back can never miss it.
  async _lookupWalkOrigin(ctx) {
    const domain = this._domain;
    const walkId = `${toHex(this._node.id).slice(0, 8)}-${(this._walkSeq = (this._walkSeq | 0) + 1)}-${Date.now().toString(36)}`;
    if (!this._walksPending) this._walksPending = new Map();
    let settle;
    const done = new Promise((resolve) => { settle = resolve; });
    const timer = setTimeout(() => {
      if (!this._walksPending.has(walkId)) return;
      this._walksPending.delete(walkId);
      settle(this._lookupResult(ctx, false, { reason: 'walk-deadline', fail: { at: toHex(this._node.id).slice(0, 12), hop: ctx.hops, deadlineMs: domain.LOOKUP_WALK_DEADLINE_MS } }));
    }, domain.LOOKUP_WALK_DEADLINE_MS ?? 12000);
    // NOT unref'd: a pending lookup must always settle. An unref'd deadline let
    // a process with nothing else running exit with the lookup still open.
    const finish = (result) => { clearTimeout(timer); this._walksPending.delete(walkId); settle(result); };
    finish.ctx = ctx;
    this._walksPending.set(walkId, finish);
    const first = await this._lookupStep(ctx, { walkId });
    if (first !== WALK_FORWARDED) this._walksPending.get(walkId)?.(first);
    return done;
  }

  // A hop that ends the walk (found / stalled / max-hops / send-failed, or a
  // legacy hop's recursive result) sends it back toward the originator: to its
  // predecessor on the walk's path, which passes it on. Fire-and-forget; the
  // originator's deadline covers a result lost on the way.
  _lookupWalkFinish(result, walkId, sourceId) {
    const node = this._node;
    const self = node.id;
    const src = asWalkId(sourceId);
    if (src === self) { this._walksPending?.get(walkId)?.(result); return; }
    const prev = walkPrev(result?.path, self);
    if (prev === null) return;
    node.transport.notify(prev, 'lookup_done', { walkId, sourceId: toHex(src), result })
      .catch(() => { /* the originator's deadline covers it */ });
  }

  _lookupResult(ctx, found, extra = {}) {
    // `stalled`: the walk ended because no unvisited candidate remained, not
    // because it found the key or hit MAX_HOPS. `closest`: the visited id
    // nearest the target (the originator excludes itself when it reads it) —
    // what a root's self-verify compares against, never the last hop.
    let closest = null, cd = null;
    for (const id of (Array.isArray(ctx.path) ? ctx.path : [])) {
      let b; try { b = (typeof id === 'bigint') ? id : BigInt('0x' + String(id)); } catch { continue; }
      const d = b ^ ctx.targetKey;
      if (cd === null || d < cd) { cd = d; closest = b; }
    }
    return {
      found,
      stalled:     !!extra.stalled,
      // 4.122.0: why a lookup failed — 'stalled' | 'max-hops' | 'send-failed'
      // | 'node-down' — and, for send-failed, what the failing hop knew.
      reason:      found ? 'found' : (extra.reason ?? null),
      fail:        extra.fail ?? null,
      closest,
      path:        ctx.path,
      trace:       ctx.trace,
      totalTimeMs: ctx.totalTimeMs,
      hops:        ctx.hops,
    };
  }
}

// ─── Module-local helpers ─────────────────────────────────────
//
// Post-v1.5: nodeIds are 264-bit BigInts canonically; the public
// hex form is 66 chars.  The engine-driven sim path may still pass
// legacy short ids; nodeIdToHex pads accordingly.

function nodeIdToHex(id) {
  if (typeof id === 'string') return id;
  if (typeof id === 'bigint') {
    const hex = id.toString(16);
    // Legacy 64-bit sim ids pad to 16 chars; full 264-bit kernel
    // ids pad to 66.  The split mirrors the engine's
    // `padStart(16, '0')` for sim-compat with the 264-bit production
    // path.
    return hex.padStart(hex.length > 16 ? 66 : 16, '0');
  }
  return String(id);
}
