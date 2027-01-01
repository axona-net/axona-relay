// =====================================================================
// AxonaManager.js — Axona pub/sub: the routing-only axonic tree.
//
// Design: axona-docs/architecture/Pubsub-Axon-Tree-v0.1.md
//
// CLEAN BREAK (kernel v3.15.0). Routing-only pub/sub. The one rule:
//
//     Axona pub/sub uses ONLY DHT message routing. There are no direct
//     connections. Every interaction is a routed message delivered, hop by
//     hop, to the single live node closest to a 264-bit target.
//
// A message published to a topic is ROUTED toward the topic id; the closest
// live node is the (emergent, never-elected) ROOT. The root assigns a single
// monotonic timestamp — the serialization point that gives the topic a total
// order — caches it, and fans it out to its subscribers by routing a deliver
// to each. Subscribers renew toward the topic id every minute; that renewal
// is at once the keepalive, the failure detector, the self-heal, and (with a
// `since` hint) the gap-recovery. A subscriber carries an ordered `via`
// waypoint list (its `upstream`) so it is pinned to its relay yet always falls
// back to the topic id if that waypoint is gone.
//
// PHASE 2 — THE TREE. When a relay exceeds MAX_DIRECT subscribers it delegates:
// it promotes one of its subscribers to a child relay and hands it a batch of
// the others. A child relay subscribes UP toward the topic id (pinned by its
// parent via), caches the feed, and re-fans each message DOWN to its own
// subscribers exactly once. Delegated subscribers receive their deliveries
// from the child, so they repin to it and renew toward it — the tree is stable
// — but a dead waypoint always falls through to the topic id and re-seats, so
// the tree is self-healing and re-roots if the root itself dies.
//
// (Implementation choice: a relay promotes one of its own SUBSCRIBERS — a
// known-alive participant it can already route to — as the child. The design's
// "one of its connections" is satisfied without the manager needing a
// synaptome/neighbour list; routing reaches the chosen node regardless.)
//
// PHASE 3 — DURABILITY. A SUBSCRIBE advertises the sender's cache high-water; a
// relay/root that is BEHIND a reattaching subscriber pulls its stamped history
// UP (PULLUP → REPLAYUP) and adopts it without re-stamping, advancing lastTs so
// new publishes continue monotonically above it. This carries the topic's recent
// history across abrupt root death (a fresh empty root recovers it from any
// surviving cache-bearing relay) and across graceful migration.
//
// The side functions (kill/unpub/touch/pull/metrics/host) remain thin —
// markers TODO(Phase 4). GONE for good: sendDirect, findKClosest, K-closest
// fan-out, root sets, the old recruit/adopt/promote/dissolve + msgsync/kill-sync.
// =====================================================================

import { RootClaim, roleNature, makeMergeState } from './rootClaim.js';
import { idHex, idBig, lc, isHexId, pendingKey } from './ids.js';
import { dispatchVerdict, dispatchAttributedTo } from './dispatch.js';
import { RoleScopedDurability } from './durability.js';
import { T, RENEW_MS, RENEW_FAST_MS, DROP_MS, ROOT_REPLICAS, CACHE_MAX,
         CACHE_BYTES, MAX_DIRECT, MAX_VIA, VIA_HOP_BUDGET, BEACON_MS,
         BEACON_FANOUT, BEACON_LAYERS, PENDING_PUB_TTL_MS, COLD_BURST_TRIES, HOLD_FIRST_MS, HOLD_REPEAT_MS,
         COLD_BURST_INTERVAL_MS, COLD_BURST_SLOW_TRIES,
         COLD_BURST_SLOW_INTERVAL_MS, COLD_PEER_THRESHOLD,
         FIRST_PUBLISH_RESEND_MS, METRICS_LEASE_MS, METRICS_PUB_MS,
         METRICS_COALESCE_MS,
         MAX_ROLES, ROLE_GRACE_MS, ROLE_ADMIT_PER_TICK,
         HELLO_DEADLINE_MS, SATURATION_PRESSURE, ROOT_REPLICATE_FULL_MS,
         TICK_LAG_WINDOW, OBLIGATIONS, ROUTE_FAIL_TRACK_MAX,
         ROLE_IDLE_TTL_MS, ROLE_EMPTY_GRACE_MS, MESH_REWARM_COOLDOWN_MS, MESH_REWARM_BACKOFF_MAX_MS,
         MERGE_CAPABLE_DEFAULT,
         TOPIC_LIFETIME_DEFAULT, CHILD_MIN_READERS, CHILD_STEP_DOWN_MS, CHILD_MIN_STAY_MS, CHILD_COOLDOWN_MS } from './constants.js';
import { topicStoreMethods }   from './topicStore.js';
import { rootElectionMethods } from './rootElection.js';
import { repairPlaneMethods }  from './repairPlane.js';
import { wireHandlersMethods }  from './wireHandlers.js';
import { syncEngineMethods }    from './syncEngine.js';
import { writeFlightMethods }   from './writeFlight.js';
import { tombstoneAuthWiringMethods, makeTombstoneAuthority } from './tombstoneAuthWiring.js';
import { mergeMachineMethods }  from './mergeMachine.js';
import { topicLifetimeMethods } from './topicLifetime.js';
import { successorGateMethods } from './successorGate.js';
import { holderProbeMethods } from './holderProbe.js';
import { handoffBindingMethods } from './handoffBinding.js';
import { standingLeaseMethods } from './standingLease.js';
import { regionRolesMethods } from './regionRoles.js';
import buildBoundary1Registry from './boundary1Registry.js';
// Return routes (Closer-Born v0.6): breadcrumb lifetime, map bound, path ids kept.
const RETURN_ROUTE_TTL_MS = 60_000, RETURN_ROUTE_CAP = 256, RETURN_RPATH_MAX = 16;
// Root-forward return bound (4.157.0, see _rootFwdTag): how long a forward's
// return nonce is honoured (a STRICT acceptance deadline, checked on match as
// well as pruned on allocation), and how many may be outstanding.
export const ROOT_FWD_MS = 2_000;
const ROOT_FWD_MAX = 4_096;
const rootFwdNonce = () => {
  const b = new Uint8Array(8); globalThis.crypto.getRandomValues(b);
  return Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
};
import { shadowEnabled } from '../registry/index.js';
import { envNum, envStr } from '../utils/env.js';

// Constants, wire types, and the region-lock switch live in constants.js
// (refactor Phase 2); the caps and region-lock functions are re-exported here
// unchanged — AxonaPeer, std/chunk, and src/index.js import them from this
// module as the stable surface.
export { MAX_PUBLISH_BYTES, MAX_RELIABLE_PUBLISH_BYTES } from './constants.js';



// Role shape (makeRole) lives in rootClaim.js — the role's `isRoot` field is
// the state-machine's state, and EVERY flip of it goes through RootClaim.

export class AxonaManager {
  /**
   * @param {object} o
   * @param {object} o.dht  adapter: { getSelfId(), routeMessage(target,type,payload,opts?),
   *                         onRoutedMessage(type, handler) }. sendDirect/findKClosest unused.
   */
  constructor({
    dht,
    now = () => Date.now(),
    emitLog = null,
    renewMs = RENEW_MS,            // adaptive renewal CEILING (stable state)
    renewFastMs = RENEW_FAST_MS,   // adaptive renewal FLOOR (post-subscribe / post-re-home)
    dropMs = DROP_MS,
    refreshIntervalMs = 5_000,     // tick — must be ≤ renewFastMs so fast renewal can fire
    replayCacheSize = CACHE_MAX,
    replayCacheBytes = CACHE_BYTES,
    maxDirect = MAX_DIRECT,
    beaconFanout = BEACON_FANOUT,  // K XOR-closest neighbors per beacon layer (root-announce reach)
    beaconLayers = BEACON_LAYERS,  // recursive forward depth (reach ≈ K + K² + … + K^layers)
    rootReplicas = ROOT_REPLICAS,  // singleton-root durability: # of nearest backup roots holding the full cache
    maxRoles = MAX_ROLES,          // axonic degree budget — the analogue of MAX_SYNAPTOME
    roleGraceMs = ROLE_GRACE_MS,   // refuse role MANAGEMENT this long after join (still transports)
    roleAdmitPerTick = ROLE_ADMIT_PER_TICK,  // paced admission: new roles per refresh tick
    neverRoot = false,             // HARD refusal: a bridge is a bridge (transport + introduction only)
    identity = null,               // node TRANSPORT identity {pubkey, sign} — signs D1 INGEST-ACK proofs
    tombstoneAuth = false,         // REF-1.1 S2.0c Phase 3: DEFAULT-OFF shadow wiring of the tombstone authorization core (observe-only; no behavior change)
    killProofs = null,             // 4.131.0: carry + retain the author's signed kill proof with every tombstone (DEFAULT-ON; null = env KILL_PROOFS, default 1)
    frameRegistry = false,         // REF-1.1 S2: DEFAULT-OFF Boundary-1 frame-contract registry (shadow-wraps the 19 routed handlers; observe-only; byte-identical flag-off)
    replicateDelta = null,         // 4.160.0 (David 2026-11-20): eager cohort replicate sends only messages newer than each replica's last credited push. DEFAULT OFF; null = env REPLICATE_DELTA
    regionRoles = null,            // David 2026-11-13: a role goes only to a node in the topic's region (regionRoles.js). DEFAULT ON since 4.165.0 (David 2026-12-08: "arm the rule in production and testnet"); regionRoles:false or REGION_ROLES=0 turns it off; null = env REGION_ROLES
    cutover = null,
    hintRefresh = null,            // Closer-Born v0.6 3d hint refresh (David 2026-11-03): DEFAULT OFF; null = env HINT_REFRESH
    replicaInherit = null,         // Closer-Born v0.6 3c (David 2026-11-03 "go ahead with 3c"): DEFAULT OFF; null = env REPLICA_INHERIT
    standingLease = null,          // Closer-Born v0.6 6c (David 2026-11-03 "go ahead with 6c"): DEFAULT OFF; null = env STANDING_LEASE
    handoffBinding = null,         // Closer-Born v0.6 Part 7 (David 2026-11-03 "go ahead with the handoff identity binding"): DEFAULT OFF; null = env HANDOFF_BINDING
    holderProbe = null,            // Closer-Born v0.6 3a (David 2026-11-03 "go ahead with 3a"): DEFAULT OFF; null = env HOLDER_PROBE
    successorGate = null,          // Closer-Born v0.6 6b (David 2026-11-03 "go ahead with 6b"): DEFAULT OFF; null = env SUCCESSOR_GATE
    processKind = null,            // 6b: 'service' (default) | 'app' (a tab, a seat whose host app quits); null = env PROCESS_KIND
    hostTag = null,                // 6b: opaque failure-domain tag the embedder names (<= 32 chars); null = env HOST_TAG, else none
    verifyWalk = null,             // Closer-Born v0.6 farther-reaching verify (David 2026-11-03): DEFAULT OFF; null = env VERIFY_WALK
    attachEcho = null,             // Closer-Born v0.6 3d (David 2026-11-03 "go ahead with 3d"): DEFAULT OFF; null = env ATTACH_ECHO
    returnRoute = null,            // Closer-Born v0.6 return routes (David 2026-11-03 "go ahead with the return routes"): DEFAULT OFF; null = env RETURN_ROUTE                // Closer-Born Relay Inherits the Root v0.4 Part 3e (David 2026-11-03 "go ahead with the cutover state machine"): DEFAULT OFF; null = env CUTOVER
    routeTypeTally = null,         // DIAGNOSTIC (David 2026-11-16 "build the per-type count"): DEFAULT OFF; env ROUTE_TYPE_TALLY=1. Counts this manager's routed sends and received frames BY TYPE. Changes no decision.
    announceNewOnly = null,        // 4.150.0 (David 2026-11-16 "build the announce-only-the-new-topic change"): DEFAULT ON since 4.177.0 (David 2026-12-28; env ANNOUNCE_NEW_ONLY=0 turns it off). A root claim announces THAT topic; the full list stays on the BEACON_MS timer.
    beaconChunk = null,            // 4.151.0 (David 2026-11-16 "chunk the timer's list and fix the beacon handler"): DEFAULT ON since 4.164.0 (env BEACON_CHUNK=0 turns it off). A beacon lists at most BEACON_TOPICS_MAX topics; a longer list goes out as several beacons.
    beaconVerdict = null,          // 4.151.0: DEFAULT OFF; env BEACON_VERDICT=1. The beacon handler reports 'consumed' at the node the beacon was addressed to, so a delivered beacon stops counting as a failed routed send.
    flightAddressGuard = null,     // 4.152.0: DEFAULT OFF; env FLIGHT_ADDRESS_GUARD=1. INGESTACK, RECEIPTPROBE and RECEIPTNACK are handled only at the node they are addressed to; a routed frame's handler also runs at its sender's own hop 0, where these three returned 'consumed' and the frame never left. 4.153.0, same switch: a receipt probe carries the flight's ack routing and is answered to the node that asked (the walk's origin), signed when the root holds the message.
    pubHintLive = null,            // 4.154.0: DEFAULT OFF; env PUB_HINT_LIVE=1. A publish is pinned to its root hint only when the hint is a fresh beacon's root or a peer with an open, healthy channel, and never to a node on hold. A pinned publish this node is subscribed to and does not see come back puts the hint on hold (2 min, 10 on repeat) and drops the cached guess; the retry goes to the bare topic id.
    steppedHold = null,            // 4.154.0: DEFAULT OFF; env STEPPED_HOLD=1. A root evicted for no receipt is tombstoned 2 minutes, 10 on a repeat, where it was 10 always.
    mergeCapable = null,           // dual-root reconciliation (axona-docs 14a6bd8): DEFAULT-ON since 4.118.0; null = env MERGE_CAPABLE, else MERGE_CAPABLE_DEFAULT
    topicLifetime = null,          // Topic Lifetime (axona-docs 11288d7): DEFAULT-ON since 4.118.0; null = env TOPIC_LIFETIME, else TOPIC_LIFETIME_DEFAULT
    ..._legacy   // accepted-and-ignored clean-break tunables (pickRelayPeer, rootSetSize, …)
  } = {}) {
    if (!dht || typeof dht.routeMessage !== 'function' || typeof dht.getSelfId !== 'function'
        || typeof dht.onRoutedMessage !== 'function') {
      throw new TypeError('AxonaManager: dht with routeMessage + getSelfId + onRoutedMessage required');
    }
    // CAPABILITY IS DECLARED AT CONSTRUCTION — once, loudly, or not at all.
    //
    // v4.58.0 first made a missing declaration a per-send 'violation'. That is
    // fail-closed but it is NOT the contract the council approved: an adapter
    // that never declares would emit one ERROR per message forever and still be
    // silently uncreditable — a log storm standing in for a build error. Aster,
    // council 2026-08-01: "not the once-loud declared-capability contract we
    // approved." A declaration missing at build time is a build failure.
    //
    // Turning this on required auditing all 82 test doubles, because the whole
    // hazard is that blanket-declaring `true` to silence a throw would convert
    // every send from a non-reporting double into a violation and mask the very
    // regressions those tests exist to catch — the "make the doubles pass"
    // mistake with the sign flipped. Audited per file by what routeMessage
    // actually RESOLVES: two report verdicts (one returns {consumed:true}, one
    // delegates to the real AxonaPeer.routeMessage) and declare true; every
    // other returns a push-count or undefined and declares false, which is the
    // honest answer and costs them nothing — a non-reporting adapter simply
    // never credits a replica and never unpins a waypoint.
    if (typeof dht.verdictsSupported !== 'boolean') {
      throw new TypeError(
        'AxonaManager: dht.verdictsSupported must be declared as a boolean.\n' +
        '  true  — routeMessage resolves a routing verdict ({consumed:boolean,…}).\n' +
        '  false — this adapter cannot report outcomes; it will never credit a\n' +
        '          replica and never unpin a waypoint, and that is honest.\n' +
        'Capability is DECLARED, never inferred from what the adapter happens to\n' +
        'return — inferring it let test doubles set a production durability\n' +
        'semantic. Do NOT declare true to silence this: if routeMessage does not\n' +
        'resolve a verdict, true turns every send into a contract violation.\n' +
        'See src/pubsub/dispatch.js.');
    }
    this.dht    = dht;
    this.nodeId = dht.getSelfId();          // bigint, 264-bit
    this._now   = now;

    // ── Axonic admission control (v4.46.0) ───────────────────────────────
    this._maxRoles         = maxRoles;
    this._roleGraceMs      = roleGraceMs;
    this._roleAdmitPerTick = roleAdmitPerTick;
    this._neverRoot        = !!neverRoot;
    // Node TRANSPORT identity {pubkey, sign} — the root signs D1 INGEST-ACK
    // proofs with it (Write-Flight Ack Routing). Absent on sim/test doubles that
    // never carry one; every signed path degrades to the 4.62.1 unsigned one-hop
    // ack, so the write path is correct with or without it.
    this._nodeIdentity     = (identity && typeof identity.sign === 'function' && identity.pubkey) ? identity : null;
    this._joinedAt         = now();     // grace runs from construction
    this._admitTickAt      = 0;         // window start for paced admission
    this._admitTickCount   = 0;         // roles admitted in the current window
    this._admitRefusals    = { bridge: 0, 'not-seated': 0, saturated: 0, paced: 0, floored: 0 };

    // ── Capacity telemetry (v4.47.0) — OBSERVED, never derived from the count ──
    this._tickAt      = 0;   // _now() at the START of the last refresh tick
    this._tickLagMs   = 0;   // observed: (gap between tick starts) - refreshIntervalMs, floored at 0
    this._tickDurMs   = 0;   // observed: how long the last tick body took to run
    this._tickStalls  = 0;   // ticks whose lag exceeded HELLO_DEADLINE_MS — i.e. long enough to be kicked
    // ROLLING lag window (v4.49.0). _tickLagMax is the max over the last
    // TICK_LAG_WINDOW ticks — the value helloPressure and therefore admission
    // read. It must be able to FALL; as an all-time mark it was a ratchet that
    // permanently saturated any node after one browser-tab suspension.
    this._tickLagRing = new Array(TICK_LAG_WINDOW).fill(0);
    this._tickLagIdx  = 0;
    this._tickLagMax  = 0;   // DERIVED: max(_tickLagRing) — recomputed each tick
    // Kept for diagnosis only, never for control: the worst lag ever observed.
    // Losing this on the window would have thrown away the evidence that made
    // the latch findable in the first place.
    this._tickLagPeak = 0;
    this._logSink = (typeof emitLog === 'function') ? emitLog : null;
    this._latTrace = (typeof process !== 'undefined' && process.env && process.env.LAT_TRACE === '1'); // per-stage latency trace (diagnostic, no-op off)
    // Synchronous terminal self-root verification (council-ratified fix, David
    // 2026-08-30). ROLLOUT GATE, default OFF → _onSub is byte-identical to today.
    // ON: before a SUB self-roots at a greedy terminal, an origin-independent
    // bounded lookup must prove local ownership or a strictly-closer reachable
    // node; on timeout/inconclusive it FAILS CLOSED (holds, renewal retries) and
    // never self-roots on a local minimum. Remove the gate once armed + validated.
    this._subTerminalVerify = (typeof process !== 'undefined' && process.env && process.env.SUB_TERMINAL_VERIFY === '1');

    // DURABILITY — the second state machine (Aster, council 2026-08-01). Kept in
    // its own module with its own vocabulary because the defect it replaces was
    // one flag carrying two facts: _deliverToApp confirmed the pending entry, so
    // observing DELIVERY discharged DURABILITY. Nothing on the delivery path can
    // reach 'verified' — there is deliberately no function here for it to call.
    // Per-Role durability (GH #26, council-unanimous): obligations live ON each
    // Role (role.durability); this facade routes mutations there, enforces the
    // node budget, and aggregates observationally. Lazy role closures — axonRoles
    // is initialized below and only read at call time.
    this._durability = new RoleScopedDurability({
      now,
      roles: () => (this.axonRoles ? this.axonRoles.values() : []),
      roleFor: (t) => this.axonRoles?.get(t) ?? null,
    });

    // REF-1.1 S2.0c Phase 3 — DEFAULT-OFF shadow wiring of the accepted tombstone
    // authorization core (src/pubsub/tombstoneAuth.js). When the flag is set, ONE
    // per-node TombstoneAuthority is built and the _ta* observers (mixed in below)
    // feed it the inbound body/kill/evict stream at the existing funnels WITHOUT
    // changing any behavior — the legacy tombstone path stays authoritative. Flag
    // OFF (default): this is null, every observer is a guarded no-op, and the node
    // is byte-identical to today. Enforcement (making this the source of truth) is
    // a SEPARATE gate that also needs the signed exp from the envelope flag day.
    this._tombAuthority = tombstoneAuth ? makeTombstoneAuthority() : null;
    // SIGNED-KILL PROOF CARRIAGE (4.131.0, David 2026-11-06 "build the proof
    // carriage"; Orion e862068e P1/P3, Aster d165d9ce). Independent of the shadow
    // authority above: a verified, bound proof is retained in the tombstone and
    // carried on every propagation path (fan-out, replay, replicate, handoff,
    // merge), so every holder knows the author's own kill (ts, seq) and decides a
    // republication exactly as the root that verified the kill. Off: proof-less
    // tombstones fail closed (4.130.0 behaviour at every non-root holder).
    this._killProofs = !!(killProofs ?? envNum('KILL_PROOFS', 1)) || !!this._tombAuthority;

    // REF-1.1 E2.1: the Boundary-1 registry is now the SOLE registration door for
    // the 19 routed handlers — _registerHandlers() calls registerFrame() at each
    // site (no raw this.dht.onRoutedMessage). The DISPATCH registry `_frameDoor` is
    // therefore built UNCONDITIONALLY: the door needs its wiring map, its wrap, and
    // its registry-owned mintLive certifier. OBSERVATION is still gated by the
    // runtime shadow flag (shadowEnabled, DEFAULT-OFF): flag-off the wrap runs each
    // handler verbatim, so the migrated path is byte-identical to the pre-E2.1 raw
    // registration. Its sink feeds _ingestFrameTrace, a guarded no-op unless the M1
    // canary is armed. Must be constructed BEFORE _registerHandlers().
    this._frameDoor = buildBoundary1Registry({
      enabled: shadowEnabled,
      sink: (rec) => this._ingestFrameTrace(rec),
    });
    // REF-1.1 S2/M1 CANARY INSTRUMENTATION — unchanged, still gated by the per-
    // manager `frameRegistry` flag (DEFAULT-OFF). `_frameRegistry` is the canary
    // HANDLE the inspectors (frameRegistryShadow/Summary) read: the SAME registry
    // object as the door when armed, null when not — so built===false / rows===0
    // flag-off exactly as the accepted S2/S3/M1 smokes assert. The dispatch door is
    // a separate always-present concern the canary surface does not report. The
    // trace ring + MONOTONIC lifetime counters exist only when armed (a fault that
    // scrolls out of the 1024-entry ring is still counted; `dropped` = evictions);
    // _ingestFrameTrace guards on their absence, so a stray observation while
    // unarmed is a safe no-op.
    this._frameTraces = frameRegistry ? [] : null;
    this._frameLifetime = frameRegistry
      ? { total: 0, faults: 0, unobserved: 0, dropped: 0,
          faultKinds: Object.create(null), verdicts: Object.create(null), byType: Object.create(null) }
      : null;
    this._frameRegistry = frameRegistry ? this._frameDoor : null;

    this.renewMs     = renewMs;          // adaptive ceiling
    this.renewFastMs = renewFastMs;      // adaptive floor
    this.dropMs    = dropMs;
    this.maxDirect = maxDirect || MAX_DIRECT;
    // Process-generation nonce (Aster c6202ccb): a per-manager-instance id stamped on
    // every LAT_TRACE receipt/ledger row so the analyzer can filter to the CURRENT
    // process generation and not mix collected rows across relay restarts (the
    // win-164-pids issue). node-only concern (LAT_TRACE relays); guarded for browsers.
    try { this._procNonce = `${(typeof process !== 'undefined' && process.pid) || 0}-${Date.now()}`; } catch { this._procNonce = String(Date.now()); }
    // TRANSITION LEDGER (Part B, level-isolation build spec v2; David-approved testnet
    // build 2026-09-01). Run/epoch frame stamped on every ledger row so the analyzer can
    // scope to one closed-fleet arm and close an epoch on any membership change. Values
    // are harness-provided per arm (env), null when unset. LAT_TRACE-gated like every
    // other stamp — no-op / byte-identical when the flag is off.
    this._runId = envStr('RUN_ID');
    this._membershipEpoch = envStr('MEMBERSHIP_EPOCH');
    this._membershipDigest = envStr('MEMBERSHIP_DIGEST');
    this._ledgerSeq = 0;   // monotonic per-process ledger sequence (feeds the completeness manifest)
    this._nodeStartEmitted = false;   // node-start census row emitted once (David 2026-09-01)
    this.refreshIntervalMs = refreshIntervalMs;
    // SUBSCRIBER-LIST REPLICATION (delivery fix, David 2026-09-02; council out,
    // David-authorized direct). DEFAULT ON. The measured loss is the post-migration
    // ORPHAN WINDOW: a warm backup inherits the CACHE (root:recv ~1ms) but NOT the
    // dead root's SUBSCRIBER LIST, so on promotion it has an EMPTY fanout and the
    // orphaned readers wait ~9s to be re-adopted (95.5% of misses). This ships the
    // subscriber/children list on REPLICATE full-pushes; a promoted backup seeds its
    // fanout from the inherited list and replays the cache to them → orphan window ~0.
    // REPLICATE_SUBS=0 disables (A/B baseline).
    this._replicateSubs = !(typeof process !== 'undefined' && process.env && process.env.REPLICATE_SUBS === '0');
    this._cacheMax   = replayCacheSize || CACHE_MAX;
    this._cacheBytes = replayCacheBytes || CACHE_BYTES;
    this._rootReplicas = Number.isFinite(rootReplicas) ? Math.max(0, rootReplicas) : ROOT_REPLICAS;
    // REPLICATE DELTA (4.160.0, David 2026-11-20 "build the delta replicate fix").
    // Every publish a root ingests runs the eager cohort replicate, and the cache
    // signature changes on every publish, so before this each one pushed the WHOLE
    // cache (up to CACHE_MAX messages) to every replica: P publishes to one topic
    // = P growing snapshots per replica. Testnet TQ3 (2026-11-20, THROTTLE=1,
    // region 80): one host took 10,030 ingest entries in 29 s and its JS heap went
    // to 584 MB. Armed, the eager path sends a credited replica only what is newer
    // than its last credited push; full snapshots stay with the periodic sweep, a
    // new or uncredited member, and the ROOT_REPLICATE_FULL_MS backstop. DEFAULT OFF.
    this._replicateDelta = !!(replicateDelta ?? envNum('REPLICATE_DELTA', 0));

    // Public/inspectable state (contract surface).
    this.axonRoles       = new Map();   // topicIdBig -> Role  (topics I host: root or relay)
    this.mySubscriptions = new Map();   // topicIdBig -> { since, lastRenewSent }
    this._hostedTopics   = new Set();   // topicIdBig hosted without app consumption
    this._backupTopics   = new Set();   // topicIdBig I hold a warm replica for → subscribe like a child relay (single-root election)
    this._lastSeenTsByTopic = new Map();// topicIdBig -> ts  (AxonaPeer seeds `since` here)

    // Internal.
    this._upstream        = new Map();  // topicIdBig -> [hex]  the relay we renew toward
    this._rootHint        = new Map();  // topicIdBig -> { via:hex|null, at }  cached iterative-lookup root
    this._unattachedSince = new Map();  // topicIdBig -> ts  first tick seen subscribed-but-unpinned (reachable-root fallback)
    this._rootBeacons     = new Map();  // topicIdBig -> { root:hex, at, exp }  inbound root advert (soft state)
    this._beaconSeen      = new Map();  // beaconId -> exp  (flood dedup)
    this._lastBeaconAt    = 0;
    this._beaconSeq       = 0;
    this._beaconFanout    = beaconFanout;   // tunable root-announce reach (see _emitRootBeacons)
    this._beaconLayers    = beaconLayers;
    this._appDelivered    = new Map();  // "topicHex:msgId" -> true (exactly-once LRU)
    this._deliveryCallback = null;
    this._hostKeyspace    = false;
    // Idle-role reap (David 2026-09-23). 0 disables. See ROLE_IDLE_TTL_MS.
    this._roleIdleTtlMs   = envNum('ROLE_IDLE_TTL_MS', ROLE_IDLE_TTL_MS);
    // Empty-role grace (David 2026-10-19): how long a keyspace host keeps a root
    // that holds nothing. 0 = the eternal pin of 4.115.0 and before. See ROLE_EMPTY_GRACE_MS.
    this._roleEmptyGraceMs = envNum('ROLE_EMPTY_GRACE_MS', ROLE_EMPTY_GRACE_MS);
    // STEP-DOWN HOLD (4.102.0, council 9dc90970 option A with a clock, David
    // 2026-10-04). A node that yields a root claim to a named closer root does
    // not take the root back for this long, even when it cannot reach that
    // root. Before this, the only hold was the ~1.5-beacon freshness of the
    // yielded-to record, and a node that could not reach the real root retook
    // the seat 45-89 s later, every time: two live roots for council on
    // 2026-10-02/03 (GH #58). A dead root still gets replaced, after the hold.
    // 0 disables. Topic -> { to, at, lastLog }.
    this._stepDownHoldMs  = envNum('STEPDOWN_HOLD_MS', 300_000);
    this._stepDownHold    = new Map();
    // DUAL-ROOT RECONCILIATION (axona-docs 14a6bd8; David "build it" 2026-10-17).
    // OFF by default. An unarmed node behaves as 4.114.1: every path that sheds
    // a root claim demotes directly. Armed (option `mergeCapable` or env
    // MERGE_CAPABLE=1), a root WITH CUSTODY (a body or an active tombstone)
    // sheds its claim only through the merge machine, and the flip at _set is
    // refused without the release token the machine mints. Release and arming
    // are separate words from David; neither is this option's default.
    this._mergeCapable    = !!(mergeCapable ?? envNum('MERGE_CAPABLE', MERGE_CAPABLE_DEFAULT));
    this._cutover         = !!(cutover ?? envNum('CUTOVER', 0));
    // RETURN ROUTES (Closer-Born Relay Inherits the Root v0.6, 3a/3d/Part 7).
    // A SUB, MERGE_OFFER or PULLUP that arrives leaves a breadcrumb: the
    // reverse of the hops it came over, keyed by its route originator and by
    // the requester it names. A frame this node then routes to that node goes
    // back along those hops (each hop honours the next id only while a channel
    // to it is open, else greedy), and the own lookup is the fallback. The
    // breadcrumb is a hint: authority rests on signed envelopes and corr.
    this._returnRoute     = !!(returnRoute ?? envNum('RETURN_ROUTE', 0));
    this._announceNewOnly = !!(announceNewOnly ?? envNum('ANNOUNCE_NEW_ONLY', 1));   // DEFAULT ON (David 2026-12-28). It changes only what the SENDER lists, so a node left off still floods: a browser, an app and anyone else's node ran with it off. ANNOUNCE_NEW_ONLY=0 turns it off.
    this._beaconChunk     = !!(beaconChunk ?? envNum('BEACON_CHUNK', 1));   // 4.164.0: DEFAULT ON. An unchunked beacon lists every topic a root holds and was seen at 234 KB; BEACON_CHUNK=0 turns it off.
    this._beaconVerdict   = !!(beaconVerdict ?? envNum('BEACON_VERDICT', 0));
    this._flightAddressGuard = !!(flightAddressGuard ?? envNum('FLIGHT_ADDRESS_GUARD', 0));
    this._pubHintLive     = !!(pubHintLive ?? envNum('PUB_HINT_LIVE', 0));
    this._steppedHold     = !!(steppedHold ?? envNum('STEPPED_HOLD', 0));
    this._holds           = new Map();   // 4.154.0: node hex or 'topic|root' -> { until, strikes, at }
    // Per-type tally (4.149.0): null when off, so every path below is one null test.
    this._typeTally       = (routeTypeTally ?? envNum('ROUTE_TYPE_TALLY', 0)) ? { out: new Map(), in: new Map() } : null;
    // 3d SUBSCRIBERS FOLLOW THE ROOT (Closer-Born v0.6). A caught-up renewal
    // produced no DELIVER, so a subscriber that lost its pin, or whose pin
    // named a node that has since handed off, never heard the echo that pins
    // it. Armed: a renewal carrying an attachment nonce, or marked unpinned by
    // its sender, is always answered with a DELIVER (empty when there is no
    // history) that echoes the nonce. A pinned unarmed renewal stays silent.
    this._attachEcho      = !!(attachEcho ?? envNum('ATTACH_ECHO', 0));
    // FARTHER-REACHING VERIFY (Closer-Born v0.6, "What would make this wrong"):
    // the root self-verify's lookup on standalone peers is findKClosest, which
    // reaches two channel-hops. Armed, the verify also runs the DHT walk
    // (dht.walk, hop-by-hop over each hop's own channels) and nominates the
    // closest node either one visited.
    this._verifyWalk      = !!(verifyWalk ?? envNum('VERIFY_WALK', 0));
    // 3d HINT REFRESH: a subscriber unattached past ROOT_CLAIM_MS asks the
    // network for the root even when a local neighbour looks closer
    // (rootElection._rootHint_).
    this._hintRefresh     = !!(hintRefresh ?? envNum('HINT_REFRESH', 0));
    // 3c REPLICAS INHERIT: the root picks its backup cohort from findKClosest
    // AND the nodes it knows hold a role for the topic (its seated
    // subscribers: seats, clients, child relays) AND the nodes its last
    // verify visited, closest first (repairPlane._replicateRole). A node born
    // closer than the farthest replica takes the slot; the displaced backup
    // stops receiving REPLICATE and lapses on its standby lease.
    this._replicaInherit  = !!(replicaInherit ?? envNum('REPLICA_INHERIT', 0));
    // REGION ROLES (regionRoles.js; David 2026-11-13): a role goes only to a node
    // in the topic's region. Routing is untouched. Reverses I-16 for roles.
    this._regionRoles     = !!(regionRoles ?? envNum('REGION_ROLES', 1));
    // 6b SUCCESSOR GATE (successorGate.js): an 'app' process holding a root
    // reports degraded: no-successor while no replica is current, and re-seats.
    this._successorGate   = !!(successorGate ?? envNum('SUCCESSOR_GATE', 0));
    // 3a HOLDER PROBE (holderProbe.js): role-less nodes NACK a probe, the probe
    // asks holders first, and a frame/time budget bounds it.
    this._holderProbe     = !!(holderProbe ?? envNum('HOLDER_PROBE', 0));
    // HANDOFF BINDING (handoffBinding.js): a candidate stages only on an offer
    // whose `handoff` the loser signed with the key its node id hashes.
    this._handoffBinding  = !!(handoffBinding ?? envNum('HANDOFF_BINDING', 0));
    // 6c STANDING LEASE (standingLease.js): a standing topic's root is kept
    // alive across the gap between a vanished holder and the next fresh read.
    this._standingLease   = !!(standingLease ?? envNum('STANDING_LEASE', 0));
    { const env = (typeof process !== 'undefined' && process.env) ? process.env : {};
      const k = processKind ?? env.PROCESS_KIND ?? 'service';
      this._processKind = (k === 'app') ? 'app' : 'service';
      const h = hostTag ?? env.HOST_TAG ?? null;
      this._hostTag = (typeof h === 'string' && h.length) ? h.slice(0, 32) : null; }
    this._retRoutes       = new Map();
    this._returnRouteStats = { recorded: 0, used: 0, delivered: 0, fellBack: 0 };
    // TOPIC LIFETIME (axona-docs architecture/Axona-Topic-Lifetime-v0.1.md v0.9
    // @ 11288d7; David "Build" 2026-10-20). OFF by default. Armed (option
    // `topicLifetime` or env TOPIC_LIFETIME=1): a standby appointment is a lease
    // renewed only by a fresh REPLICATE; a root whose cache holds no body and
    // whose demand has been zero for DROP_MS dismantles its whole framework
    // with TOPIC_TERMINATED, tombstones included; a thin child steps down with
    // REHOME. See topicLifetime.js. Release and arming are David's words.
    this._topicLifetime   = !!(topicLifetime ?? envNum('TOPIC_LIFETIME', TOPIC_LIFETIME_DEFAULT));
    this._leftRecords     = new Map();  // topicIdBig -> { rootId, epoch, upstream, until (mono), why }  (4.2, LEFT only)
    this._childCooldown   = new Map();  // subHex -> wall ts  a node that stepped down is not re-promoted before this (4.7)
    this._genHighWater    = new Map();  // topicIdBig -> { epoch, until (mono) }  the epoch a generation this node ENDED carried (4.1; identity only)
    // THE ATTACHMENT (Topic Lifetime 4.1; Aster TL-B07/B11/B12/B13): ONE record
    // per topic per node, shared by this node's relay role and its own reader —
    // the kernel sends ONE SUB per topic for both duties, so there is one
    // selection. { gen, from, nonce, seq, attempts: Map nonce -> seq (the last
    // ATTACH_WINDOW attempts: a cold subscribe emits several SUBs in seconds and
    // the reply to the first must still be recognised), committed }. A backup
    // APPOINTMENT (role.backupOf / standbyGen) is a separate obligation.
    this._attach          = new Map();
    this._attachWindow    = 16;
    this._childMinReaders = envNum('CHILD_MIN_READERS', CHILD_MIN_READERS);
    this._childStepDownMs = envNum('CHILD_STEP_DOWN_MS', CHILD_STEP_DOWN_MS);
    this._childMinStayMs  = envNum('CHILD_MIN_STAY_MS', CHILD_MIN_STAY_MS);
    this._childCooldownMs = envNum('CHILD_COOLDOWN_MS', CHILD_COOLDOWN_MS);
    this._grantHoldUntil  = 0;          // wall ts: grants refused until then after a wall-clock jump beyond S (4.4)
    this._lifeLastWall    = null; this._lifeLastMono = null;
    this._rolesTerminated = 0; this._rolesSteppedDown = 0; this._standbyLapsed = 0;
    this._grantsRefused   = 0; this._rehomed = 0; this._subscriptionsEnded = 0;
    this._rolesReapedIdle = 0;
    this._rolesReapedDead = 0;   // subscriber-less AND message-less: reaped on sight
    this._pending         = new Map();  // pull corrId -> { resolve, timer }
    this._pullSeq         = 0;
    this._timer           = null;
    this._burstTimers     = new Set();  // cold-publish burst + first-publish setTimeout handles (cleared on stop)
    this._publishedTopics = new Set();  // topics this node has published to (for the first-publish re-send)
    this.myMetricsRequests = new Map(); // dataTopicBig -> { lastSent }  topics THIS node wants metrics for (renewed like subscriptions)
    this._metricsWanted   = new Map();  // dataTopicBig -> exp   soft flag on a path node (short-circuit duplicate METRICSON)
    this._metricsFwdAt    = new Map();  // dataTopicBig -> ts    last upstream METRICSON forward (fan-in coalesce)
    this._metricsPublisher = null;      // (dataTopicIdHex, snapshot) => Promise  set by the peer; publishes to metricTopic(T)

    // The root-claim state machine: every isRoot transition + its guards
    // (claim / defer / demote / handoff decision table) live in rootClaim.js.
    this._rootClaim = new RootClaim(this, { beaconMs: BEACON_MS });
    // Monotonic clock for the merge's bind-anchored deadlines (dual-root 4(d)):
    // the wall clock (`now`) can jump; this one cannot. Fences override it.
    this._mono = () => (globalThis.performance && typeof globalThis.performance.now === 'function') ? globalThis.performance.now() : Date.now();

    this._registerHandlers();
  }

  // ── XOR-distance helper (264-bit ids as bigints) ────────────────────────
  _cmpXor(a, b, target) { const da = a ^ target, db = b ^ target; return da < db ? -1 : da > db ? 1 : 0; }

  // ── routing core ────────────────────────────────────────────────────
  // Route toward via[0] if present, else toward the topic id. The topic id is
  // authoritative; a dead waypoint is popped and routing continues. Never
  // orphaned by a stale via.
  _send(type, payload) {
    const via = Array.isArray(payload.via) ? payload.via : [];
    const target = via.length ? idBig(via[0]) : idBig(payload.topicId);
    // Delegates to _route rather than calling the transport directly, so it
    // inherits the never-rejects containment documented there. This was a second,
    // separate crash surface: _send had its own copy of the routeMessage call and
    // so was untouched when _route was hardened. Two copies of an emission path
    // means two places to remember, and I had already forgotten one.
    return this._route(target, type, payload);
  }
  // RETURNS the routeMessage result (Q2/C4), as a promise that NEVER REJECTS.
  //
  // Production routing reports failure by RESOLVING {consumed:false, exhausted:true}
  // — it does not throw — so a caller that discards the promise cannot distinguish
  // delivery from silence, and no try/catch around it ever will. That is why this
  // returns a value at all.
  //
  // THE NON-REJECTING PART IS LOAD-BEARING AND WAS LEARNED THE HARD WAY. Before
  // v4.57.0 this returned undefined, so the 13 fire-and-forget callers had nothing
  // to drop. Making it return the promise turned EVERY ONE of them into a potential
  // process kill, because Node >=15 terminates on an unhandled rejection. Aster
  // spotted two of those sites; the regression he asked for (fence_syncpush_rejection)
  // then failed with SEVEN unhandled rejections, proving the exposure was the whole
  // call graph rather than those two.
  //
  // Patching 13 call sites would leave the 14th to be written next month. So the
  // containment is here, once: a transport error becomes a FAILURE VERDICT of the
  // same shape routing already uses, which dispatchVerdict() classifies as 'failed'.
  // A caller that ignores the result is safe; a caller that reads it gets the truth.
  // 4.152.0 (flightAddressGuard). True when a routed frame is NOT addressed to
  // this node. routeMessage runs a frame's handler at the sender's own hop 0
  // and at every intermediate hop; a handler that answers there consumes a
  // frame meant for someone else. Off, or with no targetId on the meta (a
  // direct call), it is never true and the handlers behave as before.
  _notAddressedToMe(meta) {
    return this._flightAddressGuard && !!meta && typeof meta.targetId === 'bigint' && meta.targetId !== this.nodeId;
  }
  // ── 4.154.0: stepped holds ─────────────────────────────────────────────
  // One record per key. A first failure holds HOLD_FIRST_MS. A failure that
  // lands while the previous one is still remembered holds HOLD_REPEAT_MS. A
  // failure is remembered for HOLD_REPEAT_MS after it was recorded. Returns the
  // hold length applied.
  _holdStrike(key) {
    const now = this._now();
    const prev = this._holds.get(key);
    const repeat = !!prev && (now - prev.at) <= HOLD_REPEAT_MS;
    const strikes = repeat ? prev.strikes + 1 : 1;
    const ms = strikes >= 2 ? HOLD_REPEAT_MS : HOLD_FIRST_MS;
    this._holds.set(key, { until: now + ms, strikes, at: now });
    if (this._holds.size > 512) {                       // bounded: oldest record out
      let oldK = null, oldAt = Infinity;
      for (const [k, r] of this._holds) if (r.at < oldAt) { oldAt = r.at; oldK = k; }
      if (oldK !== null) this._holds.delete(oldK);
    }
    return ms;
  }
  _held(key) {
    const r = this._holds.get(key);
    if (!r) return false;
    const now = this._now();
    if (now - r.at > HOLD_REPEAT_MS) { this._holds.delete(key); return false; }   // forgotten
    return now < r.until;
  }
  // ── 4.154.0 (pubHintLive): where a publish or kill is addressed ────────
  // Off: the root hint, as before. On: the hint only if it is not on hold and
  // is either the root a FRESH beacon names or a peer with an open, healthy
  // channel. Anything else goes to the bare topic id, which is how a publisher
  // with no hint already reaches the root. An adapter with no liveness reader
  // cannot say, so its hint is kept.
  _pubVia(topicBig) {
    const hint = this._rootHint_(topicBig);
    if (!hint || !this._pubHintLive) return hint ? [hint] : [];
    const h = lc(String(hint));
    if (this._held(h)) { this._pubHintStat('held'); return []; }
    const b = this._rootBeacons.get(topicBig);
    if (b && this._now() < b.exp && lc(String(b.root)) === h) return [hint];
    if (typeof this.dht.isLive !== 'function') return [hint];
    let live = false; try { live = this.dht.isLive(idBig(hint)) === true; } catch { live = false; }
    if (live) return [hint];
    this._pubHintStat('not-live');
    return [];
  }
  _pubHintStat(k) { const s = (this._pubHintStats ??= { held: 0, 'not-live': 0, strikes: 0 }); s[k] = (s[k] || 0) + 1; }
  // A pinned publish or kill this node should have seen come back, and did
  // not: the hint goes on hold and the cached guess is dropped, so the next
  // send starts from a fresh lookup and cannot pick the same node. Only when
  // this node is SUBSCRIBED to the topic: a publisher that is not subscribed
  // never sees its own message, and silence there is no evidence.
  _pubHintFailed(topicBig, via) {
    if (!this._pubHintLive || !via || !this.mySubscriptions.has(topicBig)) return false;
    const h = lc(String(via));
    if (this._held(h)) return false;                    // already set aside; one strike per failure
    const ms = this._holdStrike(h);
    this._rootHint.delete(topicBig);
    this._pubHintStat('strikes');
    this._log('info', 'pub-hint-held', { topic: idHex(topicBig).slice(0, 12), hint: h.slice(0, 12), holdS: Math.round(ms / 1000), strikes: this._holds.get(h)?.strikes ?? 1 });
    return true;
  }
  _route(targetBig, type, payload) {
    const fail = (e) => ({ consumed: false, error: String((e && e.message) || e), transportError: true });
    const opts = { fromId: idHex(this.nodeId), viaHopBudget: VIA_HOP_BUDGET };
    const send = (o) => Promise.resolve(this.dht.routeMessage(targetBig, type, payload, o)).catch(fail);
    try {
      const rpath = this._returnRoute ? this._returnFor(targetBig) : null;
      if (!rpath) return send(opts).then((r) => this._tallyRoute(targetBig, r, type));
      // The return route first; a reply it does not deliver goes by the own
      // lookup. A duplicate is safe: replies are idempotent by msgId or corr.
      const RS = this._returnRouteStats; RS.used++;
      return send({ ...opts, rpath }).then((r) => {
        if (r && r.consumed) { RS.delivered++; return r; }
        RS.fellBack++;
        // RR-3 (Orion ab295b9b): a breadcrumb that failed once is dropped, so a
        // broken reverse path is walked at most once, not for its whole TTL.
        const k = lc(idHex(targetBig));
        if (this._retRoutes.get(k)?.rpath === rpath) this._retRoutes.delete(k);
        return send(opts);
      }).then((r) => this._tallyRoute(targetBig, r, type));
    } catch (e) {
      return Promise.resolve(this._tallyRoute(targetBig, fail(e), type));   // synchronous throw out of routeMessage
    }
  }

  /** Record the reverse of an arriving request's hops for each node it names. */
  _noteReturn(meta, keys) {
    if (!this._returnRoute || !meta || !Array.isArray(meta.path) || !meta.path.length) return;
    const base = meta.path.filter((h) => typeof h === 'string' && isHexId(h)).slice(-RETURN_RPATH_MAX).reverse();
    if (!base.length) return;
    const now = this._now(), self = lc(idHex(this.nodeId)), exp = now + RETURN_ROUTE_TTL_MS;
    const seen = new Set();
    for (const k of keys) {
      if (typeof k !== 'string' || !isHexId(k)) continue;
      const key = lc(k);
      if (key === self || seen.has(key)) continue;        // RR-1: one write per node
      seen.add(key);
      // ANCHORED: the path ends at the node itself (it sent this request). A
      // node merely NAMED in an unsigned field (subscriberId, loser, parentId)
      // goes last, honoured only where a channel to it is open, else that
      // hop's own routing finishes the last leg; such an entry never replaces
      // a fresh anchored one (RR-1, Orion ab295b9b).
      const anchored = lc(base[base.length - 1]) === key;
      const prev = this._retRoutes.get(key);
      if (!anchored && prev?.anchored && prev.exp > now) continue;
      const rpath = anchored ? base : [...base.slice(0, RETURN_RPATH_MAX - 1), key];
      this._retRoutes.delete(key);
      this._retRoutes.set(key, { rpath, exp, anchored });
      this._returnRouteStats.recorded++;
      while (this._retRoutes.size > RETURN_ROUTE_CAP) this._retRoutes.delete(this._retRoutes.keys().next().value);
    }
  }
  _returnFor(targetBig) {
    let key; try { key = lc(idHex(targetBig)); } catch { return null; }
    const r = this._retRoutes.get(key);
    if (!r) return null;
    if (r.exp <= this._now()) { this._retRoutes.delete(key); return null; }
    return r.rpath;
  }

  // OBSERVABILITY (#58 D3): routing reports failure by RESOLVING {consumed:false}
  // and emits nothing, so "no routed-failure lines" means UNLOGGED, not no
  // failures — reachability by routing was unmeasurable in production. This is
  // the single containment point every routed send already passes through, so
  // the tally is exact and costs one branch.
  //
  // COUNTS ONLY, REPORTED IN BULK. A line per failure would flood: a node that
  // cannot reach a nominee retries it every tick. repairPlane emits one summary
  // per tick and only when something failed (see _reportRouteOutcomes).
  // Verdict shape is routing's own, unchanged; this reads it and returns it
  // untouched, so no caller's contract moves.
  _tallyRoute(targetBig, r, type) {
    // 4.149.0 per-type tally, OFF unless ROUTE_TYPE_TALLY: which message types
    // this node's routed sends are, and how each ended. `none` = the adapter
    // reported no verdict. Bounded: 64 types, 6 reasons per type.
    if (this._typeTally) {
      try {
        const m = this._typeTally.out, k = String(type).slice(0, 40);
        let e = m.get(k);
        if (!e && m.size < 64) { e = { ok: 0, fail: 0, none: 0, why: {} }; m.set(k, e); }
        if (e) {
          if (r && typeof r === 'object' && typeof r.consumed === 'boolean') {
            if (r.consumed) e.ok++;
            else {
              e.fail++;
              const w = r.transportError ? 'transport' : r.exhausted ? 'exhausted' : (typeof r.reason === 'string' && r.reason) ? r.reason.slice(0, 24) : 'other';
              if (w in e.why || Object.keys(e.why).length < 6) e.why[w] = (e.why[w] || 0) + 1;
            }
          } else e.none++;
        }
      } catch { /* a diagnostic must never break routing */ }
    }
    try {
      const s = (this._routeStats ??= { ok: 0, fail: 0, by: new Map() });
      // A non-reporting adapter resolves undefined/a push count — that is NOT a
      // failure verdict and must not be counted as one (the 4.58.0 lesson: only
      // an EXPLICIT verdict is evidence either way).
      if (r && typeof r === 'object' && typeof r.consumed === 'boolean') {
        if (r.consumed) { s.ok++; return r; }
        s.fail++;
        const k = idHex(targetBig).slice(0, 12);
        s.by.set(k, (s.by.get(k) || 0) + 1);
        // Bound the map: a churning mesh must not grow it without limit.
        if (s.by.size > ROUTE_FAIL_TRACK_MAX) {
          let worst = null, worstN = Infinity;
          for (const [id, n] of s.by) if (n < worstN) { worstN = n; worst = id; }
          if (worst !== null) s.by.delete(worst);
        }
      }
    } catch { /* observability must never break routing */ }
    return r;
  }
  // 4.149.0: wrap a frame handler so arrivals are counted by type. With the
  // tally off this returns the handler itself: the registration is unchanged.
  // EVERY routed pub/sub handler is registered through here (wireHandlers.js
  // _registerHandlers), which makes it the one door a stopped manager can shut.
  //
  // A STOPPED MANAGER SERVES NOTHING (council 38ca83aa; Orion caefd7bb). stop()
  // set _stopped and cleared the timers; the handlers stayed registered and none
  // read the flag. After a bare stop() with the transport still up, a node went
  // on seating subscribers and stamping publishes while it renewed, verified
  // and replicated nothing. Now a stopped manager's handlers return undefined:
  // the frame is not consumed and nothing is done with it. start() clears the
  // flag and they serve again. leave() and closeUrgent() stop the transport and
  // were never exposed.
  _countIn(type, fn) {
    const t = this._typeTally;
    const k = String(type).slice(0, 40);
    return (...a) => {
      if (this._stopped) return undefined;
      if (t) { try { if (t.in.has(k) || t.in.size < 64) t.in.set(k, (t.in.get(k) || 0) + 1); } catch { /* diagnostic only */ } }
      return fn(...a);
    };
  }
  // Pop a dead waypoint and keep routing. When the via chain empties, _send
  // falls through to the TOPIC ID — that is deliberate and load-bearing: it is
  // how a subscriber pinned to a dead root re-homes onto a fresh one
  // (smoke_pubsub_core "via dead-waypoint fall-through"). Do NOT add a
  // terminal guard here; the decline path needs one, this path must not have
  // one. See _rerouteDeclined.
  _reroute(type, payload) {
    payload.via = (Array.isArray(payload.via) ? payload.via : []).slice(1);
    this._send(type, payload);
  }

  /**
   * Forward a message this node REFUSED to seat, one via-hop onward.
   * Returns TRUE only if it was actually handed to a DIFFERENT node.
   *
   * Why this cannot just call _reroute: a decline site is only reached when
   * this node is TERMINAL for the topic — nobody is closer. So the topic-id
   * fall-through that makes _reroute correct for a dead waypoint is exactly
   * wrong here: the DHT hands the message straight back to us, and
   *   _onPub -> _becomeRoot -> admitRole -> refuse -> reroute -> _onPub -> ...
   * spins synchronously and unbounded. No timers, no sockets, no health check,
   * no logs — a hard process wedge. It took the east production bridge down for
   * ~50 min on 2026-07-27 (bridge fence + directory publish, empty synaptome).
   *
   * So: an explicit surviving via hop is a real forward. Anything else is the
   * end of the line, and the caller must say so rather than retry.
   *
   * Today only the bridge fence refuses at the HARD tier, so only a bridge can
   * reach this. The moment a second HARD reason exists, every node can.
   */
  _rerouteDeclined(type, payload) {
    const via = (Array.isArray(payload.via) ? payload.via : []).slice(1);
    payload.via = via;
    if (!via.length) return false;                     // topic-id fall-through returns here
    if (idBig(via[0]) === this.nodeId) return false;   // via points at us: same trap
    this._send(type, payload);
    return true;
  }

  /**
   * A refused message with nowhere left to go. Terminal and undeliverable.
   * Silent loss is what the reroute was added to prevent, so this is LOUD:
   * a real failure of placement, not routine.
   */
  _undeliverable(type, topicBig, why) {
    this._log('warn', 'undeliverable', { topic: idHex(topicBig).slice(0, 12), type, why });
  }


  // ── Axonic admission control (v4.46.0) ─────────────────────────────────
  // ONE gate, THREE reasons, TWO tiers. The neuromorphic layer has had the
  // equivalent for a long time (MAX_SYNAPTOME budget + a refusal in
  // NeuronNode.addIncomingSynapse + breadth-before-depth fill in
  // buildXorRoutingTable); the axonic layer had none of it.
  //
  // NOTE ON THE ADDRESS RULE: this is NOT an exception to it. Hosting is still
  // decided by ADDRESS. Every reason below is a property of the node's OWN
  // state, self-declared and self-limiting: it can only ever cause a node to
  // hold LESS, never to acquire a role it is not closest to. Skipping a
  // refusing node is the chooser respecting an honest "cannot", not a
  // privilege granted to anybody.

  /** Has this node been in the mesh long enough, and is it actually meshed? */
  seated() {
    if ((this._now() - this._joinedAt) < this._roleGraceMs) return false;
    // Deliberately not a bare timer: a node whose clock ran out but which has
    // no routable non-bridge neighbour is exactly the node that must not take
    // roles. Generalises the existing meshBare() guard (wireHandlers.js:99)
    // from "bare" to "seated".
    return !this._rootClaim.meshBare();
  }

  /**
   * CAPACITY AS A MEASUREMENT (v4.47.0).
   *
   * Every number here is observed — a wall-clock delta over real state — and
   * every pressure has a denominator that is an actual protocol deadline, so
   * "how close am I to failing" has a literal answer rather than a vibe.
   *
   *   servicePressure = age of my least-recently-serviced role / DROP_MS
   *     DROP_MS is when a cohort gives up on an unserviced role. At 1.0 a role
   *     HAS silently rotted. This catches every cause at once — skipped ticks,
   *     event-loop stalls, budget starvation, GC pauses — because it measures
   *     the outcome (staleness) rather than any single mechanism.
   *
   *   helloPressure = observed tick lag / HELLO_DEADLINE_MS
   *     The bridge closes a client that misses its hello window. At 1.0 this
   *     node is being kicked off the network. This is the #332 join-storm
   *     spiral expressed as a number the node can read about itself.
   *
   * NOT included: ceil(roles / BUDGET) * tick. That is a linear function of the
   * role count — MAX_ROLES in different units — and would be arithmetic wearing
   * a telemetry costume.
   */
  inspectCapacity() {
    const now = this._now();
    // D0 / M4: pressure is the MAX over per-obligation (age / that obligation's
    // OWN deadline), so 1.0 means "this obligation has failed" for every row and
    // the rows are comparable. Previously one DROP_MS denominator served every
    // nature, which made 1.0 meaningful for renewal and arbitrary for the rest.
    let worstRatio = 0, worstAgeMs = 0, worstKind = null, overdue = 0, unserviced = 0;
    let obligations = 0;                             // the DENOMINATOR: rows evaluated, not roles held
    // `since` is the stamp when the obligation has been discharged at least once,
    // and the role's BIRTH when it never has. A MISSING stamp (null) is innocent only while
    // the role is younger than its own deadline: past that, it has never been
    // serviced at all, which is the worst case rather than an exempt one. Treating
    // "never discharged" as unconditionally not-debt was a false negative of the
    // same shape as the bug D0 exists to fix — caught by smoke_role_admission.mjs,
    // which builds 96 never-serviced roles and rightly expects saturation.
    //
    // C2: null is the SENTINEL; 0 is a REAL instant. `pubsubPeerDied` writes
    // lastRenewSent = null to force an immediate re-emit, and that must not be
    // readable as a time — `at || bornAt` could not tell "renew now" from
    // "unknown", so a subscription whose first re-emit never landed stayed
    // permanently exempt from pressure, the same false negative D0 exists to
    // remove. Presence is asked explicitly, of each field separately, and no
    // timestamp is tested for truthiness anywhere in this path.
    //
    // Zero WAS the sentinel until v4.52.0, and `t > 0` made an injected clock
    // starting at 0 permanently unknown — production Date.now never yields 0,
    // but `now` is a public injection point and simulations routinely start at 0,
    // so the metric was blind under exactly the harness we use to test it.
    // (Aster, 8fbb1a9 P2.)
    const stamped = (t) => typeof t === 'number' && Number.isFinite(t);
    const consider = (kind, at, deadline, bornAt = 0) => {
      obligations++;                                 // counted even when unmeasurable — see overdueFrac
      // Presence is a SEPARATE question from value. Collapsing them into `!since`
      // reintroduced the same defect one layer down: a legitimate stamp of 0 read
      // as absence, so a clock starting at 0 was exempt from pressure forever.
      const hasAt = stamped(at), hasBorn = stamped(bornAt);
      if (!hasAt && !hasBorn) { unserviced++; return; }   // never stamped AND no birth time — unknown
      const since = hasAt ? at : bornAt;
      const age = now - since;
      const ratio = age / deadline;
      if (!stamped(at)) unserviced++;                // still counted as never-discharged, but no longer exempt
      if (ratio >= 1) overdue++;                     // past ITS OWN deadline, not a shared one
      if (ratio > worstRatio) { worstRatio = ratio; worstAgeMs = age; worstKind = kind; }
    };
    for (const role of this.axonRoles.values()) {
      // A role with no sync ledger is UNMEASURABLE, not absent. Skipping it here
      // would hide it from `unserviced` and leave the 8x MAX_ROLES backstop —
      // which exists precisely for telemetry-dead roles — with nothing to report.
      if (!role.sync) { unserviced++; continue; }
      const nature = roleNature(role);               // 'root' | 'backup' | 'child' — derived, never stored
      if (nature === 'root') {
        // Only a root that HOLDS something owes a full push; _replicateRole returns
        // early on an empty cache, so an empty root is not in debt for never pushing.
        if (role.cache.length || role.tombstones.size) {
          consider('ROOT', role.sync.lastFullAt, OBLIGATIONS.ROOT.deadline, role.createdAt);
        }
      } else {
        const kind = nature === 'backup' ? 'BACKUP' : 'CHILD';
        consider(kind, role.sync.lastRenewAt, OBLIGATIONS[kind].deadline, role.createdAt);
      }
      // HOLDER is an ORTHOGONAL flag, not a primary nature: a hosted root owes
      // both. Same stamp, same deadline, so it cannot double-count into a worse
      // ratio than the renewal row already produced.
      if (this._hostedTopics?.has(role.topicId)) {
        consider('HOLDER', role.sync.lastRenewAt, OBLIGATIONS.HOLDER.deadline, role.createdAt);
      }
    }
    // APP_SUB — the coverage hole. mySubscriptions is a separate map, so before
    // D0 the node's own subscriptions were unmeasurable rather than mismeasured.
    //
    // C9: a LOCALLY ROOTED subscription owes nothing here, and charging it was an
    // availability regression introduced by D0 itself. refreshTick renews app
    // subscriptions by walking mySubscriptions, but skips the topic outright at
    // `if (role && role.isRoot) continue` (repairPlane.js) — correctly, since a
    // root has no upstream to renew toward and serves itself from local cache.
    // sub.lastRenewSent is therefore written once at subscribe and never again,
    // so measuring it against DROP_MS made an ordinary node — one that subscribed
    // to a topic and then became its root, which is topology-random and common on
    // a small mesh — falsely saturate ~110s later and start refusing pushed roles.
    // The topic is not unmeasured by skipping it: the ROOT row above already
    // carries this node's real obligation for it.
    for (const [topicBig, sub] of this.mySubscriptions) {
      if (this.axonRoles.get(topicBig)?.isRoot) continue;
      consider('APP_SUB', sub.lastRenewSent, OBLIGATIONS.APP_SUB.deadline, sub.createdAt);
    }
    const roles = this.axonRoles.size;
    return {
      roles,
      subscriptions: this.mySubscriptions.size,      // now measured, not just held
      overdue,                                       // obligations past their OWN deadline
      obligations,                                   // rows evaluated this pass
      // C7: the denominator is obligations EVALUATED, not roles held. Dividing by
      // roles let a hosted root contribute two rows against one role (>1.0), and
      // made app subscriptions on a role-less node divide by zero.
      overdueFrac: obligations ? +(overdue / obligations).toFixed(3) : 0,
      unserviced,                                    // born but not yet discharged once
      worstAgeMs,
      worstObligation: worstKind,                    // WHICH obligation is worst — the old number could not say
      servicePressure: +worstRatio.toFixed(3),
      tickLagMs: this._tickLagMs,
      tickLagMaxMs: this._tickLagMax,      // ROLLING max over the last TICK_LAG_WINDOW ticks (v4.49.0)
      tickLagWindow: this._tickLagRing.length,
      tickLagPeakMs: this._tickLagPeak,    // all-time worst — DIAGNOSIS ONLY, drives nothing
      tickDurMs: this._tickDurMs,
      tickStalls: this._tickStalls,
      helloPressure: +(this._tickLagMax / HELLO_DEADLINE_MS).toFixed(3),
    };
  }

  /**
   * Is this node failing to service what it holds?
   *
   * Replaces the old `axonRoles.size >= MAX_ROLES`. That asked about inventory;
   * this asks about capability, which is the question that actually predicts
   * failure. MAX_ROLES survives only as a far-off absolute backstop for the
   * pathological case where telemetry itself is broken (no tick has ever run,
   * so every pressure reads 0) — it must never be the primary signal again.
   */
  saturated() {
    const c = this.inspectCapacity();
    if (c.servicePressure >= SATURATION_PRESSURE) return true;   // rotting roles
    if (c.helloPressure   >= SATURATION_PRESSURE) return true;   // about to be kicked
    return c.roles >= this._maxRoles * 8;                        // telemetry-dead backstop
  }

  /**
   * May this node take a NEW role right now?
   * @returns {{ok:boolean, why?:string, hard?:boolean}}
   *   hard:true  — categorical; the floor must NEVER override it.
   *   hard:false — situational; the floor may override to avoid a partition.
   */
  canAcceptRole() {
    // HARD — a bridge is a bridge: transport and introduction, never a root.
    // Deliberately not soft: the floor would otherwise seat a root on the one
    // node whose failure is least tolerable, precisely under the load where it
    // can least afford it. host() was removed 2026-07-25 for this reason and
    // sub() kept rooting anyway; a soft tier reopens that door on a timer.
    if (this._neverRoot) return { ok: false, why: 'bridge', hard: true };

    // SOFT — situational, self-declared, floor-overridable.
    if (!this.seated())   return { ok: false, why: 'not-seated', hard: false };
    if (this.saturated()) return { ok: false, why: 'saturated',  hard: false };

    // Paced admission — the axonic analogue of Phase-1-breadth. Absorb a
    // backlog over ticks instead of one event-loop-blocking burst (#332).
    const now = this._now();
    if (now - this._admitTickAt >= this.refreshIntervalMs) {
      this._admitTickAt = now; this._admitTickCount = 0;
    }
    if (this._admitTickCount >= this._roleAdmitPerTick) {
      return { ok: false, why: 'paced', hard: false };
    }
    return { ok: true };
  }

  /**
   * Admission decision for one role, with the mandatory floor.
   *
   * THE FLOOR IS NOT OPTIONAL. If every candidate refuses, nobody roots and the
   * topic has no root — and both soft reasons can cause that fleet-wide (a
   * simultaneous restart puts everyone in grace; a loaded backbone makes
   * everyone saturated). Both happened on prod 2026-07-26. A grace period that
   * can partition the network is worse than none, so a SOFT refusal with no
   * alternative is overridden and logged loudly. A HARD refusal never is.
   *
   * @param {bigint} topicBig
   * @param {boolean} hasAlternative  caller knows another node can take this
   * @returns {boolean} true ⇒ proceed to _becomeRoot
   */
  admitRole(topicBig, hasAlternative = false) {
    const v = this.canAcceptRole();
    if (v.ok) { this._admitTickCount++; return true; }

    this._admitRefusals[v.why] = (this._admitRefusals[v.why] || 0) + 1;
    const topic = idHex(topicBig).slice(0, 12);

    if (v.hard) {
      this._log('info', 'role-refused', { topic, why: v.why, hard: true, roles: this.axonRoles.size });
      return false;                      // never floored
    }
    if (hasAlternative) {
      this._log('info', 'role-refused', { topic, why: v.why, roles: this.axonRoles.size });
      return false;
    }
    // Floor: no alternative exists. Accept and say so.
    this._admitRefusals.floored++;
    this._log('warn', 'admitted-despite', { topic, why: v.why, roles: this.axonRoles.size });
    this._admitTickCount++;
    return true;
  }

  /**
   * Admission for a PUSHED role (HANDOFF heir). Deliberately stricter about what
   * may refuse than admitRole():
   *
   *   refuses on  — 'bridge' (hard), 'saturated' (a genuine "I cannot")
   *   ACCEPTS on  — 'not-seated', 'paced'
   *
   * Why grace must NOT refuse a handoff: grace is 90s, the leaver's ack window is
   * ≤5s (HANDOFF_ACK_MAX_MS). A refusal the leaver cannot outwait is not a
   * deferral, it is data loss — and in a fleet-wide restart EVERY candidate is in
   * grace at once, so every handoff would be refused and every last copy dropped.
   * A departing node's history has to land somewhere; "I am new" is not a reason
   * to drop it, "I am full" is.
   */
  admitPushedRole(topicBig) {
    const topic = idHex(topicBig).slice(0, 12);
    // REGION ROLES: an heir outside the topic's region takes no handoff. Silent,
    // as every refusal here is: the leaver's unacked path re-homes the topic.
    if (this._regionIneligible(topicBig)) return this._regionRefuse('handoff', topicBig);
    if (this._neverRoot) {
      this._admitRefusals.bridge++;
      this._log('info', 'role-refused', { topic, why: 'bridge', hard: true, pushed: true });
      return false;
    }
    if (this.saturated()) {
      this._admitRefusals.saturated++;
      this._log('warn', 'role-refused', { topic, why: 'saturated', pushed: true, roles: this.axonRoles.size });
      return false;                     // leaver's unacked path re-homes it (4.45.0 honest ack)
    }
    return true;
  }

  /** Admission counters for health()/observability. */
  /** R5: the mesh re-warm's ask count and current backoff, for health. */
  inspectRewarm() {
    return {
      asks: this._meshRewarmAsks | 0,
      backoffMs: this._meshRewarmBackoffMs ?? MESH_REWARM_COOLDOWN_MS,
      maxBackoffMs: MESH_REWARM_BACKOFF_MAX_MS,
      lastAskAt: this._meshRewarmAt || 0,
      starvedTicks: this._meshStarvedTicks | 0,
      lastMeshN: this._meshRewarmLastN ?? null,
    };
  }

  inspectAdmission() {
    return {
      roles: this.axonRoles.size,
      maxRoles: this._maxRoles,
      seated: this.seated(),
      saturated: this.saturated(),
      neverRoot: this._neverRoot,
      graceRemainingMs: Math.max(0, this._roleGraceMs - (this._now() - this._joinedAt)),
      refusals: { ...this._admitRefusals },
      // Reap accounting (4.93.0). An operator looking at a climbing role count
      // needs to know whether the reaper is FIRING, and there was no way to see
      // it: the counters lived on the manager and nothing surfaced them, so a
      // bridge holding 84 empty roles was indistinguishable from a bridge whose
      // reaper had stopped. `dead` = no subscribers and no cache, taken on
      // sight; `idle` = empty cache whose last message is older than the idle
      // TTL. Monotonic since process start, so read them as rates, not levels.
      reaped: {
        dead: this._rolesReapedDead || 0,
        idle: this._rolesReapedIdle || 0,
        empty: this._rolesReapedEmpty || 0,   // keyspace-pinned roots whose empty-role grace was spent (4.116.0)
        terminated: this._rolesTerminated || 0,   // roots that ended their generation under Topic Lifetime 4.5
      },
      lifetime: this._lifetimeInspect(),
      regionRoles: this.inspectRegionRoles(),
      capacity: this.inspectCapacity(),
    };
  }

  // I am the root for a topic iff I am the routing terminus for its bare id.
  // A non-root relay that becomes the closest node (e.g. after the old root dies)
  // is promoted here — without this it would reroute bare-topic publishes to
  // itself forever. Rules + defer gate live in the state machine.
  _maybePromoteRoot(role, payload, meta) {
    if (role?.staging) return;   // 3b: a staged role becomes root only on its completion, never by a terminal SUB/PUB
    this._rootClaim.promote(role, payload, meta);
  }

  // Strictly-closer live-root defer gate — the decision table in rootClaim.js.
  _liveCloserRoot(topicBig, opts) {
    return this._rootClaim.liveCloserRoot(topicBig, opts);
  }

  // Defer a stranded terminal message to the beaconed root: demote any spurious
  // root claim I hold (and re-home under the true root so my subtree keeps
  // receiving), then forward the payload via-pinned to it.
  //
  // REMAINING CALLER: the SUB path only. Its gate (_liveCloserRoot with
  // requireReachable defaulting true) admits only channel-verified neighbours
  // or fresh verified records, so the demote here is evidence-based at defer
  // time. PUB and KILL moved to _forwardToRoot (v4.59.0) — their looser gate
  // means the named root may be a guess, and a guess must not move state.
  _deferToRoot(topicBig, type, payload, rootHex) {
    this._mergeCandidate(topicBig, rootHex, null, 'defer-terminal');
    this._send(type, { ...payload, via: [rootHex], rootFwd: this._rootFwdTag(topicBig, type, rootHex) });
  }

  // ── ROOT-FORWARD RETURN BOUND (4.157.0, Orion 2165944e) ─────────────────
  // A via-send to a closer root that this node cannot advance toward ends back
  // HERE: the waypoint reads dead, _reroute sends the copy bare, the bare copy
  // ends here, the closer-root gate names the same root, and the copy goes out
  // via it again. No timer between steps; the record that opens the gate is
  // never invalidated because a delivery back to self is 'consumed'
  // (fence_root_forward_return: 501 re-deliveries on SUB, PUB, KILL and
  // METRICSON before this, with SUB_TERMINAL_VERIFY off).
  //   · Every via-send from _deferToRoot / _forwardToRoot carries a random
  //     `rootFwd` nonce recorded with its topic, verb, root, and the beacon and
  //     hint generation it relied on. Return IDENTITY, not similarity: only a
  //     copy carrying OUR nonce for the SAME topic and verb is a return. A
  //     foreign nonce is ignored (and replaced on any forward from here).
  //   · A return is a failure for that root: the beacon record and root hint are
  //     dropped ONLY if they are still the generation the send relied on, the
  //     copy is logged undeliverable, and it is NOT sent again. The sender's
  //     retry or renewal carries the message.
  //   · Bounded memory: entries live ROOT_FWD_MS (a return to self is local
  //     routing — milliseconds), at most ROOT_FWD_MAX; when full the OLDEST is
  //     evicted rather than refusing the send, because this tag rides every
  //     healthy multi-hop forward too and must never throttle one.
  //   · ROOT_FWD_MS is a strict ACCEPTANCE deadline, not only a pruning age
  //     (Aster 190df442): allocation prunes, but a quiet node allocates
  //     nothing, so _rootFwdReturned also checks the age. A copy arriving at or
  //     after the deadline is NOT a return: its entry is discarded and the copy
  //     is handled as any other arrival. No beacon, hint or message is dropped
  //     on a late match. If it is still a loop, the next forward carries a
  //     fresh nonce and that return is caught inside the deadline.
  // Same shape as Aster's holdFwd bound in _holdIntercept.
  _rootFwdTag(topicBig, type, rootHex) {
    const fwd = (this._rootFwd ??= new Map());
    const now = this._now();
    for (const [k, e] of fwd) { if (now - e.at >= ROOT_FWD_MS) fwd.delete(k); else break; }   // insertion order = age order
    while (fwd.size >= ROOT_FWD_MAX) fwd.delete(fwd.keys().next().value);
    const b = this._rootBeacons.get(topicBig);
    const h = this._rootHint?.get(topicBig);
    const root = lc(rootHex);
    const nonce = rootFwdNonce();
    fwd.set(nonce, {
      at: now, topic: topicBig, type, root,
      beaconAt: (b && lc(b.root) === root) ? b.at : null,
      hintAt: (h && h.via && lc(h.via) === root) ? h.at : null,
    });
    return nonce;
  }

  // True iff `payload` is this node's own root-forward coming back. Consumes the
  // nonce, drops the same-generation beacon record and hint, logs undeliverable.
  _rootFwdReturned(topicBig, type, payload) {
    if (typeof payload?.rootFwd !== 'string' || !this._rootFwd) return false;
    const back = this._rootFwd.get(payload.rootFwd);
    if (!back || back.topic !== topicBig || back.type !== type) return false;
    this._rootFwd.delete(payload.rootFwd);
    if (this._now() - back.at >= ROOT_FWD_MS) return false;   // past the deadline: not a return (see _rootFwdTag)
    let beaconDropped = false, hintDropped = false;
    const b = this._rootBeacons.get(topicBig);
    if (b && back.beaconAt !== null && lc(b.root) === back.root && b.at === back.beaconAt) {
      this._rootBeacons.delete(topicBig); beaconDropped = true;
    }
    const h = this._rootHint?.get(topicBig);
    if (h && back.hintAt !== null && h.via && lc(h.via) === back.root && h.at === back.hintAt) {
      this._rootHint.delete(topicBig); hintDropped = true;
    }
    this._log('info', 'root-forward-returned', { topic: idHex(topicBig).slice(0, 12), type, root: back.root.slice(0, 10), beaconDropped, hintDropped });
    this._undeliverable(type, topicBig, 'root-forward-returned');
    return true;
  }

  // ── DUAL-ROOT RECONCILIATION: the ONE entry every claim-shedding path takes ──
  // (axona-docs 14a6bd8 Part 4(d); David "build it" 2026-10-17.) Before this,
  // five sites called rootClaim.demote() directly — the beacon yield, the verify,
  // the defer-confirmed verdict, the SUB defer and the handoff heir check — and a
  // root holding eleven entries yielded on any of them with the entries behind
  // it, to be carried by whichever path happened next. Now every site names its
  // candidate here:
  //   · not merge-capable, or this role holds no custody → demote directly,
  //     exactly as 4.114.1 (the flip at _set commits; nothing else changes);
  //   · merge-capable AND custody → the claim is NOT shed here. The winner is
  //     recorded on role.merge.candidate under the election relation
  //     (claimWins: epoch desc, XOR asc; a candidate that does not win over
  //     this node's claim is dropped), `merge-candidate` is logged, and the
  //     merge machine (d3) runs the exchange from that record. demote() is
  //     reached only from its step 5, carrying the release token.
  // `winnerEpoch` is the candidate's epoch when the path knows it (the beacon
  // yield does); null means "unversioned", which the relation treats as 0.
  // WHAT HAPPENED is left in _candidateOutcome for the caller that logs it
  // (4.159.0): 'demoted' | 'demote-refused' | 'self' | 'loses' | 'offered' |
  // 'standing' | 'outranked'. The return value is unchanged.
  _mergeCandidate(topicBig, winnerHex, winnerEpoch, source) {
    const role = this.axonRoles.get(topicBig);
    if (!this._mergeCapable || !role || !role.isRoot || !this._rootClaim.hasCustody(role)) {
      const r = this._rootClaim.demote(topicBig, winnerHex, source);
      this._candidateOutcome = r ? 'demoted' : 'demote-refused';
      return r;
    }
    const w = lc(winnerHex);
    if (w === lc(idHex(this.nodeId))) { this._candidateOutcome = 'self'; return false; }
    const claim = { id: w, epoch: Number.isInteger(winnerEpoch) ? winnerEpoch : 0 };
    if (!this._rootClaim.wins(topicBig, claim)) {
      this._log('info', 'merge-candidate-loses', { topic: idHex(topicBig).slice(0, 12), id: w.slice(0, 10), epoch: claim.epoch, source, myEpoch: role.epoch | 0 });
      this._candidateOutcome = 'loses';
      return false;
    }
    if (!role.merge) role.merge = makeMergeState();
    const prev = role.merge.candidate;
    // THE SAME WINNER AGAIN (4.159.0). A later trigger naming the winner
    // already recorded is not a second candidate to rank against the first:
    // it is the trigger _mergeOffer documents ("and from any later trigger
    // naming the same winner"). Until 4.159.0 it was ranked, the same id does
    // not win over itself, and the call returned here with no log and no
    // offer. A record left by a COMPLETED merge then blocked every later
    // merge to that winner (production, 2026-11-19 to 11-21: a relay re-
    // promoted after its hold expired and named the closer root 2,666 times).
    // The record is refreshed, keeping the higher epoch, and _mergeOffer
    // decides: it refuses while an offer to this winner at this incarnation
    // stands, or a gate or a completion is open.
    if (prev && lc(prev.id) === w) {
      role.merge.candidate = { id: w, epoch: Math.max(prev.epoch | 0, claim.epoch), source, at: this._now() };
      this._candidateOutcome = this._mergeOffer(topicBig, role) ? 'offered' : 'standing';
      return false;
    }
    // A standing candidate is replaced only by one that wins over IT: two
    // paths naming two winners in one tick converge on the relation's answer.
    if (prev && !RootClaim.claimWins(topicBig, claim, prev, !!this._regionRoles)) { this._candidateOutcome = 'outranked'; return false; }
    role.merge.candidate = { ...claim, source, at: this._now() };
    this._log('info', 'merge-candidate', { topic: idHex(topicBig).slice(0, 12), id: w.slice(0, 10), epoch: claim.epoch, source, cache: role.cache.length, replaced: !!prev });
    this._candidateOutcome = this._mergeOffer(topicBig, role) ? 'offered' : 'standing';   // step 1 of the exchange (d3): OFFER toward the recorded winner
    return false;
  }

  // Synchronous terminal-ownership verification (council-ratified, David 2026-08-30).
  // Origin-independent by construction: it asks the routing "who is genuinely
  // closest to this topicId?" and never consults where the SUB started. Returns:
  //   { kind: 'self' }            — verified local ownership → self-root is legal
  //   { kind: 'closer', rootHex } — a strictly-closer reachable node → attach there
  //   { kind: 'inconclusive' }    — timeout / no evidence → FAIL CLOSED (Aster):
  //                                 hold, do NOT self-root; the renewal retries.
  // Fast path reuses the resolver's fresh cached hint; otherwise a bounded (<=50ms)
  // single-flight lookup, and on timeout it kicks a background warm so the retry
  // resolves fast. The iterative lookup is the origin-independent oracle proven by
  // localmin-probe (all origins converge on one terminus); greedy is not, which is
  // exactly the local minimum this gate refuses to crown.
  async _verifyTerminalOwnership(topicBig) {
    const t0 = this._now();
    const selfDist = this.nodeId ^ topicBig;
    const verdict = (kind, rootHex, terminus) => {
      this._disc?.(topicBig, 'term-verify', { kind, root: rootHex ?? null, terminus: terminus ?? null, ms: this._now() - t0 });
      return rootHex ? { kind, rootHex } : { kind };
    };
    // Fast path: ONLY trust a resolved hint that names a strictly-closer node.
    // A via=null hint means "resolver's LOCAL findKClosest saw self" — which at a
    // local minimum is exactly the wrong answer (the network escalation may not
    // have landed yet). Never infer 'self' from it; verify actively instead.
    // 4.157.0: 'closer' is only a node this node can REACH. Deferring to an
    // unreachable one sends the SUB "via" it; the route ends back here, the
    // waypoint reads dead, _reroute sends it bare, it ends here again and this
    // check names the same node again — an unbounded cycle with no timer between
    // steps (sim, 2026-11-18: a cut-off in-region node ran to the 4 GB heap
    // limit; fence_term_verify_unreachable.mjs). A closer node that is not
    // reachable is evidence that the mesh around this node is thin, not that
    // this node may root: FAIL CLOSED, hold, and let the renewal retry.
    // Reachable = this node can make GREEDY PROGRESS toward the node over a
    // channel that is open and healthy NOW (dht.isLive, the test the publish
    // hint uses since 4.154.0): the node itself is live, or a live peer is
    // strictly closer to it than this node is. The second clause is the
    // multi-hop case this check exists for (Orion 2165944e): at a greedy local
    // minimum the closer node is usually 2+ hops away, reached through a relay
    // that is not closer to the TOPIC but is closer to the NODE. A live channel
    // to the node alone (b14fecb) stranded that subscriber.
    // Each candidate peer is tested with isLive, never taken from the list
    // alone: dht.neighbors() falls back to the synaptome when no peer is bound,
    // and that list still names nodes with no channel (sim trace: the closer
    // node was one of 2 listed neighbours and the SUB still came back). A
    // cut-off node therefore still fails closed. An adapter with no liveness
    // reader falls back to the neighbour test.
    const reachable = (hex) => {
      try {
        if (typeof this.dht.isLive !== 'function') return typeof this._isReachableId !== 'function' || this._isReachableId(hex);
        const c = idBig(hex);
        if (this.dht.isLive(c) === true) return true;
        const selfToC = this.nodeId ^ c;
        const ns = (typeof this.dht.neighbors === 'function' ? this.dht.neighbors() : null) || [];
        for (const n of ns) {
          let nb; try { nb = idBig(n); } catch { continue; }
          if (nb === this.nodeId || nb === c) continue;
          if ((nb ^ c) < selfToC && this.dht.isLive(nb) === true) return true;
        }
        return false;
      } catch { return false; }
    };
    const hint = this._rootHint?.get(topicBig);
    if (hint && hint.via && (this._now() - hint.at) < this.renewFastMs) {
      if (reachable(lc(hint.via))) return verdict('closer', lc(hint.via), lc(hint.via));
      return verdict('inconclusive', null, lc(hint.via));
    }
    const canLookup = (typeof this.dht.findKClosest === 'function') || (typeof this.dht.lookup === 'function');
    if (!canLookup) return verdict('inconclusive');
    if (!this._termVerifyInflight) this._termVerifyInflight = new Set();
    if (this._termVerifyInflight.has(topicBig)) return verdict('inconclusive');   // single-flight → hold, renewal retries
    this._termVerifyInflight.add(topicBig);
    try {
      // dht.lookup is the NETWORK iterative that hops relays and escapes the local
      // synaptome — the true origin-independent oracle. findKClosest is local-only
      // (returns self at a genuine local minimum in 0ms), so it is only a fast
      // fallback when the network lookup is unavailable.
      const probe = (typeof this.dht.lookup === 'function')
        ? this.dht.lookup(topicBig).then((r) => (r && Array.isArray(r.path) && r.path.length) ? r.path[r.path.length - 1] : null)
        : this.dht.findKClosest(topicBig, 1).then((a) => (Array.isArray(a) && a.length) ? a[0] : null);
      const TERM_VERIFY_MS = envNum('TERM_VERIFY_MS', 500);
      const id = await Promise.race([
        probe,
        new Promise((res) => { const t = setTimeout(() => res('__t__'), TERM_VERIFY_MS); if (t && typeof t.unref === 'function') t.unref(); }),
      ]);
      if (id === '__t__' || id == null) {
        if (typeof this.warmRootHint === 'function') this.warmRootHint(topicBig).catch(() => {});
        return verdict('inconclusive');
      }
      let cBig; try { cBig = idBig(id); } catch { return verdict('inconclusive'); }
      const cHex = lc(idHex(cBig));
      if (cBig === this.nodeId) return verdict('self', null, cHex);
      if ((cBig ^ topicBig) < selfDist) {
        if (reachable(cHex)) return verdict('closer', cHex, cHex);
        if (typeof this.warmRootHint === 'function') this.warmRootHint(topicBig).catch(() => {});
        return verdict('inconclusive', null, cHex);                                // closer but unreachable → hold
      }
      return verdict('self', null, cHex);                                         // nobody strictly closer → legitimate self-root
    } catch { return verdict('inconclusive'); }
    finally { this._termVerifyInflight.delete(topicBig); }
  }

  // Forward a one-shot message (PUB/KILL) to the beaconed root and let the
  // VERDICT drive state — the C+D unified transition (council 2026-08-02, seq
  // 146/147, + the atNode amendment). Until v4.59.0 this path was _deferToRoot,
  // which demoted our role and re-pinned _upstream to the named root BEFORE the
  // send: one publish handed to a dead relay both vanished ("consumed") and
  // converted a working read path into a starved one (fence_pub_defers_to_corpse
  // §1/§2/§4; the 2026-08-02 prod write outage). The contract now:
  //
  //   consumed AND attributed to the named root → the one piece of evidence
  //       that justifies demote + re-home (the multi-hop live root that made a
  //       strict-reachability gate wrong). Demote does the re-home. Attribution
  //       is decided by dispatchAttributedTo — the shared predicate, not a
  //       call-site comparison (Aster, council seq 149): atNode arrives as a
  //       bigint from production adapters and hex from doubles, and a padding
  //       or type mismatch must never masquerade as "different node".
  //   consumed at ANOTHER node / atNode absent → NO mutation. The message is
  //       safe with whoever took it, and OUR state is coherent on its own
  //       terms: we keep whatever role we hold and keep serving it. We do NOT
  //       presume a DELIVER will arrive to re-home us (seq 149 — a
  //       non-subscribing root may never receive one); if a genuinely closer
  //       live root exists, its own beacons demote us at receipt, which is the
  //       standing evidence-of-life path. Pinning toward a root that never
  //       touched the message would re-create the corpse-pin this replaces.
  //   failed → invalidate ONLY the matching beacon record (same root, same
  //       `at` stamp — a late verdict must not erase a newer beacon). No
  //       demote, no pin. The invalidation lands sub-second, inside the
  //       publisher's early-resend pump window, so the SAME message's retries
  //       arrive at a node that will now root and ingest properly. "First
  //       lost, second saved" is the floor, not the expectation.
  //   unsupported / violation → NO state transition (violation logs loudly).
  //       Silence is never evidence, in either direction — the same fail-closed
  //       rule as _unpinIfWaypointDead and the replica ledger.
  // D0 (Write-Flight Ack Routing): pick the topic-closest ADJACENT peer that has
  // attested `write-flight-ack-v1` capability (R13), so an API-origin publisher
  // can delegate flight ownership to a 4.62.2-capable relay instead of owning a
  // carried flight itself. Returns the peer's hex id, or null → the D0
  // observation-only fallback (R14).
  //
  // Capability is read from the transport adapter's per-channel flag
  // (`dht.isCapable(peerHex)`), which the transport sets ONLY from a verified
  // CAP_ATTEST (capAttest.js). FAIL-CLOSED: an adapter with no `isCapable`
  // (sim doubles, pre-4.62.2 transports) yields null for everyone, so nothing is
  // treated as capable and the publisher takes the fallback — never a false
  // delegate. A capability-attested bridge is a valid delegate: it is a
  // known-capable ingress (R13/R14), so it is NOT excluded here.
  pickCapableAdjacent(topicBig) {
    if (typeof this.dht?.isCapable !== 'function' || typeof this.dht?.neighbors !== 'function') return null;
    let best = null, bestD = null;
    for (const n of (this.dht.neighbors() || [])) {
      let nb; try { nb = idBig(n); } catch { continue; }
      if (nb === this.nodeId) continue;
      const hex = lc(idHex(nb));
      let capable = false;
      try { capable = !!this.dht.isCapable(hex); } catch { capable = false; }
      if (!capable) continue;
      const d = nb ^ topicBig;
      if (bestD === null || d < bestD) { bestD = d; best = nb; }
    }
    return best === null ? null : lc(idHex(best));
  }

  _forwardToRoot(topicBig, type, payload, rootHex, opts = null) {
    const declares = this.dht?.verdictsSupported;
    const rec = this._rootBeacons.get(topicBig);           // capture identity + at BEFORE the send
    // E3 (v0.3): a WRITE completes only on its INGEST-ack. The flight opens at
    // dispatch; every routing verdict below stays hop-local evidence — consumed
    // (anywhere, including at the named root) no longer ends the write's story.
    // D1 (Write-Flight Ack Routing): opening the flight returns its ack-routing
    // tuple {ackTo, flightNonce, attemptId}; stamp it on the forwarded write so
    // the root can route a SIGNED ingest proof straight back to the flight owner
    // (ackTo) across any number of hops — the deaf-flight fix. If the payload
    // already carries an attemptId (D2 mints it at the API boundary), it is
    // threaded through _flightOpen so retries/promotions stay one attempt.
    let ackRoute = null;
    if (type === T.PUB || type === T.KILL) {
      ackRoute = this._flightOpen(topicBig, rootHex, type, payload, payload?.attemptId ?? null);
    }
    // 4.157.0: every forward carries this node's return nonce (see _rootFwdTag).
    // A forward started by THIS node's _holdIntercept carries holdFwd, which
    // bounds its own return, and says so through opts.fromHold. The wire field
    // payload.holdFwd is not that evidence (Orion 82dad175 RF-2): a copy that
    // left a held node and landed at a non-held one still carries it, and any
    // peer can set it, so testing it here reopened the 501-delivery loop.
    const rootFwd = opts?.fromHold ? undefined : this._rootFwdTag(topicBig, type, rootHex);
    const outPayload = ackRoute
      ? { ...payload, via: [rootHex], rootFwd, ackTo: ackRoute.ackTo, flightNonce: ackRoute.flightNonce, attemptId: ackRoute.attemptId }
      : { ...payload, via: [rootHex], rootFwd };
    const sent = this._send(type, outPayload);
    Promise.resolve(sent).then((r) => {
      const v = dispatchVerdict(r, declares);
      if (v === 'violation') {
        this._log('error', 'pubsub:dispatch-contract-violation', {
          topic: idHex(topicBig).slice(0, 12), peer: String(rootHex).slice(0, 12),
          detail: `adapter declares verdictsSupported but returned no verdict on ${type}`,
        });
        return;
      }
      if (v === 'consumed') {
        if (!dispatchAttributedTo(r, rootHex)) return;     // consumed elsewhere / unattributed → fail closed
        this._mergeCandidate(topicBig, rootHex, null, 'defer-confirmed');
        return;
      }
      if (v !== 'failed') return;                          // unsupported → no evidence → nothing moves
      // STRICT generation guard (v4.59.2, both reviewers on fb77b70): deletion
      // requires the CAPTURED record — same root, same `at` — with no fallback.
      // The first draft allowed `!rec ||`, meaning a send with nothing captured
      // could delete whatever matching-root beacon existed by verdict time —
      // exactly the newer-generation erasure the guard exists to prevent, one
      // conditional away. No captured record = no deletion authority: this
      // verdict describes a probe of a pointer we never held.
      const cur = this._rootBeacons.get(topicBig);
      if (rec && cur && cur.root === rec.root && cur.at === rec.at) {
        this._rootBeacons.delete(topicBig);
        this._log('info', 'pubsub:beacon-invalidated', {
          topic: idHex(topicBig).slice(0, 12), was: String(rootHex).slice(0, 12),
          detail: `${type} forwarded toward the beaconed root reached nobody — pointer dropped`,
        });
      }
    }).catch(() => {});   // _route cannot reject (v4.57.1); belt and braces
  }

  _becomeRoot(topicBig, why = 'terminal') {
    // R4 (Routed-Walk-Terminals v0.6): every root birth passes through here —
    // sub-terminal, pub-terminal, kill-terminal, metricson-terminal, handoff-
    // heir. A node that cannot serve births no root; every caller already
    // treats null as a refused birth (reroute, forward, or stay silent so a
    // handoff leaver re-homes). The solo-publish exception is withdrawn: a
    // solo node's subscriber is itself and a local deliver needs no root.
    if (typeof this.dht?.servingCapable === 'function' && !this.dht.servingCapable()) {
      this._rootBirthsRefused = (this._rootBirthsRefused | 0) + 1;
      this._disc(topicBig, 'root-refused-not-capable', { why });
      return null;
    }
    this._disc(topicBig, 'became-root', { why });
    return this._rootClaim.become(topicBig, why);
  }

  // ── introspection (consumed by AxonaPeer.health()) ───────────────────
  // These were dropped in the v3.12 clean break, which left health().axonRoles
  // permanently empty — every relay reported roles=0 while actually rooting
  // topics, which masked the prod root-split for a full diagnosis cycle.
  // Observability surfaces must fail loudly or exist; these exist again.
  inspectRoles() {
    const now = this._now();
    const out = [];
    for (const r of this.axonRoles.values()) {
      // WHEN THIS NODE LAST HEARD FROM THE ROLE'S PRINCIPAL. Only a BACKUP is
      // ever stamped (rootClaim.js:283, on a replica push from our root), and
      // an empty REPLICATE counts — it is the keepalive. 0 means NEVER, which
      // is not the same as "long ago", so the age is null rather than a number
      // measured from the epoch. repairPlane.js:196 discharges a re-homed,
      // subscriber-less backup once this age exceeds BACKUP_EVICT_MS; without
      // it on this surface, "is the principal alive" was unanswerable from
      // outside the process and every claim about the standby population rested
      // on inference.
      const stampedAt   = r.lastReplicaAt || 0;
      out.push({
        topicId: idHex(r.topicId),
        isRoot: !!r.isRoot,
        nature: roleNature(r),                           // ROOT | BACKUP | CHILD (Phase 7; I-6)
        holder: this._hostedTopics.has(r.topicId) || this.mySubscriptions.has(r.topicId),
        children: [...r.children],
        subscribers: r.subscribers.size,
        replayCacheSize: r.cache.length,
        lastReplicaAt: stampedAt,                        // epoch ms (_now is Date.now); 0 = never stamped
        lastReplicaAgeMs: stampedAt ? Math.max(0, now - stampedAt) : null,   // null = never, NOT "infinitely old"
        // 4.176.0 (Orion 52085099, Aster 518479c8): WHO REPLICATES TO THIS BACKUP.
        // The full id of the node this role last took a replica from, and null
        // unless the role is a backup NOW (retireBackup clears it). It names the
        // sender this backup reports. It does not prove that node is still root,
        // nor what class of node it is. On 2026-12-21 the bridge directory's root
        // was on no relay and no bridge; two relays held it as backups, and
        // nothing outside their process could say whose backups they were.
        backupOf: typeof r.backupOf === 'string' ? r.backupOf : null,
      });
    }
    return out;
  }

  /**
   * The peers this node has a PUB/SUB OBLIGATION to, as lowercase nodeId hex.
   *
   * WHY THIS EXISTS (4.97.0). The WebRTC mesh holds CHANNELS and knows nothing
   * about roles, so when the bounded degree retires a channel it cannot tell a
   * spare link from the one carrying a topic's root. Both council reviewers
   * required that gap closed before the cap runs again: Orion asked for
   * "channels serving as primary topic roots, active upstream subscription
   * links, and designated standby election peers"; Aster's standing point is
   * that a protected set nothing populates is not protection. This is the
   * kernel side of it — the manager is the only thing that knows.
   *
   * WHAT COUNTS AS AN OBLIGATION, and why each one:
   *   · UPSTREAM — the node we are homed under for a topic. Dropping this
   *     channel orphans our own subscription until the walk re-homes us.
   *   · PRINCIPAL — the root replicating to a backup we hold (role.backupOf).
   *     It is the peer that keeps our warm copy warm.
   *   · REPLICA — a cohort member we credit with holding our root's history
   *     (role.replicas). Our durability claim names it.
   *   · SEATED SUBSCRIBER — anyone seated in a role we hold. They receive our
   *     fan-out; the channel IS the delivery path.
   *
   * WHAT IS DELIBERATELY NOT HERE: peers we merely route through. Routing is
   * re-derivable and the mesh heals it; an obligation is a promise this node
   * has already made and cannot silently drop.
   *
   * Returns a fresh Set each call — the caller reads it once per enforcement
   * pass, and a stale snapshot is the failure mode to avoid. Cheap: it walks
   * the roles this node holds, which the repair plane already walks every tick.
   *
   * @returns {Set<string>} lowercase nodeId hex
   */
  obligedPeers() {
    const out = new Set();
    this._walkObligations((kind, h) => out.add(h));
    return out;
  }

  /**
   * Row 4 (Hold-and-Fill v0.7, axona-docs 95c2ff4 "The duty gate"): the
   * SAME walk as obligedPeers(), but naming the duty, so a refused retirement
   * can say which one. Two sources, both the kernel's existing state:
   *   INSTALLED ROLES — upstream, principal (role.backupOf), replica,
   *     seated subscriber, as above, plus every party to a handoff in
   *     flight (heir and alternate of a leave-handoff job).
   *   QUEUED ROLE WORK — the dependency a queued or in-flight ingest entry
   *     declared (repairPlane._ingestEnqueue), because a REPLICATE installs
   *     backupOf only when the queue drains and the gate must see the
   *     interval (Aster c34f3c85 P1-B).
   * @param {string} hex lowercase nodeId hex
   * @returns {string[]} duty kinds, empty when none
   */
  obligationsOf(hex) {
    const want = (typeof hex === 'string') ? hex.toLowerCase() : '';
    if (!want) return [];
    const kinds = [];
    this._walkObligations((kind, h) => { if (h === want && !kinds.includes(kind)) kinds.push(kind); });
    return kinds;
  }

  /** The one walk both readers use. `visit(kind, lowercaseHex)`. */
  _walkObligations(visit) {
    const add = (kind, h) => { if (typeof h === 'string' && h) visit(kind, h.toLowerCase()); };
    for (const via of this._upstream.values()) {
      if (Array.isArray(via)) { for (const h of via) add('upstream', h); }
    }
    for (const role of this.axonRoles.values()) {
      add('principal', role.backupOf);
      if (role.replicas) { for (const h of role.replicas.keys()) add('replica', h); }
      if (role.subscribers) { for (const h of role.subscribers.keys()) add('subscriber', h); }
    }
    // Handoff parties in flight (pubsubLeaveHandoff sets _handoffInFlight for
    // the duration of the leave): an heir we are pushing history to.
    if (Array.isArray(this._handoffInFlight)) {
      const hx = (v) => { try { return (typeof v === 'bigint') ? idHex(v) : v; } catch { return null; } };
      for (const j of this._handoffInFlight) { add('handoff', hx(j?.heir)); add('handoff', hx(j?.alt)); }
    }
    // Queued role work (repairPlane.queuedDependencies).
    if (typeof this.queuedDependencies === 'function') {
      for (const h of this.queuedDependencies()) add('queued-ingest', h);
    }
  }

  inspectHosting() {
    return {
      topics: [...this._hostedTopics].map((t) => idHex(t)),
      subscriptions: this.mySubscriptions.size,
      backups: this._backupTopics.size,
      // Cache-bearing roots with NO replica anywhere — this node holds the
      // network's only copy of each (#362). Apps can check before leaving.
      singletonRoots: [...this.axonRoles.values()]
        .filter((r) => r.isRoot && (r.replicas?.size ?? 0) === 0 && r.cache.length > 0).length,
    };
  }

  // Subscribe. Pinned (steady state) → renew via the relay, sent immediately.
  // Unpinned (a fresh or stranded subscriber) → STEER toward the topic-closest
  // root instead of a bare greedy walk that strands at a local minimum on a
  // cold/sparse synaptome and replays nothing (measured: fresh since:'all'
  // ~25-55% vs established 100% — GH #418/#397; cold-subscribe read loss).
  //
  // The v4.64.0 change dropped the root hint from THIS send path (bare greedy
  // via:[]) on the theory that the synaptome finds the current-best terminal on
  // its own. On a warm mesh it does; on a COLD one the greedy walk never reaches
  // the true root, so a fresh subscriber's SUB is never seated and no history is
  // replayed. Reads have no PENDING_PUB equivalent, so nothing re-sends them.
  // Two measured recoveries, restored here as one funnel:
  //
  //  (a) WARM-HINT FIRST. _rootHint_ background-warms the true-root hint (beacon
  //      or iterative K-closest). When it has a hint, route the SUB through it —
  //      synchronously. refreshTick renews unpinned subs every renewFastMs
  //      (repairPlane §1, `attached ? interval : renewFastMs` → _sendSubscribe),
  //      so each fast renewal re-routes toward the freshly-resolved root — that
  //      IS the bounded-read-retry half, no separate retry loop needed.
  //
  //  (b) COLD FIRST ATTEMPT, no warm hint yet. Emit the first SUB GREEDY *now*
  //      (never delayed), THEN run a BOUNDED iterative NETWORK lookup (escapes the
  //      cold synaptome's local minima — the origin-independent oracle), raced
  //      against SUB_LOOKUP_MS, and STEER a follow-up SUB toward the resolved root
  //      if it names a different reachable node. The first SUB is NEVER blocked on
  //      the lookup: rootElection.js:208 — a SUB that waits on an unbounded lookup
  //      and misses the join window is never sent → 0% delivery (observed live).
  //      Emitting greedy first satisfies that invariant unconditionally (the SUB is
  //      always on the wire immediately); the bounded steer only ADDS reach. An
  //      earlier draft awaited the lookup BEFORE the first emit — bounded, but it
  //      still deferred every cold subscribe (including a node subscribing to a
  //      topic it itself roots) by up to SUB_LOOKUP_MS, a real latency regression.
  //      Emit-then-steer keeps the first SUB synchronous and reaches the same root.
  //
  // Steady state (pinned) is unchanged: no lookup, no hint — renew via the pin.
  async _sendSubscribe(topicBig) {
    const pinned = this._upstream.get(topicBig) || [];
    let via = pinned;   // [] when unpinned → greedy toward the topic id
    let steer = false;
    if (!pinned.length) {
      // (a) Warm hint (beacon / background-resolved root) — synchronous, if present.
      const hint = this._rootHint_(topicBig);
      if (hint) via = [hint];
      // (b) No warm hint yet → emit greedy now, then steer via a bounded lookup.
      else if (typeof this.dht.lookup === 'function' || typeof this.dht.findKClosest === 'function') steer = true;
    }
    const sent = this._emitSubscribe(topicBig, via.slice(0, MAX_VIA));
    if (steer) this._steerColdSubscribe(topicBig);
    // Only a PINNED renewal can teach us the pin is dead. An unpinned SUB routes
    // toward the topic id itself, and its failure says the mesh is unreachable,
    // not that a waypoint is stale — there is nothing to drop.
    if (pinned.length) this._unpinIfWaypointDead(topicBig, pinned[0], sent);
  }

  // (b) helper: bounded iterative resolve of the true root for a cold subscribe,
  // then a follow-up SUB steered toward it. Fire-and-forget from _sendSubscribe so
  // the first (greedy) SUB is never delayed. Bounded by SUB_LOOKUP_MS. This is the
  // origin-independent oracle that escapes the greedy local minimum on a cold mesh.
  //
  // The greedy first SUB can strand at a spurious terminal that SELF-ROOTS and pins
  // us to it (the self-root split) — so "am I pinned?" is NOT a sufficient reason to
  // skip: a pin to a node FARTHER from the topic than the resolved root is exactly
  // the wrong-root strand we must correct. Steer when unpinned OR when the resolved
  // root is strictly closer to the topic than our current pin (the root-election
  // invariant: XOR-closest-to-topic wins). On an idealized/warm mesh the greedy SUB
  // already reaches the closest node, so b == pin and this is a no-op.
  _steerColdSubscribe(topicBig) {
    const SUB_LOOKUP_MS = envNum('SUB_LOOKUP_MS', 600);
    // Bounded FAST-RETRY burst: the greedy first SUB strands ~60% cold, and a single
    // steer only covers the case where the lookup resolves on the first try within a
    // few seconds. refreshTick re-sends unpinned subs only at renewFastMs (~5s), too
    // slow to beat a fresh reader's window. So burst-retry the resolve+steer at
    // SUB_RETRY_MS while unattached, up to SUB_RETRY_TRIES — the PENDING_PUB write-path
    // pattern applied to reads. Cancels the instant a DELIVER pins us (_upstream set)
    // or the subscription is dropped. Timers unref'd so they never keep the loop alive.
    const SUB_RETRY_MS = envNum('SUB_RETRY_MS', 1500);
    const SUB_RETRY_TRIES = envNum('SUB_RETRY_TRIES', 5);
    // Prefer the iterative NETWORK lookup (crosses the mesh, escapes the cold
    // synaptome's local minima); fall back to findKClosest. Normalize through
    // Promise.resolve so an adapter that returns a value SYNCHRONOUSLY (or throws)
    // is handled identically to an async one — same tolerance _rootHint_ relies on.
    const resolver = (typeof this.dht.lookup === 'function')
      ? () => this.dht.lookup(topicBig)
      : (typeof this.dht.findKClosest === 'function')
        ? () => this.dht.findKClosest(topicBig, 1)
        : null;
    if (!resolver) return;
    // ONE BUDGET PER COLD CYCLE + GENERATION TOKEN (council bounds, 4.76.1).
    // repairPlane re-enters _sendSubscribe every renewFastMs (~5s) while a burst still
    // has retries left — do NOT stack a second steer on a live cycle; the active
    // bounded budget continues (map presence == a live cycle). A same-topic RESUBSCRIBE
    // (after unwatch, which eagerly releases the entry) starts a fresh cycle whose gen
    // obsoletes any late timer still pending from the prior one.
    if (!this._coldSteerGen) this._coldSteerGen = new Map();
    if (this._coldSteerGen.has(topicBig)) return;                       // one budget per cold cycle
    const gen = (this._coldSteerSeq = (this._coldSteerSeq | 0) + 1);
    this._coldSteerGen.set(topicBig, gen);
    const mine = () => this._coldSteerGen.get(topicBig) === gen;        // false once superseded/released
    const release = () => { if (mine()) this._coldSteerGen.delete(topicBig); };
    const wants = () => !this._stopped && (this.mySubscriptions.has(topicBig) || this._hostedTopics.has(topicBig) || this._backupTopics.has(topicBig));
    const reschedule = (n) => {
      if (n + 1 < SUB_RETRY_TRIES && wants() && mine()) { const t = setTimeout(() => attempt(n + 1), SUB_RETRY_MS); if (t && typeof t.unref === 'function') t.unref(); }
      else release();                                                   // budget spent / unsubscribed / superseded → free the cycle
    };
    const attempt = (n) => {
      if (!wants() || !mine()) { release(); return; }          // unsubscribed or superseded → stop + free
      const probe = Promise.resolve().then(resolver).then((r) => {
        if (r && Array.isArray(r.path)) return r.path.length ? r.path[r.path.length - 1] : null;  // lookup: { path }
        if (Array.isArray(r)) return r.length ? r[0] : null;                                       // findKClosest: [ids]
        return null;
      });
      Promise.race([
        probe,
        new Promise((res) => { const t = setTimeout(() => res(null), SUB_LOOKUP_MS); if (t && typeof t.unref === 'function') t.unref(); }),
      ]).then((id) => {
        if (!wants() || !mine()) { release(); return; }
        let done = false;                                      // DONE = pinned to a node closer-or-equal to the true root (not merely "has a pin" — a pin to a FARTHER decoy is the self-root-split strand we must correct)
        if (id != null) {
          try {
            const b = idBig(id);
            if (b === this.nodeId) done = true;                // we are the terminus — greedy already lands here
            else {
              const pin = this._upstream.get(topicBig) || [];
              if (pin.length) {
                let closer = true; try { closer = (b ^ topicBig) < (idBig(pin[0]) ^ topicBig); } catch { closer = true; }
                if (closer) this._emitSubscribe(topicBig, [lc(idHex(b))]);   // pinned to a FARTHER node → steer toward the true root
                else done = true;                              // pin already closer-or-equal to the true root → correctly seated
              } else this._emitSubscribe(topicBig, [lc(idHex(b))]);          // unpinned → steer toward the true root
            }
          } catch { /* */ }
        }
        if (!done) reschedule(n);                              // timeout/miss/steered → try again until correctly seated or budget spent
        else release();                                        // correctly seated → free the cycle
      }).catch(() => reschedule(n));
    };
    attempt(0);
  }

  // A subscriber must not renew forever toward a corpse.
  //
  // _upstream is the pin — the relay we renew toward, written by _onDeliver from
  // the DELIVER `from`. Until v4.58.0 exactly two things dropped it:
  // pubsubPeerDied (fires only for a peer we hold a CHANNEL to) and role
  // teardown. A relay reached through ROUTING can die with neither firing: no
  // channel closes, so pubsubPeerDied is silent, and _emitSubscribe stamps the
  // renewal obligation discharged the moment the send is on the wire. The pin
  // then outlives its target and nothing in the process can learn otherwise —
  // worse, `attached` stays true, so the adaptive interval BACKS OFF toward
  // RENEW_MS while reaching nobody. Only a reload recovered it, because a fresh
  // peer starts with an empty _upstream (David, 2026-08-01, wedged axona.chat
  // window; fence_subscribe_unpin).
  //
  // The assumption this corrects is stated in pubsubPeerDied's own header: "the
  // next renewal routed toward it is popped at the live terminal ('reroute') and
  // re-seats at the true root". True only when the via chain REACHES a live
  // node. When the pinned relay is simply gone the SUB exhausts in the mesh, no
  // terminal is reached, and nobody pops anything.
  //
  // Recovery is deliberately IDENTICAL to pubsubPeerDied's — drop the pin, snap
  // the interval to the floor, null the stamp — so remote death heals exactly
  // the way local death already does, on a path that has been in production
  // since 2026-07-13 rather than a second one invented here.
  //
  // This is only expressible now: _route discarded routeMessage's promise until
  // v4.57.0 and did not classify it until v4.58.0. Before this week a failed
  // renewal returned undefined and there was nothing to check.
  _unpinIfWaypointDead(topicBig, deadHex, sent) {
    const declares = this.dht?.verdictsSupported;
    Promise.resolve(sent).then((r) => {
      const v = dispatchVerdict(r, declares);
      if (v === 'violation') {
        this._log('error', 'pubsub:dispatch-contract-violation', {
          topic: idHex(topicBig).slice(0, 12), peer: deadHex.slice(0, 12),
          detail: 'adapter declares verdictsSupported but returned no verdict on SUB',
        });
      }
      // ONLY an explicit routing verdict of failure unpins. 'unsupported' and
      // 'violation' mean "no evidence", and unpinning on no evidence would
      // re-home every healthy subscriber on every non-reporting adapter on its
      // very first renewal. See dispatch.js on why that is the same fail-closed
      // rule that makes 'consumed' the only thing which credits a replica.
      if (v !== 'failed') return;
      const up = this._upstream.get(topicBig);
      if (!up || up[0] !== deadHex) return;   // a DELIVER re-homed us mid-flight
      this._upstream.delete(topicBig);
      const s = this.mySubscriptions.get(topicBig);
      if (s) { s.interval = this.renewFastMs; s.lastRenewSent = null; }  // null = 'renew now', NOT a time (C2)
      // THE ROLE STAMP TOO. _emitSubscribe stamps role.sync.lastRenewAt for every
      // role, and OBLIGATIONS reads that stamp for CHILD, BACKUP and HOLDER — so
      // resetting only the app subscription left every RELAY role reading
      // DISCHARGED after a renewal that reached nobody. That is this file's own
      // stated defect, left standing in the other half of the same funnel because
      // I scoped it out as "keep it minimal" (Aster, council seq 110). Same
      // sentinel, same meaning: null is 'renew now', never a time (C2).
      const role = this.axonRoles.get(topicBig);
      if (role?.sync) role.sync.lastRenewAt = null;
      this._log('info', 'pubsub:upstream-unpinned', {
        topic: idHex(topicBig).slice(0, 12), was: deadHex.slice(0, 12),
        detail: 'renewal did not reach its pinned waypoint — re-homing unpinned',
      });
    }).catch(() => {});   // _route cannot reject (v4.57.1); belt and braces
  }
  _emitSubscribe(topicBig, via) {
    const role = this.axonRoles.get(topicBig);
    const sub  = this.mySubscriptions.get(topicBig);
    const latest = !!(sub && sub.replayLatest);   // since:'latest' — newest entry rides this DELIVER, regardless of age
    // The dispatch outcome is RETURNED, not discarded: _sendSubscribe is the only
    // caller that knows whether the via it handed us came from the _upstream pin,
    // so it is the only one that can act on a failure. See _unpinIfWaypointDead.
    // THE DECLARATION (Topic Lifetime 4.3, armed only): a seat is exactly one of
    // three kinds. A reader (this node's own sub/host, or any SUB that declares
    // nothing) counts 1; a child relay declares its own demand; a standby
    // declares itself and counts 0, naming the generation it was appointed to.
    // Reader takes precedence over child over standby, so a backup that also
    // relays or reads is never counted at 0.
    let decl = {};
    // THE ATTACHMENT NONCE (Topic Lifetime 4.1; Aster 0cfdd82d TL-B07, armed
    // only): every SUB this node sends carries a fresh nonce, and only a
    // DELIVER that echoes this node's current or previous nonce is an
    // AUTHORIZED attachment transition (a reply to our own request); a DELIVER
    // without it may advance the attachment forward within the current root
    // and never switch roots. Kept on the subscription (a reader) or on the
    // role's sync ledger (a relay renewing upstream).
    if (this._topicLifetime) {
      const b = new Uint8Array(8); globalThis.crypto.getRandomValues(b);
      const nonce = Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
      // LOCAL REQUEST ORDER (Aster 535a6741 TL-B11): each nonce carries this
      // node's attempt number for the topic; a reply commits a selection only
      // if its attempt is NEWER than the last committed one, so a delayed reply
      // to an older request never replaces a newer committed selection, and a
      // repeated reply to the committed attempt is data only. One record per
      // topic (TL-B13), whatever duty the SUB serves.
      if (!(role && role.isRoot)) {
        const a = this._attach.get(topicBig) || { gen: null, from: null, nonce: null, seq: 0, attempts: new Map(), committed: 0 };
        a.nonce = nonce; a.seq = (a.seq | 0) + 1;
        a.attempts.set(nonce, a.seq);
        while (a.attempts.size > this._attachWindow) a.attempts.delete(a.attempts.keys().next().value);   // the oldest attempt falls off
        this._attach.set(topicBig, a);
        decl = { attach: nonce };
      }
    }
    if (this._topicLifetime && role && !role.isRoot && !sub && !this._hostedTopics.has(topicBig)) {
      if (role.subscribers.size > 0) decl = { ...decl, demand: this._roleDemand(role) };
      else if (role.backupOf !== null || this._backupTopics.has(topicBig)) decl = { ...decl, standby: true, ...(role.standbyGen ? { gen: { ...role.standbyGen } } : {}) };
    }
    const sent = this._send(T.SUB, {
      topicId: idHex(topicBig), via, subscriberId: idHex(this.nodeId), ...decl,
      // THE SINCE-ALL REPLAY (dual-root 4(d) step 5): the first merge-bearing SUB
      // asks for everything, so the demoted loser converges to the winner's
      // state as its child — a child's ordinary since is its own high water, and
      // the winner's older unique history sits below it. One shot, then ordinary.
      since: role?.merge?.completing?.sinceAll ? 0 : this._sinceFor(topicBig),
      hw: role ? this._highWater(role) : 0,   // a cache-bearing relay advertises its history (§6)
      lw: role ? this._lowWater(role) : 0,    // …and its OLDEST stamp, so a root missing the pre-transition half pulls it
      latest,
      // 3d: an unpinned sender says so; via alone cannot (an unpinned SUB with a
      // warm hint names it in via, exactly as a pinned SUB names its pin).
      ...(this._attachEcho && !((this._upstream.get(topicBig) || []).length) ? { unpinned: true } : {}),
      // 6b: the sender's failure domain, so a root can tell a successor on its own host.
      ...(this._successorGate ? { fd: this._fdBlock() } : {}),
      // 6c: the standing lease this subscription or relay role carries upward.
      ...((st) => (st > 0 ? { standing: st } : {}))(this._standingForSub(role, sub)),
      // COMPLETION IS CORRELATED (dual-root 4(d)): while this loser is completing a
      // handover, every SUB carries the merge block; an ordinary renewal completes nothing.
      ...(role?.merge?.completing ? { merge: { corr: role.merge.completing.corr, winner: role.merge.completing.winner, winnerEpoch: role.merge.completing.winnerEpoch, loserEpoch: role.merge.completing.loserEpoch, hash: role.merge.completing.hash } } : {}),
    });
    if (role?.merge?.completing?.sinceAll) role.merge.completing.sinceAll = false;
    // D0 / M4 COMPLETION STAMP. The renewal obligation (CHILD / BACKUP / HOLDER /
    // APP_SUB in OBLIGATIONS) is discharged HERE — after the SUB is on the wire,
    // not when the tick decided to try. Placed in _emitSubscribe rather than at
    // the three refreshTick call sites because this is the single funnel they all
    // pass through, so a future caller cannot forget to stamp.
    const nowAt = this._now();
    if (role) role.sync.lastRenewAt = nowAt;
    if (sub)  sub.lastRenewSent     = nowAt;
    // One-shot: 'latest' delivers the current value once at subscribe, not on
    // every renewal — clear the flag after this first emit.
    if (latest) sub.replayLatest = false;
    return sent;
  }

  // ── public API (contract surface) ────────────────────────────────────

  // Outstanding durability obligations: messages this node stamped whose cohort
  // dispatch has not yet been verified. leave() drains on THIS, never on local
  // delivery — seeing your own message says the root has it, not that anyone
  // else does.
  durabilityPending() { return this._durability.pending(); }

  // FINISHED and not durable: the attempt budget ran out, or there was no cohort
  // at all (a singleton root holding the only copy). Terminal, so leave() does
  // not wait on it — but an operator should see it, because it is the honest
  // count of history this node alone is carrying.
  durabilityUndurable() { return this._durability.undurable(); }

  // Route the UN-stamped publish toward the topic's root; root stamps it. Sent
  // SYNCHRONOUSLY and immediately: via the warm true-root hint if we have one (so
  // publisher + subscribers converge on the same root), else greedy ([]) toward the
  // bare topic id. _rootHint_ refreshes the hint in the background — never blocking
  // the publish on a slow live-mesh lookup.
  pubsubPublish(topicId, json, meta = {}) {
    const hint = this._rootHint_(topicId);
    this._disc(topicId, 'pub-root', { hint: hint ? String(hint).slice(0, 12) : null });
    // Retain briefly so a publish that stranded on the greedy walk (hint not yet
    // warm) is re-sent toward the true root the moment the background lookup
    // resolves — a one-shot publish never re-routes on its own, so a cold-hint
    // strand = a lost message. Idempotent: the root dedups by msgId.
    if (!this._pendingPub) this._pendingPub = new Map();
    // Keyed by (topic, msgId): two quick publishes to the SAME topic don't
    // overwrite each other's pending retry, and (4.156.0) one body published to
    // SEVERAL topics — same msgId on each, since msgId carries no topic — keeps
    // one entry per topic. Each message on each topic is independently retried.
    let pmsgId = null; try { pmsgId = JSON.parse(json)?.msgId ?? null; } catch { /* opaque body */ }
    const via = this._pubVia(topicId);
    if (pmsgId) this._pendingPub.set(pendingKey(topicId, pmsgId), { topicBig: topicId, msgId: pmsgId, json, at: this._now(), tries: 0, via: via[0] ?? null });
    this._send(T.PUB, { topicId: idHex(topicId), via, json });
    this._latStage(pmsgId, 'pub:send');
    // Early re-sends — ONE plan, ONE pump (v4.25.0, Phase 6): a cold publisher
    // (not yet integrated) front-loads burst waves while its table warms; a WARM
    // first publish to a topic gets one quick re-send so a just-formed tree still
    // catches it; subsequent warm publishes go back to a single send. Same quench
    // as the tick retry: the pending entry vanishing on observation (I-9).
    if (pmsgId) {
      const gaps = this._earlyResendPlan(this._isColdPublisher(), !this._publishedTopics.has(topicId));
      if (gaps.length) this._earlyResendPump(topicId, pmsgId, gaps);
      this._publishedTopics.add(topicId);
    }
    return meta.postHash || '';
  }

  pubsubSubscribe(topicId, opts = {}) {
    const seeded = this._lastSeenTsByTopic.get(topicId);
    const since  = Number.isFinite(seeded) ? seeded : this._now();
    // since:'latest' → carry a replayLatest flag so the root replays its newest
    // cache entry regardless of age (the ts-floor can't express "newest"). Sticky
    // across renewals (re-delivery is deduped); cleared by a later non-latest sub.
    this.mySubscriptions.set(topicId, {
      // C1: createdAt is the ACTIVATION time and is never rewritten. lastRenewSent
      // is reset to null by pubsubPeerDied to force an immediate re-emit, so it
      // cannot double as the birth time — without this, a subscription whose first
      // re-emit after upstream death never lands reads as pressure 0 forever.
      createdAt: this._now(),
      since, lastRenewSent: this._now(), interval: this.renewFastMs,
      replayLatest: !!opts.replayLatest,
      standing: !!opts.standing,   // 6c: this subscription declares a standing lease (standingLease only)
    });
    // If this node already HOLDS the topic's cache (it is the root, or a
    // cache-bearing relay), no wire replay can serve it: the outgoing SUB
    // carries since=high-water (§6 — a holder never re-pulls history it already
    // stores), and a root's own SUB self-loops without seating. Replay the local
    // cache straight to the app against the app-level floor — without this, a
    // since:'all' subscriber that happens to be the topic's root receives zero
    // of the history it is itself storing. Idempotent (exactly-once app dedup).
    const role = this.axonRoles.get(topicId);
    if (role) this._replayLocal(role, since, !!opts.replayLatest);
    this._sendSubscribe(topicId);
  }

  pubsubUnsubscribe(topicId) {
    this.mySubscriptions.delete(topicId);
    if (!this.axonRoles.has(topicId)) this._attach?.delete(topicId);   // the attachment belongs to the topic; a remaining relay role keeps it
    this._coldSteerGen?.delete(topicId);   // release any live cold-steer cycle so a resubscribe starts clean
    const via = this._upstream.get(topicId) || [];
    this._send(T.UNSUB, { topicId: idHex(topicId), via, subscriberId: idHex(this.nodeId) });
    this.pubsubResetTopicConsumption(topicId);
  }

  // ── Demand-driven metrics ────────────────────────────────────────────
  // The peer registers a publisher that turns (dataTopicIdHex, snapshot) into a
  // publish to metricTopic(dataTopicId). Kept out of the kernel so the kernel
  // never needs an author key — the snapshot is published like any other message.
  setMetricsPublisher(fn) { this._metricsPublisher = (typeof fn === 'function') ? fn : null; }

  // Request metrics for a DATA topic: start a renewable lease toward its root.
  // Idempotent; renewed on the refresh tick. (The peer calls this when the app
  // subscribes to metricTopic(dataTopicId).)
  pubsubMetricsOn(dataTopicBig) {
    if (!this.myMetricsRequests.has(dataTopicBig)) this.myMetricsRequests.set(dataTopicBig, { lastSent: 0 });
    this._sendMetricsOn(dataTopicBig);
    this.myMetricsRequests.get(dataTopicBig).lastSent = this._now();
  }
  // Stop wanting metrics for a topic (lease lapses at the root → it stops publishing).
  pubsubMetricsOff(dataTopicBig) { this.myMetricsRequests.delete(dataTopicBig); }

  // Route a METRICSON toward the data topic's root (lookup-assisted, like SUB).
  _sendMetricsOn(dataTopicBig) {
    const hint = this._rootHint_(dataTopicBig);
    this._send(T.METRICSON, { topicId: idHex(dataTopicBig), via: hint ? [hint] : [], requesterId: idHex(this.nodeId) });
  }

  // Publish one metric snapshot for a rooted topic, throttled to METRICS_PUB_MS
  // (callers may fire on any trigger — the tick, or a just-armed lease — and the
  // throttle keeps the net cadence). Advisory: never throws.
  _publishMetricSnapshot(topicBig, role, now) {
    if (!this._metricsPublisher || !role.isRoot) return;
    if (now - role.metricsLastPub < METRICS_PUB_MS) return;
    role.metricsLastPub = now;
    const snap = { v: 1, topic: idHex(topicBig), ts: now, by: idHex(this.nodeId),
      current_count: role.cache.length, seq: role.seq,
      subscribers: role.subscribers.size, bytes: role.cacheBytes,
      publishes: role.publishes ?? 0 };
    try { const p = this._metricsPublisher(idHex(topicBig), snap); if (p && typeof p.catch === 'function') p.catch(() => {}); }
    catch { /* advisory — never let a metrics publish break the caller */ }
  }

  pubsubResetTopicConsumption(topicId) {
    // "Consumed nothing" → seed the since-floor to 0 so a following subscribe
    // replays the FULL history (since:'all'). MUST NOT delete the entry: a
    // missing _lastSeenTsByTopic makes pubsubSubscribe fall back to since=now()
    // (live tail), which silently defeats since:'all' (the live backlog/gap
    // recover-0% bug — the root then filters out everything before now).
    this._lastSeenTsByTopic.set(topicId, 0);
    this._upstream.delete(topicId);
    const prefix = topicId.toString(16) + ':';
    for (const k of this._appDelivered.keys()) if (k.startsWith(prefix)) this._appDelivered.delete(k);
  }

  pubsubHost(topicId) {
    // REGION ROLES: hosting holds the topic, so it is a role (David 2026-11-13,
    // answer 1). peer.host() throws before this; this is the backstop.
    if (this._regionIneligible(topicId)) { this._regionRefuse('host', topicId); return false; }
    this._hostedTopics.add(topicId);
    // Participate so the node won't be torn down and can root the topic if closest.
    // Route the announce through _sendSubscribe (lookup-assisted → the true root, and
    // advertises our high-water for §6 PULLUP) rather than a bare greedy via:[] — the
    // bare send stranded the initial host announce until the next refreshTick healed it
    // (the tick already renews hosts via _sendSubscribe). v4.10.1.
    this._sendSubscribe(topicId);
  }
  pubsubUnhost(topicId) {
    this._hostedTopics.delete(topicId);
    this._coldSteerGen?.delete(topicId);   // release any live cold-steer cycle
    const role = this.axonRoles.get(topicId);
    if (role) { const me = lc(idHex(this.nodeId)); role.subscribers.delete(me); role.children.delete(me); }
  }
  pubsubHostKeyspace(on = true) { this._hostKeyspace = !!on; }

  // Route the kill (tombstone) toward the topic's root EXACTLY like a publish:
  // via the warm true-root hint if we have one, else greedy. A kill is a one-shot
  // routed message — without the hint it strands on the greedy walk just as a cold
  // publish does, and (unlike a renewed subscribe) never re-routes on its own, so a
  // stranded kill = a tombstone that never reaches subscribers (the ~30% "kill not
  // received" flake). Retain it briefly so the background lookup re-sends it toward
  // the true root once resolved. Idempotent — the root dedups the tombstone by msgId.
  pubsubKill(topicId, kill) {
    const via = this._pubVia(topicId);                  // 4.154.0: the hint, or bare when pubHintLive says not to pin
    if (!this._pendingKill) this._pendingKill = new Map();
    if (kill?.msgId) this._pendingKill.set(pendingKey(topicId, kill.msgId), { topicBig: topicId, msgId: kill.msgId, kill, at: this._now(), tries: 0, via: via[0] ?? null });
    this._send(T.KILL, { topicId: idHex(topicId), via, kill });
  }
  // pubsubUnpub() — REMOVED v4.3.0 (decision 2026-06-25: keep kill, drop unpub)
  pubsubTouch(topicId, touch) { const hint = this._rootHint_(topicId); this._send(T.TOUCH, { topicId: idHex(topicId), via: hint ? [hint] : [], touch }); }

  requestPull(topicId, postHash = null, { timeoutMs = 1000 } = {}) {
    const corrId = idHex(this.nodeId).slice(0, 8) + ':' + (++this._pullSeq);
    // Route toward the true root via the warm lookup-assist hint (like publish/kill),
    // not a bare greedy via:[] — a pull that strands on a local minimum reaches a
    // non-cohort node and returns null (a false "no message") even though the cohort
    // holds it. The hint seeds the walk at the topic-closest node it can serve. v4.10.1.
    const hint = this._rootHint_(topicId);
    return new Promise((resolve) => {
      // Q1: a read must say WHICH kind of nothing it got. Resolving null here made
      // a timeout indistinguishable from a responder that holds nothing and from an
      // unparseable reply — three facts, one value — and every consumer above then
      // manufactured a confident negative from it. See test/fence_pull_outcome.mjs.
      const timer = setTimeout(() => { this._pending.delete(corrId); resolve({ kind: 'timeout', timeoutMs }); }, timeoutMs);
      if (typeof timer.unref === 'function') timer.unref();
      // Store the requester alongside corrId: the PULL/PULLRESP pair is (corrId,
      // requesterId), not corrId alone. _onPullResp requires the response's
      // requesterId to fold to this so a locally-routed response carrying a
      // FOREIGN requesterId cannot settle our read (Aster, council d17ece0b).
      this._pending.set(corrId, { resolve, timer, requesterId: this.nodeId });
      this._send(T.PULL, { topicId: idHex(topicId), via: hint ? [hint] : [], corrId, postHash: postHash || null, requesterId: idHex(this.nodeId) });
    });
  }
  // Enumerate the topics THIS node currently roots, each with a locally-computed
  // metric snapshot. The producer side of the derived-metric-topic convention: an
  // infrastructure root walks this on a timer and republishes each to metricTopic(T).
  // (Re-added in v4.10.1 — the routing-only clean break (v3.12) dropped it, silently
  // killing all metrics on the 4.x line.) Under the v4.10.0 cohort model EVERY
  // co-hosting root publishes its own snapshot; `seq` and `current_count` converge
  // across the cohort (anti-entropy), while `subscribers` is this member's local
  // subset — the reader (peer.metrics) aggregates across the cohort.
  rootedTopics() {
    const out = [];
    const now = this._now();
    for (const [t, role] of this.axonRoles) {
      if (!role.isRoot) continue;
      // Recover the signed topic descriptor from the newest cached envelope (the role
      // holds only the topic id as a bigint). No cache → nothing to describe → skip.
      let descriptor = null;
      for (let i = role.cache.length - 1; i >= 0; i--) {
        try { const env = JSON.parse(role.cache[i].json); if (env && env.topic) { descriptor = env.topic; break; } } catch { /* */ }
      }
      out.push({
        topicId:       idHex(t),
        descriptor,                          // { region, owner, name, write } | null
        current_count: role.cache.length,    // messages currently in cache (swept of expired/killed)
        seq:           role.seq,             // message counter — dense per-topic high-water (monotonic)
        subscribers:   role.subscribers.size,// this cohort member's local subscriber subset
        bytes:         role.cacheBytes,      // live cached envelope bytes
        publishes:     role.publishes ?? 0,  // advisory throughput: distinct messages ever cached here
      });
    }
    return out;
  }

  onPubsubDelivery(cb) { this._deliveryCallback = cb; }
  setLogSink(fn) { this._logSink = (typeof fn === 'function') ? fn : null; }

  resetState() {
    // Every role leaves through _retireRole so a handler parked in its verify
    // await finds the mark when it resumes (Aster 87632cbb: a bare clear() left
    // the objects unmarked). In-tree this is reached only by a test; a runtime
    // caller would still owe quiescence for the writes it cannot mark.
    for (const [t, role] of [...this.axonRoles]) this._retireRole(t, role, 'reset');
    this.axonRoles.clear();
    if (this._tombAuthority) this._taReset();   // Phase 3 shadow: no role holds a body now — rebuild (no-op flag-off)
    this.mySubscriptions.clear();
    this._hostedTopics.clear();
    this._backupTopics.clear();
    this._lastSeenTsByTopic.clear();
    this._upstream.clear();
    this._rootHint.clear();
    this._pendingPub?.clear();
    this._coldSteerGen?.clear();
    this._lookupInflight?.clear();
    this._rootBeacons.clear();
    this._beaconSeen.clear();
    this._lastAnnounce?.clear();
    this._lastBeaconAt = 0;
    this._leftRecords?.clear();
    this._childCooldown?.clear();
    this._genHighWater?.clear();
    this._attach?.clear();
    this._appDelivered.clear();
    for (const p of this._pending.values()) clearTimeout(p.timer);
    this._pending.clear();
  }

  _log(level, event, ctx) {
    if (this._logSink) { try { this._logSink(level, 'pubsub:' + event, ctx); } catch { /* sink threw */ } }
  }

  // Per-stage delivery-latency trace (diagnostic, David 2026-08-30). NO-OP unless
  // LAT_TRACE=1, so the live fleet's behaviour is unchanged. Emits one log per
  // stage keyed by msgId: t = wall (Date.now, joined across hosts by the harness
  // offsets), mono = process-local monotonic (exact same-process deltas). The
  // analyzer reconstructs, per msgId, pub:built → pub:send → root:recv/fanout →
  // sub:recv → deliver:app → deliver:cb to locate where the 1.7s median lives.
  _latStage(msgId, stage) {
    if (!this._latTrace || !msgId) return;
    this._log('info', 'lat-stage', { msgId, stage, t: Date.now(), mono: globalThis.performance?.now?.() ?? 0 });
  }

  // Root-registration DISCRIMINATOR (Aster/Vega/Orion, 2026-08-30). Same
  // LAT_TRACE gate. Captures the SUB-resolved root, PUB-resolved root, self-root
  // events, and the true root's live fanout membership so the probe can tell
  // apart the three divergence mechanisms (self-root split / asymmetric greedy
  // termination / migration without handoff) and prove whether a SUB that
  // reaches the true root is actually recorded in its fanout.
  _disc(topicIdBig, event, extra = {}) {
    if (!this._latTrace) return;
    let t = null; try { t = topicIdBig?.toString(16)?.slice(0, 12) ?? null; } catch { /* */ }
    this._log('info', 'disc', { t, ev: event, self: idHex(this.nodeId).slice(0, 12), ...extra });
  }

  // Paired per-hop DELIVER telemetry (council 73db20f0/e084c12f, David-approved
  // 2026-09-01). Same LAT_TRACE gate + lat-stage channel as _latStage, so the
  // relay-disc capture ingests them unchanged. A tx with a matching rx (by
  // hopAttemptId) crossed the hop; an ok-write tx with NO matching rx is silent
  // transport loss — the numerator the push-loss diagnosis needs. writeOutcome
  // segregates local pre-send failure (channel-closed/write-error/no-route) from
  // that silent loss. hopIdx gives the per-hop denominator so route length is not
  // inferred from surviving paths (survivorship bias). msgIds bounded for size.
  _deliverHopTx(msgIds, hopAttemptId, hopIdx, fromHex, toHex, writeOutcome, reason) {
    if (!this._latTrace) return;
    this._log('info', 'lat-stage', { stage: 'deliver:hop_tx', hopAttemptId, hopIdx, from: fromHex, to: toHex, writeOutcome, reason: reason ?? null, msgIds, t: Date.now(), mono: globalThis.performance?.now?.() ?? 0 });
  }

  _deliverHopRx(msgIds, hopAttemptId, hopIdx, fromHex, toHex) {
    if (!this._latTrace) return;
    this._log('info', 'lat-stage', { stage: 'deliver:hop_rx', hopAttemptId, hopIdx, from: fromHex, to: toHex, msgIds, t: Date.now(), mono: globalThis.performance?.now?.() ?? 0 });
  }

  // EDGE-JOIN RECEIPT (Aster c755397a, David-approved 2026-09-01). The plain sub:recv
  // proved a node received a message but not WHICH EDGE carried it, so the analyzer
  // could not separate forwarding loss from tree divergence. This carries the upstream
  // sender (`from`) and this receiver (`to`), so the ACTUAL delivery graph is
  // reconstructable and joinable to the fanout-ledger's BELIEVED parent/child edges.
  // Same LAT_TRACE gate; byte-identical when off.
  _edgeRecv(msgId, fromHex) {
    if (!this._latTrace || !msgId) return;
    this._log('info', 'lat-stage', { stage: 'sub:recv', msgId, from: fromHex ?? null, to: idHex(this.nodeId), proc: this._procNonce, t: Date.now(), mono: globalThis.performance?.now?.() ?? 0 });
  }

  // PUBLISH-TIME ROOT IDENTITY (Aster c755397a, David-approved 2026-09-01). Emitted by
  // the node that INGESTS a publish as root — an authoritative, non-inferred binding of
  // "this node rooted THIS publish" (msgId = H(payload incl nonce), so msgId is the
  // publish-instance key). Two root:origin rows for one msgId = two nodes independently
  // rooted the same publish = GENUINE root-set divergence (definitionally same nonce),
  // distinct from a re-fanout relay reading as rootless. Lets the analyzer report the
  // distribution of true origin roots per message. Same LAT_TRACE gate.
  _rootOrigin(msgId, epoch) {
    if (!this._latTrace || !msgId) return;
    this._log('info', 'lat-stage', { stage: 'root:origin', msgId, root: idHex(this.nodeId), epoch: Number.isFinite(epoch) ? epoch : null, proc: this._procNonce, t: Date.now(), mono: globalThis.performance?.now?.() ?? 0 });
  }

  // TRANSITION LEDGER emit (Part B, spec v2). Two independent one-way records the
  // analyzer joins on (msgId, edgeAttemptId): a SENDER row per intended downstream edge
  // carrying the queue-boundary timings and the classified outcome, and a RECEIVER row
  // per arrival. Plus an end-of-run manifest so a missing tail row is distinct from a
  // lost frame. Every row carries the run/epoch frame + process nonce + a monotonic seq.
  // This replaces the void-prone tx/rx hop pairing (which conflated send-resolved with
  // received): here send-outcome is recorded at the sender and arrival is recorded
  // independently at the receiver, never inferred from the request/reply resolution.
  _ledgerFrame() {
    return { runId: this._runId, epoch: this._membershipEpoch, digest: this._membershipDigest,
             proc: this._procNonce, seq: (this._ledgerSeq = (this._ledgerSeq | 0) + 1) };
  }
  // NODE-START census row (David 2026-09-01): a node records the ephemeral transport id
  // it computed at startup, so the harness harvests the closed-fleet census from the
  // files the nodes themselves generate — no precomputed keyset and no exception to the
  // never-persist-transport-id invariant (the id is ephemeral and lives only in this
  // run's diagnostic ledger). Emitted once, before this process's first ledger row.
  _nodeStartLedger() {
    if (!this._latTrace || this._nodeStartEmitted) return;
    this._nodeStartEmitted = true;
    this._log('info', 'lat-stage', { stage: 'node-start', transportId: idHex(this.nodeId),
      runId: this._runId, epoch: this._membershipEpoch, digest: this._membershipDigest,
      proc: this._procNonce, t: Date.now(), mono: globalThis.performance?.now?.() ?? 0 });
  }
  // Classify a transport.send resolution/rejection into the three send-outcome states
  // (Aster's review): not-attempted (never hit the wire) / attempted-failed (write
  // threw) / accepted (write went out — delivered-reply, no-reply, or downstream
  // handler-error). Rejection reasons come from wstransport (TRANSPORT_*).
  _txOutcome(ok, err) {
    if (ok) return { disposition: 'accepted', outcome: 'delivered-reply', reason: null };
    const m = String((err && (err.code || err.message)) || err || '');
    if (/NOT_STARTED|CHANNEL_CLOSED/.test(m)) return { disposition: 'not-attempted', outcome: 'channel-unavailable', reason: m };
    if (/WS write failed/.test(m))            return { disposition: 'attempted-failed', outcome: 'write-failed', reason: m };
    if (/TIMEOUT/.test(m))                    return { disposition: 'accepted', outcome: 'accepted-no-reply', reason: m };
    if (/remote handler error/.test(m))       return { disposition: 'accepted', outcome: 'handler-error', reason: m };
    return { disposition: 'attempted-failed', outcome: 'other', reason: m };
  }
  _txLedger(rec) {
    if (!this._latTrace || !rec || !rec.msgId) return;
    this._nodeStartLedger();
    this._log('info', 'lat-stage', { stage: 'tx-ledger', ...this._ledgerFrame(),
      msgId: rec.msgId, publishNonce: rec.publishNonce ?? null, edgeAttemptId: rec.edgeAttemptId ?? null,
      ordinal: rec.ordinal ?? 1, from: rec.from ?? idHex(this.nodeId), to: rec.to ?? null,
      enqueueT: rec.enqueueT ?? null, sendAttemptT: rec.sendAttemptT ?? null,
      disposition: rec.disposition ?? null, outcome: rec.outcome ?? null, reason: rec.reason ?? null,
      connId: rec.connId ?? null, hopIdx: rec.hopIdx ?? null,
      t: Date.now(), mono: globalThis.performance?.now?.() ?? 0 });
  }
  _rxLedger(rec) {
    if (!this._latTrace || !rec || !rec.msgId) return;
    this._nodeStartLedger();
    this._log('info', 'lat-stage', { stage: 'rx-ledger', ...this._ledgerFrame(),
      msgId: rec.msgId, publishNonce: rec.publishNonce ?? null, edgeAttemptId: rec.edgeAttemptId ?? null,
      from: rec.from ?? null, to: idHex(this.nodeId), role: rec.role ?? null, topicId: rec.topicId ?? null,
      t: Date.now(), mono: globalThis.performance?.now?.() ?? 0 });
  }
  // End-of-run completeness manifest: first/last seq + count for this process, so the
  // harvester distinguishes a truncated tail from a genuinely absent row. Call on shutdown.
  _ledgerManifest() {
    if (!this._latTrace) return;
    this._log('info', 'lat-stage', { stage: 'ledger-manifest', runId: this._runId, epoch: this._membershipEpoch,
      proc: this._procNonce, firstSeq: this._ledgerSeq ? 1 : 0, lastSeq: this._ledgerSeq | 0, count: this._ledgerSeq | 0,
      t: Date.now(), mono: globalThis.performance?.now?.() ?? 0 });
  }

  // Publish-time EXPECTATION LEDGER (combined Gate-4 item 3; Aster a87ad414;
  // DRAFT 2026-09-01 for David's review — gated but NOT yet approved for a deploy).
  //
  // WHY it fires here and not at root:fanout alone. A single root:fanout is ONE
  // branch transmission; the eligible recipient set of a publish is spread across
  // the whole delivery tree. So this stamps at EVERY fanning node (root and each
  // intermediate relay — _fanout is the one choke point they all pass through).
  // The union of these per-node ledgers reconstructs the tree, joined ACROSS nodes
  // by msgId (the stable cross-tree identity — node-local seq is NOT a join key).
  //
  // TREE POSITION AND DELIVERY OBLIGATION ARE SEPARATE FACTS (Aster 722f8464). A
  // node can be BOTH an intermediate forwarder AND a local app subscriber, so graph
  // leafhood — "a sub that is never a node" — does NOT equal the app-subscriber
  // denominator; it would silently drop subscribed forwarders. Two explicit fields:
  // per recipient edge, `child`=1 marks a relay-forwarding edge (0 = a terminal
  // leaf-subscriber edge); per node, `localDelivery`=1 marks that THIS node's own
  // app owes delivery. Reconciliation derives expected app recipients as
  // {child=0 recipient edges} ∪ {localDelivery=1 nodes}, deduped by nodeId — never
  // from leafhood. `parent` (this node's upstream) + node/seq/epoch separate seat
  // reattachments for the same topic.
  //
  // WHAT it records: per message x LOCAL subscriber, the lease state the fanning
  // node BELIEVED at send time — full-hex id (joins to deliver:app / sub:recv),
  // {since,lastRenewed}, lease age, whether the recipient is a child-relay edge, and
  // whether it is the sender we skip. Per node: localDelivery obligation, upstream
  // parent, and epoch/seq so a publish is pinned to the topology incarnation.
  //
  // WHAT it deliberately does NOT do: pre-filter exclusions. Expired-lease / self /
  // child-relay / sender-dedup are recorded as RAW state (+ dropMs threshold), so
  // the reconciliation analyzer applies the DECLARED exclusion policy transparently
  // instead of the kernel silently dropping recipients from the denominator. Its
  // divergence from the harness's ground-truth subscribe log is the signal that
  // localizes loss to BEFORE fanout (eligible but absent here) vs AFTER (present
  // here, no deliver:app). Same LAT_TRACE gate; byte-identical when off; bounded by
  // maxDirect recips per node.
  _fanoutLedger(role, msgId, excludeHex) {
    if (!this._latTrace || !msgId || !role) return;
    const now = this._now();
    const recips = [];
    for (const [subHex, sub] of role.subscribers) {
      recips.push({
        sub: subHex,                                       // FULL hex — joins to deliver:app / sub:recv
        since: sub?.since ?? 0,
        lastRenewed: sub?.lastRenewed ?? 0,
        leaseAgeMs: now - (sub?.lastRenewed ?? 0),         // EXPIRED iff leaseAgeMs > dropMs
        child: role.children?.has(subHex) ? 1 : 0,         // 1 = aggregates a sub-tree (not a leaf app-sub)
        excludedSender: (excludeHex && subHex === excludeHex) ? 1 : 0,   // the sender this fanout skips
      });
    }
    this._log('info', 'lat-stage', {
      stage: 'fanout-ledger',
      msgId, proc: this._procNonce,                                               // STABLE cross-tree join key (same on every node)
      topicId: idHex(role.topicId),
      node: idHex(this.nodeId),                            // FULL hex — the fanning node
      isRoot: role.isRoot ? 1 : 0,
      localDelivery: this.mySubscriptions?.has(role.topicId) ? 1 : 0,  // THIS node's own app owes delivery — the dual-role field (Aster 722f8464)
      parent: (this._upstream?.get(role.topicId) || [])[0] || null,    // upstream seat this node renews toward — separates reattachments (null at root)
      epoch: Number.isFinite(role.epoch) ? role.epoch : null,   // seat generation — meaningful at isRoot:1 (0 on relays)
      seq: Number.isFinite(role.seq) ? role.seq : null,
      dropMs: this.dropMs,                                 // analyzer classifies expiry with the SAME threshold
      n: recips.length,
      recips,
      t: Date.now(), mono: globalThis.performance?.now?.() ?? 0,
    });
  }
}

// ── Phase 2 assembly ────────────────────────────────────────────────────
// The four concern modules contribute their methods to the prototype; `this`
// is the manager everywhere, and all state stays on the manager façade (the
// same pattern as rootClaim.js, which owns the isRoot transitions).
Object.assign(
  AxonaManager.prototype,
  topicStoreMethods,     // cache, tombstones, exactly-once app delivery
  rootElectionMethods,   // beacons, hints, self-verification, liveness
  repairPlaneMethods,    // the tick scheduler, retries, replication, departure
  wireHandlersMethods,   // routed handlers + axon-tree mechanics
  syncEngineMethods,     // Phase 8: the ONE repair/durability sync operation + policy table
  writeFlightMethods,    // E3 (Dead-Root Eviction v0.3): ingest-ack write completion, receipt probe, evict + retry-promote
  tombstoneAuthWiringMethods,  // REF-1.1 S2.0c Phase 3: DEFAULT-OFF shadow observers (no-op unless the tombstoneAuth flag is set)
  mergeMachineMethods,   // dual-root reconciliation 4(d) (axona-docs 14a6bd8): the cut, the gate, the forward to the winner — behind mergeCapable
  topicLifetimeMethods,  // Topic Lifetime (axona-docs 11288d7): standby lease, termination, thin-branch step-down — behind topicLifetime
  successorGateMethods,  // Closer-Born v0.6 6b: an app-held root counts its current successors — behind successorGate
  holderProbeMethods,    // Closer-Born v0.6 3a: holder-first empty-root probe with role-less NACKs — behind holderProbe
  handoffBindingMethods, // Closer-Born v0.6 Part 7: the loser signs `handoff`; an armed candidate verifies — behind handoffBinding
  standingLeaseMethods,  // Closer-Born v0.6 6c: a standing topic's root lease — behind standingLease
  regionRolesMethods,    // David 2026-11-13: a role goes only to a node in the topic's region — behind regionRoles
);

export default AxonaManager;
