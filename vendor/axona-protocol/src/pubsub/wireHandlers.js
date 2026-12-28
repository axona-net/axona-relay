// wireHandlers.js — the WIRE plane (refactor Phase 2).
//
// Every routed-message handler and the axon-tree mechanics they drive:
// the topic-decision (handle/reroute/forward/reject), seating + delegation
// (widen-before-deepen), root ingress (verify → policy → stamp → fan out),
// stamped replay-up/handoff/replicate ingest, delivery + re-fan, replay,
// kills, pulls, and demand-driven metrics. Methods are mixed into
// AxonaManager.prototype; root-claim decisions delegate to rootClaim.js.

import {
  T, RENEW_MS, RENEW_FAST_MS, RENEW_BACKOFF, DROP_MS, ROOT_CLAIM_MS,
  ROOT_REPLICAS, BACKUP_EVICT_MS, CACHE_MAX, CACHE_BYTES, MAX_DIRECT,
  DELEGATE_BATCH, MAX_VIA, VIA_HOP_BUDGET, TTL_MS, APP_DEDUP_MAX, ADOPT_ACK_MS,
  PENDING_PUB_TTL_MS, PENDING_PUB_MAX_TRIES, COLD_BURST_TRIES,
  COLD_BURST_INTERVAL_MS, COLD_BURST_SLOW_TRIES, COLD_BURST_SLOW_INTERVAL_MS,
  COLD_PEER_THRESHOLD, FIRST_PUBLISH_RESEND_MS, REPLAY_CHUNK_BYTES,
  FUTURE_TOLERANCE_MS, BEACON_MS, BEACON_TTL_MS, BEACON_SEEN_MS,
  ROOT_VERIFY_FIRST_MS, ROOT_VERIFY_MS, ROOT_VERIFY_BATCH, METRICS_LEASE_MS,
  METRICS_PUB_MS, METRICS_COALESCE_MS, UNVERSIONED_ATTACH,
} from './constants.js';
import { idHex, idBig, lc, isHexId } from './ids.js';
import { utf8Bytes, wireEntryBytes, packWireParts, WIRE_PACK_BODY } from '../transport/wire.js';
// Step-down hold re-entry guard (see _holdIntercept, 4.102.0): how long a
// forward's return nonce is remembered, and how many may be outstanding.
// 4.160.0 REPLICATE DELTA: the eager (per-write) cohort replicate. Armed, it may
// send a credited replica only the messages newer than its last credited push.
const EAGER = Object.freeze({ eager: true });
const HOLD_REENTRY_MS = 10_000;
const HOLD_FWD_MAX    = 256;
const randomNonce = () => {
  const b = new Uint8Array(8); globalThis.crypto.getRandomValues(b);
  return Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
};
import { verifyEnvelope, checkFreshness } from './envelope.js';
import { makeMergeState } from './rootClaim.js';
import { authorAfter } from './topicStore.js';
import { verifyKill } from './kill.js';
import { deriveTopicIdBig } from './post.js';
import { signAckProof, verifyAckProof, PURPOSE, OP } from './ackProof.js';
import { shadowEnabled, registerFrame } from '../registry/index.js';

export const wireHandlersMethods = {
  _registerHandlers() {
    // REF-1.1 E2.1: the 19 routed pub/sub handlers register through the ONE
    // canonical door — registerFrame — not the raw this.dht.onRoutedMessage
    // primitive. `_frameDoor` is the always-built Boundary-1 registry (wiring +
    // shadow wrap + registry-owned mintLive certifier, built in the AxonaManager
    // ctor). Its wrap runs each handler verbatim unless the runtime shadow flag is
    // on (DEFAULT-OFF), so this path is byte-identical to the pre-E2.1 raw
    // registration; the door refuses AT REGISTRATION any wire no Boundary-1 row
    // declares (exit criterion 4). Each handler is bound to the manager `this` so it
    // always receives the manager and the same (p, m). The wire literal is passed
    // DIRECTLY at each site — the [V2] wire-literal gate forbids a variable wire, so
    // there is no on(type, fn) indirection. The registry is written as the EXPLICIT
    // canonical reference `this._frameDoor` at every site (not a `const reg` alias),
    // so the shared migration-aware ownership grammar recognizes each as a B1 door
    // (E2.1 council 389be28f / eb71240a). transportKind is OMITTED: every Boundary-1
    // row is a single-primitive bare-keyed routed wire.
    registerFrame(this.dht, T.SUB,          this._countIn(T.SUB, this._onSub.bind(this)),          { registry: this._frameDoor });
    registerFrame(this.dht, T.UNSUB,        this._countIn(T.UNSUB, this._onUnsub.bind(this)),        { registry: this._frameDoor });
    registerFrame(this.dht, T.PUB,          this._countIn(T.PUB, this._onPub.bind(this)),          { registry: this._frameDoor });
    registerFrame(this.dht, T.DELIVER,      this._countIn(T.DELIVER, this._onDeliver.bind(this)),      { registry: this._frameDoor });
    registerFrame(this.dht, T.ADOPT,        this._countIn(T.ADOPT, this._onAdopt.bind(this)),        { registry: this._frameDoor });
    registerFrame(this.dht, T.ADOPTACK,     this._countIn(T.ADOPTACK, this._onAdoptAck.bind(this)),     { registry: this._frameDoor });
    registerFrame(this.dht, T.MERGE_OFFER,  this._countIn(T.MERGE_OFFER, this._onMergeOffer.bind(this)),   { registry: this._frameDoor });
    registerFrame(this.dht, T.REPLAYACK,    this._countIn(T.REPLAYACK, this._onReplayAck.bind(this)),    { registry: this._frameDoor });
    registerFrame(this.dht, T.MERGE_CLOSED, this._countIn(T.MERGE_CLOSED, this._onMergeClosed.bind(this)),  { registry: this._frameDoor });
    registerFrame(this.dht, T.PULLUP,       this._countIn(T.PULLUP, this._onPullUp.bind(this)),       { registry: this._frameDoor });
    registerFrame(this.dht, T.HANDOFFACK,   this._countIn(T.HANDOFFACK, this._onHandoffAck.bind(this)),   { registry: this._frameDoor });
    registerFrame(this.dht, T.REPLAYUP,     this._countIn(T.REPLAYUP, this._onReplayUp.bind(this)),     { registry: this._frameDoor });
    registerFrame(this.dht, T.HANDOFF,      this._countIn(T.HANDOFF, this._onHandoff.bind(this)),      { registry: this._frameDoor });
    registerFrame(this.dht, T.REPLICATE,    this._countIn(T.REPLICATE, this._onReplicate.bind(this)),    { registry: this._frameDoor });
    registerFrame(this.dht, T.KILL,         this._countIn(T.KILL, this._onKill.bind(this)),         { registry: this._frameDoor });
    registerFrame(this.dht, T.INGESTACK,    this._countIn(T.INGESTACK, this._onIngestAck.bind(this)),    { registry: this._frameDoor });
    registerFrame(this.dht, T.RECEIPTPROBE, this._countIn(T.RECEIPTPROBE, this._onReceiptProbe.bind(this)), { registry: this._frameDoor });
    registerFrame(this.dht, T.RECEIPTNACK,  this._countIn(T.RECEIPTNACK, this._onReceiptNack.bind(this)),  { registry: this._frameDoor });
    registerFrame(this.dht, T.TOUCH,        this._countIn(T.TOUCH, this._onTouch.bind(this)),        { registry: this._frameDoor });  // no-op (peer.touch deprecated v4.3.0); kept for wire compat
    registerFrame(this.dht, T.PULL,         this._countIn(T.PULL, this._onPull.bind(this)),         { registry: this._frameDoor });
    registerFrame(this.dht, T.PULLRESP,     this._countIn(T.PULLRESP, this._onPullResp.bind(this)),     { registry: this._frameDoor });
    registerFrame(this.dht, T.ROOTBEACON,   this._countIn(T.ROOTBEACON, this._onRootBeacon.bind(this)),   { registry: this._frameDoor });
    registerFrame(this.dht, T.METRICSON,    this._countIn(T.METRICSON, this._onMetricsOn.bind(this)),    { registry: this._frameDoor });
    registerFrame(this.dht, T.TOPIC_TERMINATED, this._countIn(T.TOPIC_TERMINATED, this._onTopicTerminated.bind(this)), { registry: this._frameDoor });   // Topic Lifetime 4.5 (topicLifetime.js)
    registerFrame(this.dht, T.REHOME,       this._countIn(T.REHOME, this._onRehome.bind(this)),       { registry: this._frameDoor });   // Topic Lifetime 4.7 (topicLifetime.js)
  },

  // REF-1.1 S2 inspector: the Boundary-1 registry's shadow state. `built` is
  // whether the construction flag armed the registry; `rows` the table size;
  // `traces` a copy of the bounded trace ring (empty flag-off). Read by
  // smoke_boundary1_registry.mjs; no effect on dispatch.
  frameRegistryShadow() {
    return {
      built: !!this._frameRegistry,
      rows: this._frameRegistry ? this._frameRegistry.size() : 0,
      traces: this._frameTraces ? this._frameTraces.slice() : [],
    };
  },

  // REF-1.1 M1a: the single ingestion path for Boundary-1 shadow traces (the
  // registry sink calls this). Updates the MONOTONIC lifetime counters FIRST —
  // they survive ring eviction — then pushes into the bounded 1024-entry ring,
  // counting any eviction as `dropped`. Keeping ingestion in one named method
  // (vs. an inline sink closure) lets the canary regression drive it directly.
  // No effect on dispatch.
  _ingestFrameTrace(rec) {
    const L = this._frameLifetime;
    if (L) {
      L.total++;
      const v = rec && typeof rec.verdict === 'string' ? rec.verdict : 'unknown';
      L.verdicts[v] = (L.verdicts[v] || 0) + 1;
      const ty = rec && typeof rec.type === 'string' ? rec.type : 'unknown';
      L.byType[ty] = (L.byType[ty] || 0) + 1;
      const f = rec && Array.isArray(rec.faults) ? rec.faults : [];
      if (f.length) {
        for (const k of f) L.faultKinds[k] = (L.faultKinds[k] || 0) + 1;
        // M1c coverage split (council Decision 1, Aster/Vega): 'unbranded-source' is
        // a COVERAGE miss (the frame took the shadow no-op — no contract observed),
        // NOT a contract fault. A trace whose ONLY fault code is 'unbranded-source'
        // increments `unobserved`; anything else (schema/projection/variant/
        // unregistered) increments `faults`. They are mutually exclusive by
        // construction — _emitUnbranded emits ['unbranded-source'] alone, a certified
        // observation never carries it. Splitting is SAFE only because the canary
        // predicate's coverage gate (unobserved===0) keeps an all-unbranded window
        // failing; see frameRegistryCanaryVerdict.
        if (f.every((k) => k === 'unbranded-source')) L.unobserved++;
        else L.faults++;
      }
    }
    const b = this._frameTraces;
    if (b) { if (b.length >= 1024) { b.shift(); if (L) L.dropped++; } b.push(rec); }
  },

  // REF-1.1 M1 canary telemetry: the shadow INVARIANT counters the telemetry-only
  // canary reports over live traffic. These are the MONOTONIC lifetime tallies
  // maintained at ingestion (_ingestFrameTrace) — they DO NOT reset on ring
  // rollover, so a fault that scrolled out of the 1024-entry ring is still counted
  // (council F1: the ring suffix alone can report a clean window over a dirty one).
  // The invariant holds iff `faults === 0` and no verdict is 'threw' or
  // 'trace-fault'. `dropped` = ring evictions; `ringSize` = recent-sample window.
  // `built:false` means NOT ARMED — the canary must read it as not-ready, NEVER a
  // clean pass. Nothing here reads or changes dispatch.
  frameRegistrySummary() {
    const L = this._frameLifetime;
    if (!this._frameRegistry || !L) {
      return { built: false, observing: false, rows: 0, total: 0, faults: 0,
        unobserved: 0, covered: 0, dropped: 0,
        faultKinds: {}, verdicts: {}, byType: {}, ringSize: 0 };
    }
    return {
      built: true,
      // observing = the runtime shadow gate is ON, so the wrap actually emits
      // traces. built without observing is a BLIND window (council F1): the canary
      // verdict requires observing===true, not merely built. See
      // frameRegistryCanaryVerdict.
      observing: shadowEnabled(),
      rows: this._frameRegistry.size(),
      total: L.total,       // lifetime — survives rollover
      faults: L.faults,     // lifetime CONTRACT violations (M1c: excludes unbranded) — MUST be 0
      unobserved: L.unobserved,          // M1c: frames that took the unbranded no-op (coverage miss) — MUST be 0
      covered: L.total - L.unobserved,   // M1c: frames that reached a certified snapshot; covered===total to pass
      dropped: L.dropped,   // ring evictions since arm (observability)
      faultKinds: { ...L.faultKinds },
      verdicts: { ...L.verdicts },
      byType: { ...L.byType },
      ringSize: this._frameTraces ? this._frameTraces.length : 0,
    };
  },

  // Decide what a topic-targeted message (SUB/PUB) should do at this node.
  //   'handle'  — this is the node that should act on it (the via waypoint, or,
  //               for a bare-topic message, the routing terminus = the root)
  //   'reroute' — a via waypoint is gone / consumed → pop it and route on
  //   'forward' — keep routing (return falsy so the kernel forwards)
  //
  // Root-ness is decided by ROUTING, not by "do I host it": the node that hosts
  // a topic but is no longer the closest must NOT intercept bare-topic traffic.
  _topicDecision(payload, meta) {
    const via = Array.isArray(payload.via) ? payload.via : [];
    if (via.length) {
      if (idBig(via[0]) === this.nodeId) return this.axonRoles.has(idBig(payload.topicId)) ? 'handle' : 'reroute';
      return meta.isTerminal ? 'reroute' : 'forward';      // waypoint dead; I'm just closest to it
    }
    // Bare topic id → only the terminus handles. The closest reachable node roots
    // the topic whatever its region — region is a placement hint folded into the id,
    // never an eligibility gate. (UNARMED. With regionRoles armed a role goes only to a node in the topic's region: regionRoles.js, David 2026-11-13.)
    // The stop for an out-of-region terminal is in the handlers, at the birth
    // point, after the closer-root defer; routing itself compares no regions.
    if (!meta.isTerminal) return 'forward';
    return 'handle';
  },

  // ── SUBSCRIBE ────────────────────────────────────────────────────────
  // STEP-DOWN HOLD INTERCEPT (4.102.0). Runs FIRST in the SUB/PUB/KILL
  // handlers, before any closer-root correction, so the hold cannot be
  // bypassed (Aster dced6098). Applies to a BARE message (no via: this node is
  // its terminus) on a held topic this node is not root of:
  //   · PUB and KILL — whether or not a role exists. A held node does not ingest
  //     a bare publish or apply a bare kill as if it owned the topic.
  //   · SUB — only with no role. With a role the node seats the subscriber as an
  //     ordinary non-root relay, which claims nothing; promote() is held anyway.
  // Target: the held root on the same evidence the existing gate for that verb
  // accepts (holdTarget). Otherwise nothing is sent; the message is logged
  // undeliverable and the sender's retry/renewal carries it.
  //
  // RE-ENTRY BOUND (Aster 5d38ca23, b7b4bbc3). A send pinned to a held root
  // that is in fact unreachable falls back to topic-id routing and lands HERE
  // again; _reroute pops the via and the copy re-enters bare. A failed-verdict
  // deletion does not bound that (a delivery back to self is 'consumed').
  //   · Return IDENTITY, not similarity: each forward carries a random
  //     `holdFwd` nonce recorded with its topic, verb, and the hold and beacon
  //     generation it relied on. Only a copy carrying OUR nonce for the SAME
  //     topic and verb is a return; a sender's retry carries none and is an
  //     ordinary new message.
  //   · A bare copy carrying ANY holdFwd token is never forwarded again by this
  //     intercept (see below), so the bound is unconditional, not a time window.
  //   · Unreachability is inferred, and the beacon record dropped, ONLY if the
  //     hold and the record are still the generation the forward relied on; a
  //     refreshed record or a new hold is kept.
  //   · Bounded: at most HOLD_FWD_MAX outstanding nonces, each HOLD_REENTRY_MS.
  //     Saturated → fail CLOSED (do not forward, do not evict a live guard).
  _holdIntercept(topicBig, type, payload) {
    if (Array.isArray(payload.via) && payload.via.length) return false;
    const h = this._rootClaim.holdFor(topicBig);
    if (!h) return false;
    const role = this.axonRoles.get(topicBig);
    if (role?.isRoot) return false;
    if (type === T.SUB && role) return false;
    const fwd = (this._holdFwd ??= new Map());
    const now = this._now();
    // ANY bare copy carrying a holdFwd token is a held-node forward that came
    // back (or a replay of one). It is NEVER forwarded again by this intercept,
    // whatever the state of the token (Aster 7be0b352): that, not the 10 s
    // window, is the finiteness bound. Only a live token bound to THIS topic and
    // verb is "ours"; it alone may be consumed and may drop a same-generation
    // record. Unknown, retired, pruned or foreign tokens fail closed.
    // Scope: a held node that receives ANOTHER node's held-forward copy as a
    // bare terminus drops it rather than relaying it; the sender's next retry
    // (no token) is handled normally.
    if (typeof payload.holdFwd === 'string') {
      const back = fwd.get(payload.holdFwd);
      const ours = !!back && back.topic === topicBig && back.type === type;
      let dropped = false;
      if (ours) {
        fwd.delete(payload.holdFwd);
        const b = this._rootBeacons.get(topicBig);
        if (h.at === back.holdAt && h.to === back.root && b && lc(b.root) === back.root && b.at === back.beaconAt) {
          this._rootBeacons.delete(topicBig); dropped = true;
        }
      }
      this._log('info', 'hold-reentry', { topic: idHex(topicBig).slice(0, 12), type, to: h.to.slice(0, 10), ours, recordDropped: dropped });
      this._undeliverable(type, topicBig, ours ? 'step-down-hold' : 'step-down-hold-return-unknown');
      return true;
    }
    const to = this._rootClaim.holdTarget(topicBig, { requireReachable: type === T.SUB });
    if (!to) {
      // 4.173.0: a held root that WAS our neighbour and has left frees the seat
      // now; the message is handled as at any unheld terminus (a SUB may root).
      if (this._rootClaim.releaseIfDeparted(topicBig)) return false;
      this._undeliverable(type, topicBig, 'step-down-hold'); return true;
    }
    for (const [k, e] of fwd) { if (now - e.at >= HOLD_REENTRY_MS) fwd.delete(k); }   // ≤ HOLD_FWD_MAX entries
    if (fwd.size >= HOLD_FWD_MAX) { this._undeliverable(type, topicBig, 'step-down-hold-saturated'); return true; }
    const nonce = randomNonce();
    const b = this._rootBeacons.get(topicBig);
    fwd.set(nonce, { at: now, topic: topicBig, type, holdAt: h.at, root: h.to, beaconAt: (b && lc(b.root) === h.to) ? b.at : null });
    const out = { ...payload, holdFwd: nonce };
    if (type === T.SUB) this._send(T.SUB, { ...out, via: [to] });
    else this._forwardToRoot(topicBig, type, out, to, { fromHold: true });   // 4.157.0 RF-2: local evidence, not the wire field
    return true;
  },

  async _onSub(payload, meta) {
    const d = this._topicDecision(payload, meta);
    if (d === 'forward') return;
    // Return route (Closer-Born v0.6). Below the forward test (RR-2, Orion
    // ab295b9b): a relay that only passes the SUB on keeps no breadcrumb.
    this._noteReturn(meta, [meta?.originId, payload?.subscriberId]);
    if (this._rootFwdReturned(idBig(payload.topicId), T.SUB, payload)) return 'consumed';   // 4.157.0: own closer-root forward came back
    if (d === 'reroute') { this._reroute(T.SUB, payload); return 'consumed'; }

    const topicBig = idBig(payload.topicId);
    if (this._holdIntercept(topicBig, T.SUB, payload)) return 'consumed';   // step-down hold (4.102.0)
    if (this._stagingIntercept(topicBig, T.SUB, payload)) return 'consumed';   // 3b: a staged role serves nothing
    // Root-beacon last-mile correction (SUB). A stranded subscribe must not
    // (re)root a near-miss node while a strictly-closer live NEIGHBOUR root is
    // beaconing — defer the seat to that root. Without this only PUB carried the
    // correction, and every stranded/renewing SUB re-rooted the just-demoted
    // relay → the ~20s root flap between same-region relays (split trees, 0%
    // fresh-subscriber delivery on prod). A node that already relays the topic
    // (non-root role with a live upstream) still seats subscribers below.
    if (!this.axonRoles.has(topicBig)) {
      const closer = this._liveCloserRoot(topicBig);
      if (closer) { this._deferToRoot(topicBig, T.SUB, payload, closer); return 'consumed'; }
      // Alone-in-the-dark guard (v4.19.2). A freshly-joined node subscribes
      // before its mesh has formed: with zero non-bridge neighbours its SUB
      // never leaves the node, terminates at self, and (no beacons heard yet)
      // it minted itself "root" — observed live as EVERY joining subscriber
      // creating a transient root for the topic, splitting the tree until
      // reconciliation caught up (which under churn load it often didn't
      // inside the delivery window). A node that can't reach anyone has no
      // business electing itself: hold the seat; mySubscriptions is already
      // set, so the renewFastMs renewal re-runs the election once meshed.
      // Publish-side: since R4 (4.110.0) the publish birth IS gated too, in
      // _becomeRoot — a node that cannot serve roots nothing, and a solo node's
      // subscriber is itself, which a local deliver reaches without a root.
      // The meshBare() hold here stays as the SUB-side guard it always was.
      if (idBig(lc(payload.subscriberId)) === this.nodeId && this._rootClaim.meshBare()) return 'consumed';
    }
    // REGION ROLES: the walk ended here and this node is outside the topic's
    // region. No root is born; the walk STOPS, not consumed, and the
    // subscriber's renewal carries it. After the closer-root defer above, which
    // still names a known in-region root.
    if (!this.axonRoles.has(topicBig) && this._regionIneligible(topicBig)) return this._regionStop(T.SUB, topicBig);
    let role = this.axonRoles.get(topicBig);
    if (!role) {
      // Synchronous terminal verification (council 2026-08-30, gated). Before a
      // greedy terminal crowns itself sub-terminal, confirm origin-independently
      // that it is genuinely closest. A strictly-closer reachable node → attach
      // there (the proven beacon-defer path, source now the iterative oracle
      // instead of a beacon). Timeout/inconclusive → FAIL CLOSED: hold the seat
      // (mySubscriptions is set, so the renewal retries) and never self-root a
      // local minimum. Flag OFF → byte-identical to the prior line.
      // R4: the capability test runs FIRST — a local predicate with no network
      // cost — and a node that cannot serve never reaches the verify, so the
      // two oracles cannot disagree. _becomeRoot repeats the test and returns
      // null; the refused-birth path below then reroutes or records it.
      const capableHere = !(typeof this.dht?.servingCapable === 'function' && !this.dht.servingCapable());
      if (capableHere && this._subTerminalVerify) {
        const verdict = await this._verifyTerminalOwnership(topicBig);
        if (verdict.kind === 'closer') { this._deferToRoot(topicBig, T.SUB, payload, verdict.rootHex); return 'consumed'; }
        if (verdict.kind !== 'self') return 'consumed';   // inconclusive → fail closed, renewal retries
        // 'self' → verified local ownership → fall through to self-root
      }
      role = capableHere ? this._becomeRoot(topicBig, 'sub-terminal') : null;
    }
    if (!role) {
      // Admission refused (bridge fence) — do not seat here. This used to return
      // silently, which is the SAME missing concept as the PUB loop wearing the
      // opposite face: the subscriber never attaches and nobody is told. Forward
      // it to a node that can seat it, or record that there is no such node.
      if (!this._rerouteDeclined(T.SUB, payload)) this._undeliverable(T.SUB, topicBig, 'refused-no-forward');
      return 'consumed';
    }
    // DISMANTLING (Topic Lifetime 4.5): a root whose termination began grants no
    // seat. The subscriber's own renewal retries on its fast cadence and lands
    // on a fresh role once this one has gone (the late renewal, David 2026-10-20).
    if (role.dismantling) { this._log('info', 'seat-refused-dismantling', { topic: idHex(topicBig).slice(0, 12), from: String(payload.subscriberId).slice(0, 12) }); return 'consumed'; }
    this._maybePromoteRoot(role, payload, meta);

    const subHex = lc(payload.subscriberId);
    if (!isHexId(subHex)) return 'consumed';
    const since = Number.isFinite(payload.since) ? payload.since : 0;
    const seat = this._seatKindOf(payload);   // Topic Lifetime 4.3: reader | child(n) | standby

    // The root's own renewal self-loops here. Don't seat self as a subscriber
    // (no self-fan); just replay locally if the app subscribes.
    if (idBig(subHex) === this.nodeId) {
      this._noteStandingSub(role, payload);   // 6c: the root's own standing renewal (standingLease only)
      if (this.mySubscriptions.has(topicBig)) this._replayLocal(role, since, !!payload.latest);
      return 'consumed';
    }
    // Durability (§6 stamped-replay-up): if this subscriber holds stamped
    // history I lack, ask it to replay its cache UP to me. Two detectable shapes:
    //  · NEWER (hw above mine) — I am a fresh root after the old one died, or a
    //    displaced root reattaching → pull the delta above my hw.
    //  · OLDER (lw below mine) — the post-transition split: a demoted ex-root /
    //    heir re-homing under me holds the PRE-transition half, which sits
    //    entirely below my hw and is invisible to the hw rule (the cold-attach
    //    "exactly half the timeline" replay class) → pull its FULL range
    //    (sinceHw:0; ingest dedups by msgId, tombstones suppress killed bodies).
    //    ONE-SHOT per (child, lw) — when the union succeeds my lw drops to the
    //    child's and the condition quenches naturally, but when the pull is
    //    REFUSED (the child's oldest is tombstoned here, or beyond my retention
    //    window) the condition would hold forever and re-fire a full-cache
    //    replay-up on EVERY renewal (the 4.22.0 testnet relay storm: flapping
    //    roots, zero-delivery runs, leave() drains pinned at timeout). Remember
    //    the lw already pulled per child; re-arm only if its lw DECREASES
    //    (a deeper split — genuinely new history).
    // HANDOVER COMPLETION (dual-root 4(d)): only a SUB carrying the merge block
    // that matches an acked pull on all five fields completes; everything else
    // is an ordinary renewal here.
    if (payload.merge && typeof payload.merge === 'object') this._mergeCompleteOnSub(role, subHex, payload);
    // 6b: a successor's hw and failure domain (successorGate only). After the
    // completion above, so the loser's completing SUB, which promotes this
    // stager, also records the loser's host (SG-1, Orion 7af4822f).
    this._noteSuccessorSub(role, subHex, payload, seat);
    this._noteProbeEvidence(role, subHex, payload);   // 3a: who this SUB says holds history (holderProbe only)
    // 3B-4 / 3B-4a (Orion 620dbf95): a role created only to stage seats no one,
    // whatever the SUB's shape. A completed round has already promoted it.
    if (role.staging?.created && !role.isRoot) return 'consumed';
    // 6c: a standing lease (standingLease only). After the staging return, so a
    // stager is not leased by an uncompleted SUB and a completing SUB is noted
    // on the promoted root (6C-3, Orion d8fe2183).
    this._noteStandingSub(role, payload);
    const myHw = this._highWater(role);
    if (Number.isFinite(payload.hw) && payload.hw > myHw) {
      this._syncPull(idBig(subHex), topicBig, 'REPLAY_UP', { sinceHw: myHw });
    } else if (Number.isFinite(payload.lw) && payload.lw > 0 && role.cache.length && payload.lw < this._lowWater(role)) {
      const sent = this._syncPull(idBig(subHex), topicBig, 'SPLIT_UNION', { sinceHw: 0, lw: payload.lw, role });
      // RECORD (dual-root packet Part 5.1): the other path by which a split
      // history reaches a root. Named so a merge can be attributed to HANDOFF
      // or to this pull from a log, instead of argued from the count of entries.
      if (sent !== false) this._log('info', 'split-union-pull', { topic: idHex(topicBig).slice(0, 12), from: subHex.slice(0, 12), policy: 'SPLIT_UNION', lw: payload.lw, myLw: this._lowWater(role) });
    }
    this._accept(role, subHex, since, !!payload.latest, seat, typeof payload.attach === 'string' ? payload.attach : null, payload.unpinned === true);
    return 'consumed';
  },

  _onUnsub(payload, meta) {
    const d = this._topicDecision(payload, meta);
    if (d === 'forward') return;
    if (d === 'reroute') { this._reroute(T.UNSUB, payload); return 'consumed'; }
    const role = this.axonRoles.get(idBig(payload.topicId));
    if (role) { const s = lc(payload.subscriberId); role.subscribers.delete(s); role.children.delete(s); role.sync.pulledLw.delete(s); }
    // Topic Lifetime 4.7: a child that stepped down says so; this parent does not
    // re-promote it for the cooldown (the hysteresis half of the thin-branch rule).
    if (this._topicLifetime && payload.steppedDown === true) {
      const s = lc(payload.subscriberId);
      if (isHexId(s)) { this._childCooldown.set(s, this._now() + this._childCooldownMs); this._log('info', 'child-cooldown', { topic: String(payload.topicId).slice(0, 12), child: s.slice(0, 12), ms: this._childCooldownMs }); }
    }
    return 'consumed';
  },

  // Seat a subscriber on a relay, delegating to a child when over capacity.
  // `latest` (since:'latest') folds the newest cache entry into the replay
  // DELIVER regardless of age — served from here (we hold the cache) even when
  // the subscriber is then delegated downward for ongoing fan-out.
  // `seat` (Topic Lifetime 4.3): { kind: 'reader'|'child'|'standby', demand }.
  // A reader SUB and a child SUB with n > 0 stamp lastDemandAt; a standby SUB
  // never does. A standby seat is never delegated to a child: it exists to be
  // at the root.
  _accept(role, subHex, since, latest = false, seat = null, attach = null, unpinned = false) {
    const kind = seat?.kind || 'reader';
    const demand = seat ? (seat.demand | 0) : 1;
    const stampsDemand = kind === 'reader' || (kind === 'child' && demand > 0);
    const existing = role.subscribers.get(subHex);
    if (existing) {                                   // renewal of a current subscriber
      existing.lastRenewed = this._now();
      existing.kind = kind; existing.demand = demand;
      if (stampsDemand) role.lastDemandAt = this._now();
      // 3d: an attach-bearing or unpinned renewal is always answered, so the
      // subscriber re-pins to the node actually serving it.
      const echo = this._attachEcho && (!!attach || unpinned);
      this._replayTo(role, subHex, since, echo, latest, attach);
      return;
    }
    if (role.subscribers.size >= this.maxDirect && kind !== 'standby') {    // overloaded → delegate
      // WIDEN before DEEPEN: promote a new sibling child (offloading a batch)
      // so the tree grows bushy (depth ~log_MAX_DIRECT(S)), not into a chain.
      // Only when every direct is already a child do we deepen — forward the
      // newcomer down to the child XOR-closest to it.
      if (!this._promoteChild(role)) {
        const c = this._pickChild(role, subHex);
        if (c) {
          if (latest) this._replayTo(role, subHex, since, false, true, attach);  // current value from here, then hand off
          this._delegateTo(c, role, [{ subscriberId: subHex, since }]);
          if (this._topicLifetime) {   // the selection handover (see _promoteChild); this seat was answered by us (attach) so the subscriber's pin is us
            const g = this._genCarried(role);
            try { this._route(idBig(subHex), T.DELIVER, { topicId: idHex(role.topicId), from: idHex(this.nodeId), msgs: [], ...(g ? { gen: g } : {}), ...(attach ? { attach } : {}), delegate: c }); } catch { /* best-effort */ }
          }
          return;
        }
        // neither possible (no leaf to promote, no child) → seat over capacity
      }
    }
    role.subscribers.set(subHex, { since: Number.isFinite(since) ? since : 0, lastRenewed: this._now(), kind, demand });
    if (stampsDemand) role.lastDemandAt = this._now();
    this._replayTo(role, subHex, since, true, latest, attach);  // delta (+ newest if latest) + a via-repin ping
  },

  // Choose the child relay XOR-closest to a subscriber (keyspace locality).
  _pickChild(role, subHex) {
    const target = idBig(subHex);
    let best = null, bestD = null;
    for (const c of role.children) {
      if (!role.subscribers.has(c)) { role.children.delete(c); continue; }  // stale
      const dd = idBig(c) ^ target;
      if (bestD === null || dd < bestD) { bestD = dd; best = c; }
    }
    return best;
  },

  // Promote one leaf subscriber to a child relay and hand it a batch of OTHER
  // leaves. Only succeeds if it can actually free a slot — promoting the sole
  // remaining leaf would just re-label it a child and free nothing, so we need
  // ≥2 leaves. Returning false tells _accept to deepen (delegate to a child)
  // instead of seating the newcomer over capacity.
  _promoteChild(role) {
    // Any leaf may be promoted to a child relay — region is not an eligibility
    // predicate (it is only a placement hint folded into the id). (UNARMED. With regionRoles armed a role goes only to a node in the topic's region: regionRoles.js, David 2026-11-13.)
    // A subscriber already in a PENDING delegation is not a leaf to promote or
    // to hand off again: it is seated here only until its child's ADOPTACK.
    // Without this exclusion the next over-capacity SUB promoted a pending
    // subscriber as a second child and re-delegated the rest of its batch —
    // smoke_pubsub_sweep measured a 91-wide root on the first build.
    const pending = new Set();
    for (const pd of role.merge?.pendingDelegation?.values() ?? []) for (const sh of pd.subs) pending.add(sh);
    const leaves = [];
    const now = this._now();
    for (const [s, seat] of role.subscribers) {
      if (role.children.has(s) || pending.has(s)) continue;
      // Topic Lifetime: a STANDBY seat stays at the root (never promoted, never
      // handed off); a node that stepped down within the cooldown is not
      // re-promoted (4.7), though it may still be handed off as a leaf.
      if (seat?.kind === 'standby') continue;
      if (this._regionRoles && !this._roleRegionOk(role.topicId, s)) continue;   // REGION ROLES: a child relay is a role (David 2026-11-13, answer 1)
      if (this._topicLifetime && leaves.length === 0 && (this._childCooldown.get(s) || 0) > now) continue;
      leaves.push(s);
    }
    if (leaves.length < 2) return false;
    const leaf = leaves[0];
    role.children.add(leaf);
    const batch = [];
    for (let i = 1; i < leaves.length && batch.length < DELEGATE_BATCH; i++) {
      batch.push({ subscriberId: leaves[i], since: role.subscribers.get(leaves[i]).since });
    }
    // PENDING DELEGATION (dual-root packet 4(d), Aster's "adopt during merge"):
    // the batch is NOT deleted from role.subscribers here. It moves to
    // role.merge.pendingDelegation under the ADOPT's nonce and this node KEEPS
    // SERVING those subscribers until the child's ADOPTACK names them accepted.
    // Before this the parent deleted them at the send; a child whose adoptChild
    // was refused (a root with custody) — or that never heard the ADOPT — left
    // them with no server. A refusal, a timeout (ADOPT_ACK_MS sweep) or a lost
    // ack keeps them seated here; a partial ack releases only the named ids.
    const nonce = this._delegateTo(leaf, role, batch);
    if (!role.merge) role.merge = makeMergeState();
    role.merge.pendingDelegation.set(nonce, { child: leaf, subs: batch.map((b) => b.subscriberId), at: this._now() });
    // THE SELECTION IS HANDED OVER BY THE SELECTED PARENT (Topic Lifetime 4.1,
    // armed only): a delegated subscriber's first DELIVER from its new child
    // echoes an attempt this parent already committed, from a node that is not
    // its pinned parent, so under the selected-parent rule it would be data
    // only and the subscriber would re-seat here every renewal. The parent,
    // which the subscriber selected, therefore tells it: one empty DELIVER per
    // delegated seat carrying `delegate` = the child, which moves the pin and
    // the attachment's parent without changing the generation or the attempt.
    if (this._topicLifetime) {
      const g = this._genCarried(role);
      for (const b of batch) {
        try { this._route(idBig(b.subscriberId), T.DELIVER, { topicId: idHex(role.topicId), from: idHex(this.nodeId), msgs: [], ...(g ? { gen: g } : {}), delegate: leaf }); } catch { /* best-effort; the next renewal re-seats */ }
      }
    }
    this._log('info', 'delegated', { child: leaf.slice(0, 12), moved: batch.length, nonce: nonce.slice(0, 8), pending: true });
    return true;
  },

  _delegateTo(childHex, role, subs) {
    const nonce = randomNonce();
    this._route(idBig(childHex), T.ADOPT, {
      topicId: idHex(role.topicId), parent: idHex(this.nodeId), subs, nonce,
    });
    return nonce;
  },

  // Release the subscribers a child confirmed adopting; keep the rest. Called
  // from _onAdoptAck and from the ADOPT_ACK_MS sweep (which releases nothing).
  _settleDelegation(role, nonce, acceptedIds, why) {
    const pend = role.merge?.pendingDelegation?.get(nonce);
    if (!pend) return null;
    role.merge.pendingDelegation.delete(nonce);
    const accepted = new Set((acceptedIds || []).map(lc));
    let released = 0, kept = 0;
    for (const sh of pend.subs) {
      if (accepted.has(sh) && role.subscribers.has(sh) && !role.children.has(sh)) { role.subscribers.delete(sh); released++; }
      else if (role.subscribers.has(sh)) kept++;
    }
    if (released === 0) role.children.delete(pend.child);   // nothing moved: the leaf is a leaf again
    this._log('info', 'delegation-settled', { topic: idHex(role.topicId).slice(0, 12), child: pend.child.slice(0, 12), nonce: nonce.slice(0, 8), why, released, kept });
    return { released, kept };
  },

  // The ADOPT_ACK_MS sweep: a delegation no ADOPTACK answered rolls back — the
  // parent was serving those subscribers all along, so "rollback" is only the
  // ledger entry and the child flag. Driven from refreshTick.
  _delegationSweep(now) {
    for (const role of this.axonRoles.values()) {
      const pd = role.merge?.pendingDelegation;
      if (!pd || !pd.size) continue;
      for (const [nonce, pend] of pd) {
        if (now - pend.at >= ADOPT_ACK_MS) this._settleDelegation(role, nonce, [], 'ack-timeout');
      }
    }
  },

  // A node is told to become a child relay and adopt a set of subscribers.
  // Answers the parent with ADOPTACK (dual-root packet 4(d)): the ids it seated,
  // or `refused` when adoptChild declined the flip (a root with custody on a
  // merge-capable node). A legacy parent without the nonce gets no ack and
  // behaves as before (it already deleted its batch at the send).
  _onAdopt(payload, meta) {
    if (meta.targetId !== this.nodeId) return;        // routed to me specifically
    const topicBig = idBig(payload.topicId);
    const parentHex = lc(payload.parent);
    const nonce = typeof payload.nonce === 'string' ? payload.nonce : null;
    // REGION ROLES: a node outside the topic's region is no child relay. The
    // parent is told, and keeps serving the batch (pending delegation).
    if (this._regionIneligible(topicBig)) {
      this._regionRefuse('child', topicBig);
      if (nonce && isHexId(parentHex)) this._route(idBig(parentHex), T.ADOPTACK, { topicId: payload.topicId, nonce, accepted: [], refused: 'region' });
      return 'consumed';
    }
    const role = this._rootClaim.adoptChild(topicBig, parentHex);
    if (!role) {
      this._log('info', 'adopt-refused', { topic: idHex(topicBig).slice(0, 12), parent: parentHex.slice(0, 12), why: 'custody' });
      if (nonce && isHexId(parentHex)) this._route(idBig(parentHex), T.ADOPTACK, { topicId: payload.topicId, nonce, accepted: [], refused: 'custody' });
      return 'consumed';
    }
    const accepted = [];
    for (const s of (Array.isArray(payload.subs) ? payload.subs : [])) {
      const sh = lc(s.subscriberId);
      if (isHexId(sh) && idBig(sh) !== this.nodeId) { this._accept(role, sh, s.since); if (role.subscribers.has(sh)) accepted.push(sh); }
    }
    if (nonce && isHexId(parentHex)) this._route(idBig(parentHex), T.ADOPTACK, { topicId: payload.topicId, nonce, accepted });
    // Attach UP toward the parent so we receive the live feed + cache replay.
    this._sendSubscribe(topicBig);
    return 'consumed';
  },

  // The child's answer to a delegation (ADOPTACK). Only the delegating parent
  // settles; an ack for an unknown nonce (late, duplicate, or forged) changes
  // nothing. `refused` keeps every subscriber here and un-flags the child.
  _onAdoptAck(payload, meta) {
    if (meta.targetId !== this.nodeId) return;
    let topicBig; try { topicBig = idBig(payload.topicId); } catch { return 'consumed'; }
    const role = this.axonRoles.get(topicBig);
    if (!role || typeof payload.nonce !== 'string') return 'consumed';
    const accepted = payload.refused ? [] : (Array.isArray(payload.accepted) ? payload.accepted.filter((x) => typeof x === 'string') : []);
    this._settleDelegation(role, payload.nonce, accepted, payload.refused ? `refused:${String(payload.refused).slice(0, 16)}` : 'acked');
    return 'consumed';
  },

  // ── PUBLISH ──────────────────────────────────────────────────────────
  async _onPub(payload, meta) {
    const d = this._topicDecision(payload, meta);
    if (d === 'forward') return;
    if (this._rootFwdReturned(idBig(payload.topicId), T.PUB, payload)) return 'consumed';   // 4.157.0: own closer-root forward came back
    if (d === 'reroute') { this._reroute(T.PUB, payload); return 'consumed'; }

    const topicBig = idBig(payload.topicId);
    if (this._holdIntercept(topicBig, T.PUB, payload)) return 'consumed';   // step-down hold (4.102.0)
    if (this._mergeGateIntercept(topicBig, T.PUB, payload)) return 'consumed';   // merge gate (dual-root 4(d)): forwarded to W by name, or a returned forward
    if (this._stagingIntercept(topicBig, T.PUB, payload)) return 'consumed';   // 3b: a staged role stamps nothing
    // Root-beacon last-mile correction. At this point I'm the acting target for
    // the publish (bare-topic terminus, or via-pinned to me). If a fresh beacon
    // names a different root genuinely CLOSER to the topic than me, forward to it
    // and demote any spurious root I'd wrongly claimed at this near-miss node so
    // I stop intercepting. The strictly-closer test is a second verify-don't-trust
    // gate (never defer to a farther node). Fires regardless of the incoming via:
    // a node that wrongly became root also emits poisoning "root=me" beacons, so a
    // peer can arrive here via-pinned to me — the correction must still re-home it.
    {
      const closer = this._liveCloserRoot(topicBig, { requireReachable: false });
      // _forwardToRoot, NOT _deferToRoot (v4.59.0): the loose gate means
      // `closer` may be a guess, and the guess is tested by the forward itself
      // — the verdict demotes us only on confirmed consumption at that root,
      // and a failed forward invalidates the pointer instead of our state.
      if (closer) { this._forwardToRoot(topicBig, T.PUB, payload, closer); return 'consumed'; }
    }
    if (!this.axonRoles.has(topicBig) && this._regionIneligible(topicBig)) return this._regionStop(T.PUB, topicBig);   // REGION ROLES: stop, not consumed; the publisher's retry carries it
    let role = this.axonRoles.get(topicBig) || this._becomeRoot(topicBig, 'pub-terminal');
    // Admission refused (bridge fence): a declined PUB must be FORWARDED, never
    // swallowed. Dropping it here is silent message loss.
    if (!role) {
      // Declined (bridge fence). Forward if there is a real next hop; if there
      // is not, STOP. The decline path used to call _reroute, which fell through
      // and wedged the process — see its doc comment.
      if (!this._rerouteDeclined(T.PUB, payload)) this._undeliverable(T.PUB, topicBig, 'refused-no-forward');
      return 'consumed';
    }
    this._maybePromoteRoot(role, payload, meta);
    // Only the root (the topic terminus) stamps. A non-root relay can only reach
    // here for a via-routed publish (a security waypoint) — pop the via and
    // continue toward the topic id. Bare-topic publishes always promote above.
    if (!role.isRoot) { this._reroute(T.PUB, payload); return 'consumed'; }

    // THE CUT (dual-root packet 4(d)): capture {role0, gen0} ONCE, here,
    // before _ingestPublish's first await; the stamp re-checks it.
    const cut = this._cutCapture(role);
    const ingest = await this._ingestPublish(role, payload.json, cut);
    if (ingest?.ok) this._sendIngestAck(meta?.fromId, role, ingest.msgId, 'pub', payload);
    else if (ingest?.reason === 'cut') this._cutDisposition(topicBig, T.PUB, payload);   // forwarded, not ingested: no ack from here
    return 'consumed';
  },

  // A write admitted before the cut that resumed after it (dual-root 4(d)):
  // handed to the gate's forward if the gate is set, or to the ordinary
  // routing walk if the role has since demoted. Never _reroute (its topic-id
  // fall-through can return here in a split) and never stamped here.
  _cutDisposition(topicBig, type, payload) {
    const role = this.axonRoles.get(topicBig);
    // 3b: in a staged round L keeps stamping; a write caught by the cut is
    // re-run here by name, past the new generation, never sent to the stager.
    if (role?.merge?.gate?.staged && role.isRoot) { this._send(type, { ...payload, via: [idHex(this.nodeId)] }); return; }
    if (role?.merge?.gate) { this._mergeGateForward(topicBig, type, payload, role, role.merge.gate); return; }
    const up = this._upstream.get(topicBig);
    if (up && up[0]) { this._forwardToRoot(topicBig, type, payload, lc(up[0])); return; }
    this._undeliverable(type, topicBig, 'cut-no-forward');
  },

  // Root ingress: authenticate, enforce write policy, stamp, cache, fan out.
  // `cut` is the caller's entry-time capture; the stamp below is refused when
  // the role was cut (or demoted) while this function awaited.
  async _ingestPublish(role, json, cut = null) {
    let env;
    try { env = JSON.parse(json); } catch { this._log('warn', 'drop-unparseable'); return { ok: false, reason: 'unparseable' }; }
    this._latStage(env?.msgId, 'root:recv');

    const v = await verifyEnvelope(env);                                 // B-4 sig + msgId
    this._latStage(env?.msgId, 'root:verified');
    if (!v.ok) { this._log('warn', 'drop-bad-envelope', { reason: v.reason }); return { ok: false, reason: 'bad-envelope' }; }
    const fr = checkFreshness(env, { now: this._now() });                 // C-2 freshness (live ingress)
    if (!fr.ok) { this._log('warn', 'drop-stale', { reason: fr.reason }); return { ok: false, reason: 'stale' }; }

    const desc = env.topic;
    let tid;
    try { tid = await deriveTopicIdBig({ region: desc.region, owner: desc.owner, name: desc.name, write: desc.write }); }
    catch { this._log('warn', 'drop-bad-descriptor'); return { ok: false, reason: 'bad-descriptor' }; }
    if (tid !== role.topicId) {
      // Diagnostic detail (GH #26): the bare event can't tell a stale cross-network
      // kill from a real mismatch. Emit the computed id, the id this root actually
      // holds, the full descriptor that produced the computed id, and the msgId —
      // enough for a publisher to match against their own published-data record
      // (present → real; absent → a kill from another session/network).
      this._log('warn', 'drop-topic-mismatch', {
        computed: tid.toString(16),
        held: role.topicId.toString(16),
        region: desc.region, owner: desc.owner, name: desc.name, write: desc.write,
        msgId: env.msgId
      });
      return { ok: false, reason: 'topic-mismatch' };
    }
    if (desc.write === 'owner' && (!env.signerPubkey || lc(env.signerPubkey) !== lc(desc.owner))) {
      this._log('warn', 'drop-write-policy', { topic: desc.name }); return { ok: false, reason: 'write-policy' };
    }
    this._noteMetricRole(role, desc);                                    // bound above: tid === role.topicId

    // Both of these are TERMINAL for the write and ack as SUCCESS (v0.3 §1):
    // already-held is the idempotent-retry case, and a tombstoned republish is
    // settled state — an ack is what stops the writer's flight from probing a
    // root that is doing its job.
    if (role.cacheIds.has(env.msgId)) return { ok: true, msgId: env.msgId, dup: true };
    const tv = this._tombstoneVerdict(role, env.msgId, json);           // 4.131.0: decide now, commit a supersede only after the cache write (Aster R1)
    if (tv?.kind === 'suppress') { if (tv.viaClaim) this._promoteClaim(role, env.msgId, tv); return { ok: true, msgId: env.msgId, suppressed: true }; }   // verified above

    // W'S OWN WRITES DURING A ROUND, FAIL CLOSED (dual-root 4(d)): they draw on
    // the reserve admitted with the header; past it the write is refused and
    // the writer's flight recovers after the round. Nothing is queued.
    if (role.merge?.reserve && (role.merge.reserve.entries <= 0 || role.merge.reserve.bytes < json.length + 80)) {
      this._log('warn', 'refused-merge-reserve', { topic: idHex(role.topicId).slice(0, 12), msgId: String(env.msgId).slice(0, 12) });
      return { ok: false, reason: 'merge-reserve', msgId: env.msgId };
    }
    // THE CUT, checked synchronously immediately before the stamp (dual-root
    // packet 4(d)): a write admitted before the cut must not commit after it.
    if (!this._cutHolds(role, cut)) {
      this._log('info', 'cut-refused', { topic: idHex(role.topicId).slice(0, 12), at: 'stamp', msgId: String(env.msgId).slice(0, 12), gated: !!role.merge?.gate, gen: role.gen | 0, gen0: cut ? cut.gen0 : null });
      return { ok: false, reason: 'cut', msgId: env.msgId };
    }
    // STAMP — single serialization point; strictly monotonic, floored at now.
    const ts = Math.max(role.lastTs + 1, this._now());
    role.lastTs = ts;
    role.lastDemandAt = this._now();                                     // a stamped write is demand (Topic Lifetime 4.3)
    const seq = ++role.seq;                                              // dense per-topic counter (gap detection)
    const msg = { json, publishTs: ts, msgId: env.msgId, seq };
    this._cachePush(role, { msgId: env.msgId, publishTs: ts, json, seq }, cut);
    if (tv && role.cacheIds.has(env.msgId)) this._tombstoneCommit(role, env.msgId, tv);   // revoke or supersede, only once admitted and cached (Orion D3)
    if (role.merge?.reserve) { role.merge.reserve.entries--; role.merge.reserve.bytes -= json.length + 80; }
    // Phase 3 shadow: observe the VERIFIED body (env passed verifyEnvelope above)
    // ONLY if it survived the cache write (an immediate byte-cap eviction must not
    // leave a stale shadow body). The observer independently re-binds the topic.
    // No-op flag-off.
    if (this._tombAuthority && role.cacheIds.has(env.msgId)) await this._taObserveBody(role.topicId, env, ts);
    // The DURABILITY obligation opens at the stamp and can only be discharged
    // by a cohort verdict below. The DELIVERY leg is _pendingPub and moves
    // independently — that separation is the whole point (Aster, seq 123).
    this._durability.open(role, env.msgId);
    // rootReplicas = 0 means cohort replication is NOT configured, so the gate
    // below never runs and nothing could ever discharge this entry. Choose the
    // terminal state explicitly rather than leaving it pending forever.
    if (!this._rootReplicas) this._durability.noCohortConfigured(role, env.msgId);
    this._latStage(env.msgId, 'root:fanout');
    this._rootOrigin(env.msgId, role.epoch);   // publish-time origin-root identity (Aster c755397a)
    if (this._latTrace) this._disc(role.topicId, 'root-members', { msgId: env.msgId, n: role.subscribers.size, members: [...role.subscribers.keys()].map((k) => String(k).slice(0, 12)) });
    this._fanout(role, msg, null);                                       // to subscribers
    // local app (if subscribed)
    //
    // KNOWN DEFECT, NOT YET FIXED — found by test/fence_q2_end_to_end.mjs.
    // _deliverToApp CONFIRMS the pending entry (seeing your own message is the
    // implicit ack, I-9), and it runs HERE, before the durability gate below. So
    // a publisher subscribed to its own topic — the only way to verify a publish,
    // since there is deliberately no publish-ack — confirms regardless of whether
    // one byte reached the cohort. The v4.58.0 fail-closed gate is present,
    // correct, counted, and BYPASSED on the most common path.
    //
    // The obvious fix (pass {confirm:false} here and let the single post-gate
    // confirm below do it) was implemented and REVERTED: it turns every publish
    // on a NON-REPORTING adapter into a permanent pending entry, and the tick's
    // retry pump then re-sends the body forever — smoke_pubsub_kill caught it
    // re-delivering a KILLED message to a late subscriber. Withholding a confirm
    // is not free; it changes what the retry pump does. The real fix has to
    // reconcile the durability gate with the retry pump and is design work, not
    // a one-line change.
    this._deliverToApp(role.topicId, json, env.msgId, ts, seq);
    // EAGER cohort distribution: push the freshly-stamped message to the K-closest the
    // instant it's stamped — a kill is just a publish with a side effect, so a publish
    // must reach the whole cohort exactly as a kill must, else a subscriber landing on a
    // co-hosting root misses it (the post-churn loss). The periodic tick reconciles any miss.
    //
    // PUB_DURABLE gate (Phase 8, #353 — FLAGGED behavior change): a SELF-ROOTED
    // publisher used to confirm its own pending the instant it stamped locally,
    // so leave()'s evidence drain saw nothing pending and an ephemeral publisher
    // could exit before the eager replicate ever dispatched — its root claim
    // (and the message) died with the process (field-proven on prod: the same
    // post stranded twice from a die-fast publisher, landed instantly from a
    // held-alive one). The confirm now waits for the eager cohort replicate's
    // dispatch, so pub→leave() holds until the history has left the node.
    // Cohort-less nodes (rootReplicas 0 / solo network) confirm immediately.
    if (role.isRoot && this._rootReplicas) {
      const bridge = (typeof this.dht.bridgeId === 'function') ? this.dht.bridgeId() : null;
      // Q2/C4: the outcome is READ, not discarded. `.catch(() => {})` here used to
      // swallow the only evidence available and confirm regardless, so a publish
      // whose every replication push exhausted still reported durable.
      const rep = await this._replicateRole(role.topicId, role, bridge, this._now(), null, -1, { eager: true, coverTs: ts })
        // A REJECTION FABRICATES NOTHING (Aster, on v4.58.2). I had this catch
        // asserting dispatched:true, snapshot:true — inventing evidence flags for a
        // call that threw, in the middle of a change whose entire purpose is that
        // evidence must be demonstrated. An unexpected _replicateRole rejection shows
        // no dispatch and no snapshot, so it must not burn a ledger attempt. The warn
        // and the withheld confirm below still fire: the publish does NOT confirm, and
        // the periodic path retries. Nothing is silently swallowed; it is simply not
        // counted as an attempt that happened.
        .catch((e) => ({ attempted: 1, verified: 0, failed: 1, unsupported: 0, violation: 0,
                         dispatched: false, snapshot: false, noCohort: false, failures: [],
                         reason: String(e?.message || e) }));
      // v4.58.0 FAIL-CLOSED. Confirm requires POSITIVE evidence: attempted > 0
      // demands verified > 0. The previous gate also required unreported === 0,
      // which meant a publish with no dispatch evidence at all still confirmed —
      // it fired only when every push had EXPLICITLY failed. Absence of a failure
      // report is not a success report. attempted === 0 is the singleton/no-cohort
      // case and still confirms, deliberately and unchanged.
      // THE ONLY PATH TO 'verified'. The ledger decides; this site just reports
      // what the cohort said. verified === 0 is not final — the tick replicates
      // again until the attempt budget runs out and the entry turns 'expired',
      // which is an honest terminal answer rather than a silent confirm.
      // ONE RULE, IN THE LEDGER (Aster, on v4.58.2). My previous version hand-rolled
      // the guard here as `rep.dispatched !== false && rep.snapshot !== false`, which
      // is not the contract: a MISSING flag passed it. That is inference by default —
      // written by me one commit after "capability is DECLARED, never inferred", which
      // is how deeply the habit runs. recordOne shares _classify with the periodic
      // path, so the two callers cannot drift and neither can restate the rule wrong.
      this._durability.recordOne(role, env.msgId, rep);
      if (rep.attempted > 0 && rep.verified === 0) {
        this._log('warn', 'pubsub:replicate-all-failed', {
          topic: idHex(role.topicId).slice(0, 12), attempted: rep.attempted,
          failed: rep.failed, unsupported: rep.unsupported, violation: rep.violation,
          targets: rep.failures,   // [{id,v}] — WHO the push failed to + its dispatch verdict (attribution: reach/contract, and which cohort members)
        });
        // INGEST happened (cached, stamped, fanned) — the ack below still
        // fires; durability is the cohort's job and the tick keeps retrying
        // the replication independently (v0.3: the ack asserts ingestion).
        return { ok: true, msgId: env.msgId, pendingDurability: true };
      }
      // Honesty signal (#362): the eager replicate could recruit NOBODY — this
      // node is a SINGLETON root and the confirm below asserts only "I, one
      // process, hold it" (field case: an in-region burst publisher self-rooted
      // ~50 topics whose cohort never existed because it had discovered no
      // other in-region node; the confirms read as durable, then the histories
      // died with its departure). Confirming anyway is deliberate — a solo/
      // sparse network must still publish — but the condition is surfaced: a
      // once-per-topic warn plus the inspectHosting().singletonRoots count, so
      // apps (and leave()) can see how much sole-copy history they carry.
      if ((role.replicas?.size ?? 0) === 0 && !role._warnedSingleton) {
        role._warnedSingleton = true;
        this._log('warn', 'pubsub:singleton-root-confirm',
          { topic: idHex(role.topicId).slice(0, 12), cache: role.cache.length });
      }
    }
    this._confirmPending(role.topicId, env.msgId);                       // our own publish landed (we're its root) → stop retrying
    return { ok: true, msgId: env.msgId };
  },

  // Emit the correlated INGEST-ack one hop back to the node that handed us the
  // write (v0.3 §1). Never to the origin publisher — there is deliberately no
  // publish-ack (location privacy); the E3 flight lives at the deferral sites.
  _sendIngestAck(fromId, role, msgId, op, hints) {
    // D1 (Write-Flight Ack Routing): if the forwarder stamped an `ackTo` (the
    // flight owner's transport id) AND this node holds a transport identity,
    // sign an INGEST-ACK PROOF and route it STRAIGHT to the owner across however
    // many hops — the deaf-flight fix. Otherwise fall back to the 4.62.1 unsigned
    // ack one hop back to the forwarder: correct on the 1-hop routes where it
    // ever worked, and the path a pre-4.62.2 forwarder (no ackTo) or an
    // identity-less node (sim/test double) still takes. Additive-optional; no
    // wire-version bump.
    if (hints && typeof hints.ackTo === 'string' && this._nodeIdentity) {
      this._sendSignedIngestAck(role, msgId, op, hints);   // async, self-contained, never throws out
      return;
    }
    this._sendUnsignedIngestAck(fromId, role, msgId, op);
  },

  _sendUnsignedIngestAck(fromId, role, msgId, op) {
    if (fromId == null) return;
    let fromBig; try { fromBig = idBig(fromId); } catch { return; }
    if (fromBig === this.nodeId) return;
    this._route(fromBig, T.INGESTACK, {
      topicId: idHex(role.topicId), msgId, epoch: role.epoch ?? 0, op,
    });
    this._log('debug', 'ingest-ack-sent', { topic: idHex(role.topicId).slice(0, 12), op });
  },

  async _sendSignedIngestAck(role, msgId, op, hints) {
    try {
      let ackToBig; try { ackToBig = idBig(hints.ackTo); } catch { return; }
      const frame = await signAckProof(
        (bytes) => this._nodeIdentity.sign(bytes),
        {
          purpose:     PURPOSE.INGEST_ACK,
          op:          op === 'kill' ? OP.kill : OP.pub,
          topicId:     idHex(role.topicId),
          msgId,
          epoch:       role.epoch ?? 0,
          attemptId:   hints.attemptId,
          ackTo:       hints.ackTo,
          flightNonce: hints.flightNonce,
          rootPub:     this._nodeIdentity.pubkey,
        },
      );
      this._route(ackToBig, T.INGESTACK, frame);
      this._log('debug', 'ingest-ack-signed', { topic: idHex(role.topicId).slice(0, 12), op, to: String(hints.ackTo).slice(0, 12) });
    } catch (e) {
      // Malformed hint (bad attemptId/nonce width) or a signer failure: log and
      // let the owner's flight recover via its receipt probe. Never a false
      // completion; never an unhandled rejection.
      this._log('warn', 'ingest-ack-sign-failed', { detail: String((e && (e.code || e.message)) || e) });
    }
  },

  // Receive an INGEST-ack: record the correlation for the write flight (E3).
  // Bounded store; entries are consumed by the flight or age out by insertion
  // order. Everything is validated — a malformed ack records nothing.
  async _onIngestAck(payload, meta) {
    if (this._notAddressedToMe(meta)) return;            // 4.152.0: the ack is for the flight owner (signed) or the forwarder (unsigned)
    // D1 (Write-Flight Ack Routing): a SIGNED ACK PROOF (carries `sig` + a
    // 64-hex `rootPub`) is the multi-hop-safe completion — verify the signature
    // and bind it to the open flight by attemptId + ackTo + flightNonce + the
    // hash-bound root authority (never the last hop). An UNSIGNED ack is the
    // 4.62.1 one-hop path, unchanged below.
    if (payload && typeof payload.sig === 'string') {
      const res = await verifyAckProof(payload);
      if (!res.ok) { this._log('info', 'ingest-ack-proof-reject', { reason: res.reason }); return 'consumed'; }
      await this._flightCompleteSigned(res.fields);
      return 'consumed';
    }
    if (!payload || typeof payload.topicId !== 'string' || typeof payload.msgId !== 'string') return 'consumed';
    const op = payload.op === 'kill' ? 'kill' : payload.op === 'pub' ? 'pub' : null;
    if (!op) return 'consumed';
    const epoch = (Number.isInteger(payload.epoch) && payload.epoch >= 0) ? payload.epoch : 0;
    if (!this._ingestAcks) this._ingestAcks = new Map();
    const key = `${lc(payload.topicId)}|${payload.msgId}|${op}`;
    this._ingestAcks.set(key, { epoch, at: this._now(), from: meta?.fromId != null ? String(meta.fromId) : null });
    while (this._ingestAcks.size > 512) {
      const oldest = this._ingestAcks.keys().next().value;
      this._ingestAcks.delete(oldest);
    }
    this._log('debug', 'ingest-ack', { key: key.slice(0, 24), epoch });
    // The ONLY terminal write success (E3) — and it must bind: sender +
    // epoch are enforced inside (Aster seq 439), so a stray holder's ack or
    // a stale incarnation never settles a flight against the suspect.
    this._flightComplete(payload.topicId, payload.msgId, op, meta?.fromId, epoch);
    return 'consumed';
  },

  // ── stamped-replay-up durability (§6) ────────────────────────────────
  // A behind parent asked us to replay our stamped history up to it — the
  // engine sends the cache delta (and active tombstones: a behind parent
  // adopting history must not resurrect a killed message).
  _onPullUp(payload, meta) {
    if (meta.targetId !== this.nodeId) return;
    this._noteReturn(meta, [meta?.originId, payload?.parentId]);       // return route (Closer-Born v0.6)
    if (typeof payload.corr === 'string') { this._mergeAnswerPull(payload, meta); return 'consumed'; }   // dual-root 4(d) step 3
    if (this._answerRolelessPull(payload)) return 'consumed';   // 3a: a role-less node NACKs a probe (holderProbe only)
    this._syncAnswerPull(payload);
    return 'consumed';
  },

  // Stamped history arriving from below — adopt it WITHOUT re-stamping (the
  // timestamp rule, §5: a timestamp already present is kept), advance lastTs so
  // new publishes continue monotonically above it, and propagate it down.
  // Queued (task #332, I-11): the routing verdict ('consumed') is returned
  // immediately; the verify-heavy body drains through the time-sliced ingest
  // pump so a storm of pushes can't starve mesh liveness.
  async _onReplayUp(payload, meta) {
    if (meta.targetId !== this.nodeId) return;
    this._noteReturn(meta, [meta?.originId]);   // RR-2: each page of a pull refreshes the puller's way back to its source
    // DEPENDENCY (row 4): none. A child's history pushed up to its root
    // installs no role toward the child; nothing is owed when it drains.
    // One enqueue (the duty gate pins exactly two callers in this file): a frame
    // under corr is a merge frame (dual-root 4(d)), else the REPLAY_UP union.
    await this._ingestEnqueue(() => (typeof payload.corr === 'string' ? this._mergeIngestFrame(payload, meta) : this._syncIngest(payload, meta, 'REPLAY_UP')), null);   // inline path completes here; queued path returns at once
    return 'consumed';
  },

  // Bulk-ingest with a macrotask yield (v4.24.1, #333/#332): verifying hundreds
  // of signatures in a microtask-chained await loop starves the macrotask queue —
  // heartbeats/pings go unanswered and the node's mesh peers evict it mid-ingest
  // (the join-storm collapse trigger: bulk role adoption → mass eviction →
  // state=stale). Yielding every 16 messages lets liveness traffic interleave
  // with history adoption; correctness is untouched (ingest is idempotent and
  // order-independent under msgId dedup).
  //
  // Returns { sent, held, rejected } (#402). `held` is what the receiver can
  // honestly claim to account for; `rejected` is what it dropped. Callers that
  // confirm receipt (HANDOFF → HANDOFFACK) MUST report these rather than the
  // bare fact that the loop finished.
  async _ingestStampedBatch(role, msgs, cut = null, inserted = null) {
    let n = 0, held = 0, rejected = 0, refused = false;
    const superseded = [];                             // 4.174.0: [{ msgId, publishTs }] held as covered, not cached
    const list = Array.isArray(msgs) ? msgs : [];
    for (const m of list) {
      if (refused) { rejected++; continue; }           // a refusal at the cut marks the whole transfer (dual-root 4(d))
      if (m && typeof m.json === 'string' && Number.isFinite(m.publishTs)) {
        const r = await this._ingestStamped(role, m, cut, inserted);
        if (r === 'held') held++;
        else if (r === 'superseded') { held++; superseded.push({ msgId: m.msgId, publishTs: m.publishTs }); }
        else { rejected++; if (r === 'refused') refused = true; }
      } else {
        // Shape guard. Previously skipped with NO log at all — the most silent
        // of the drop paths, and indistinguishable from success to the leaver.
        rejected++;
        this._log('warn', 'drop-unshaped-stamped', { have: m && typeof m === 'object' ? Object.keys(m).join(',') : typeof m });
      }
      if ((++n & 15) === 0) {
        await new Promise(r => (typeof setImmediate === 'function' ? setImmediate(r) : setTimeout(r, 0)));
      }
    }
    return { sent: list.length, held, rejected, refused, superseded };
  },

  // Returns an OUTCOME, consumed by _ingestStampedBatch's tally:
  //   'held'     — the message is now accounted for in my state (newly cached,
  //                already cached, or deliberately suppressed by a tombstone).
  //   'rejected' — I do NOT hold it and never will: malformed, failed B-4
  //                verification, or a bad-clock stamp.
  // The distinction is load-bearing: a HANDOFFACK must only claim what is held
  // (#402). Silent returns here were invisible to the leaver, so a heir that
  // rejected half a batch acked identically to one that took all of it, and the
  // leaver then exempted the topic from retry AND cohort spray — dropping the
  // last copy of exactly the rejected messages.
  //   'superseded' — 4.174.0: held as 'held' is, but a latest-only body older
  //                than the newest held, so NOT in cacheIds. The batch tallies
  //                it as held and lists it, so a merge ack can count it.
  //   'refused'  — refused AT THE CUT (dual-root 4(d)): the role was cut or
  //                demoted while this ingest awaited; counted as rejected and
  //                the batch applies nothing further.
  async _ingestStamped(role, m, cut = null, inserted = null) {
    let env;
    try { env = JSON.parse(m.json); } catch { this._log('warn', 'drop-malformed-stamped', { msgId: String(m?.msgId).slice(0, 12) }); return 'rejected'; }
    const v = await verifyEnvelope(env);                                 // B-4 still applies
    if (!v.ok || env.msgId !== m.msgId) { this._log('warn', 'drop-bad-replayup', { reason: v.reason }); return 'rejected'; }
    // TOPIC BINDING (Aster Phase-3 blocker a, seq 890): the stamped body's SIGNED
    // descriptor must derive to THIS role's topic. _ingestPublish binds; the stamped
    // paths (replay-up / handoff / replicate) did not, so a body signed for topic A
    // could be re-stamped under role B — the V1 msgId is topic-agnostic, so B's
    // history and any co-location basis get corrupted. In honest operation a role's
    // topicId IS deriveTopicId(descriptor), so this rejects only the cross-topic case
    // (claim.topicId == role.topicId already: the role is looked up by the claim).
    // Fail closed on a malformed or mismatched descriptor.
    let stid;
    try { stid = await deriveTopicIdBig({ region: env.topic?.region, owner: env.topic?.owner, name: env.topic?.name, write: env.topic?.write }); }
    catch { this._log('warn', 'drop-stamped-bad-topic', { msgId: String(m?.msgId).slice(0, 12) }); return 'rejected'; }
    if (stid !== role.topicId) { this._log('warn', 'drop-stamped-cross-topic', { msgId: String(m?.msgId).slice(0, 12) }); return 'rejected'; }
    this._noteMetricRole(role, env.topic);                               // bound above: stid === role.topicId
    if (m.publishTs > this._now() + FUTURE_TOLERANCE_MS) { this._log('warn', 'drop-future-replayup'); return 'rejected'; } // §5 bad-clock
    if (role.cacheIds.has(m.msgId)) return 'held';                       // already have it
    const tv = this._tombstoneVerdict(role, m.msgId, m.json, m.publishTs);   // 4.131.0: commit a supersede only after the cache write (Aster R1)
    if (tv?.kind === 'suppress' && tv.unvouchedNewer) {                  // Orion P2: not held — a HANDOFFACK must not claim it
      this._log('warn', 'stamped-republish-unvouched', { msgId: String(m.msgId).slice(0, 12), publishTs: m.publishTs, killTs: tv.tomb?.killTs });
      return 'unvouched';
    }
    if (tv?.kind === 'suppress') { if (tv.viaClaim) this._promoteClaim(role, m.msgId, tv); return 'held'; }   // killed → don't resurrect via replay-up (verified above)
    // 4.175.0 r5 (Aster cfff56e4 #1): THE RESERVATION IS THE ROLE'S. While an
    // inbound merge pull holds its reserve, a stamped import that is not that
    // merge's own frame (a HANDOFF, a replay-up) is checked HERE, at the cache
    // commit, against everything the reservation speaks for. One that does not
    // fit is refused as a cut refusal is: the batch stops, a HANDOFF sends no
    // ack, and the leaver retries elsewhere. A merge frame passes `inserted`
    // and has already checked its own room in.
    if (!inserted && role.merge?.reserve) {
      const sp = this._mergeRoomSpoken(role);
      if (sp && (role.cache.length + 1 + sp.entries > this._cacheMax || role.cacheBytes + m.json.length + 80 + sp.bytes > this._cacheBytes)) {
        this._log('warn', 'refused-merge-room', { topic: idHex(role.topicId).slice(0, 12), msgId: String(m.msgId).slice(0, 12), cache: role.cache.length, spoken: sp.entries, cacheMax: this._cacheMax });
        return 'refused';
      }
    }
    const pushed = this._cachePush(role, { msgId: m.msgId, publishTs: m.publishTs, json: m.json, seq: m.seq }, cut);
    if (!pushed) return 'refused';
    // 4.175.0 r4 (Aster 225abe6d): the caller's record of what THIS call put in
    // the cache. 'held' alone cannot say it: a body another writer cached while
    // this call awaited its signature check returns 'held' above, and is not ours.
    if (inserted && pushed !== 'superseded' && role.cacheIds.has(m.msgId)) inserted.add(m.msgId);
    if (tv && role.cacheIds.has(m.msgId)) this._tombstoneCommit(role, m.msgId, tv);   // revoke or supersede, only once cached (Orion D3)
    // Phase 3 shadow: observe the VERIFIED body (env passed verifyEnvelope + the
    // topic-binding check above) if it survived the cache write. The observer
    // independently re-binds the topic too (defense in depth). No-op flag-off.
    if (this._tombAuthority && role.cacheIds.has(m.msgId)) await this._taObserveBody(role.topicId, env, m.publishTs);
    // Seeing our own msgId arrive via ANY stamped path (cohort replicate,
    // replay-up, handoff) is proof it landed on a durable holder — confirm the
    // pending so the retry machinery (and leave()'s evidence-based drain)
    // doesn't keep waiting on a publish that already made it. A true ack is
    // impossible by design (a PUB carries no return address — publisher
    // location privacy), so echoes are the only confirmation signal.
    this._confirmPending(role.topicId, m.msgId);
    if (m.publishTs > role.lastTs) role.lastTs = m.publishTs;            // continue stamping above recovered history
    if (Number.isFinite(m.seq) && m.seq > role.seq) role.seq = m.seq;   // recover dense counter → a new root continues it
    // 4.174.0 (Orion 2febed42 A, Aster eefe84db): a latest-only body older than
    // the newest held was NOT cached. It stops here: no fan-out and no app
    // delivery of a stale value over the newer one already sent. The high-water
    // marks above DO move first (Aster 6c0f7582): two roots stamp independent
    // counters before a merge, so an older snapshot can carry the higher seq,
    // and the next publish here must stamp above it. The pending confirm above
    // stays: the body did reach a holder.
    if (pushed === 'superseded') return 'superseded';
    this._fanout(role, { json: m.json, publishTs: m.publishTs, msgId: m.msgId, seq: m.seq }, null);
    this._deliverToApp(role.topicId, m.json, m.msgId, m.publishTs, m.seq);
    return 'held';
  },

  // ── graceful-leave cache handoff ─────────────────────────────────────
  // A departing root pushes its cache to its heir (the next-closest live node)
  // BEFORE it leaves, so a topic's history survives the root's departure even
  // when no relay/host held a copy. The heir adopts the cache and becomes the
  // root, so subscribers that re-home to it (or join after) still replay the
  // pre-departure history via since:'all'. This is the common-case durability fix
  // for single-root topics — nodes that leave gracefully (peer.leave()) hand off;
  // abrupt death still needs a replica/in-region host (separate work).
  async _onHandoff(payload, meta) {
    // Diagnostic (#362): every HANDOFF arrival, including misrouted drops —
    // mine:false here means a handoff terminated at the wrong node (the
    // leave-order boomerang signature; see AxonaPeer.leave()).
    this._log('debug', 'handoff-recv', {
      topic: typeof payload?.topicId === 'string' ? payload.topicId.slice(0, 12) : '?',
      from: typeof payload?.from === 'string' ? payload.from.slice(0, 10) : '?',
      mine: meta.targetId === this.nodeId,
    });
    if (meta.targetId !== this.nodeId) return;
    // NOT queued: the HANDOFFACK the engine sends must mean "state actually
    // held" (#331), and departures are rare. Adoption rules (become root,
    // purge the leaver's ghost beacon, never defer back to the leaver) are
    // the HANDOFF policy hooks in _syncIngest.
    await this._syncIngest(payload, meta, 'HANDOFF');
    return 'consumed';
  },

  // Leaver side of the confirmed handoff: mark the topic acked so the
  // pubsubLeaveHandoff retry loop stops and skips the cohort-spray fallback.
  // A SHORT ack is not an ack (#402). The heir reports { held, sent }; if it
  // held fewer than we sent, the topic stays unacked so the retry rounds and the
  // Phase C cohort spray still run — those are the only things standing between
  // a rejected message and permanent loss of its last copy.
  // Compatibility: a pre-4.45.0 heir sends { topicId } only. Absent counters mean
  // "cannot tell", and we accept as before rather than breaking a mixed fleet.
  _onHandoffAck(payload, meta) {
    if (meta.targetId !== this.nodeId) return;
    if (typeof payload.topicId !== 'string') return 'consumed';
    const { held, sent } = payload;
    if (Number.isFinite(held) && Number.isFinite(sent) && held < sent) {
      this._log('warn', 'handoff-ack-short',
        { topic: payload.topicId.slice(0, 12), held, sent, missing: sent - held });
      return 'consumed';                    // deliberately NOT added to _handoffAcked
    }
    // 4.164.0 A CUT HANDOFF is acked only when every part of THIS transfer was
    // acknowledged in full. The heir echoes the transfer id and the part. An ack
    // that names another transfer, or names none while a cut transfer is out (an
    // heir on a kernel before 4.164.0 ingests every part and acks each without
    // saying which), credits nothing: the topic stays unacked and the retry
    // rounds and the cohort spray run, which is the safe side.
    const key = lc(payload.topicId);
    const xs = this._handoffXfer?.get(key);
    if (xs) {
      // WF-2 (Orion d44026ba): any transfer still out for this topic may finish
      // it, and each newly acked part is progress the leaver's stall clock reads.
      const x = typeof payload.xfer === 'string' ? xs.get(payload.xfer) : null;
      if (!x || !Number.isInteger(payload.part) || payload.part < 1 || payload.part > x.of) {
        this._log('info', 'handoff-ack-not-this-transfer', { topic: payload.topicId.slice(0, 12), part: Number.isInteger(payload.part) ? payload.part : null, of: x ? x.of : null });
        return 'consumed';
      }
      if (!x.got.has(payload.part)) { x.got.add(payload.part); this._handoffPartProgress = (this._handoffPartProgress ?? 0) + 1; }
      if (x.got.size < x.of) return 'consumed';
      this._handoffXfer.delete(key);
    }
    this._handoffAcked?.add(key);
    return 'consumed';
  },

  // Receive a replica push: become (or refresh) a BACKUP for this topic — hold the
  // full cache + tombstones (don't-trust: each message re-verified via stamped-ingest)
  // AND join _backupTopics so refreshTick subscribes us toward the topic like an
  // ordinary child relay. While the root lives our SUB routes to it and we sit as a
  // warm child; when it churns the normal probe-protected subscribe machinery elects
  // ONE new root (the closest self-roots, we re-home under it) — no bespoke local-only
  // promotion to split. The prefetched cache makes whichever backup wins take over
  // gap-free (it already holds the history a since:'all' joiner will ask for).
  // Queued (task #332, I-11): a joining relay receives its whole region's role
  // mass as a burst of REPLICATEs; processed inline they starve the event loop
  // (missed keepalives → mesh eviction → the join-storm collapse). The handler
  // returns the routing verdict immediately and the body drains through the
  // time-sliced pump. Role state is read at PROCESSING time, not arrival time.
  async _onReplicate(payload, meta) {
    if (meta.targetId !== this.nodeId) return;          // routed to me as the backup
    // RI-2 (Orion 867c3048): a bridge never holds a backup (_neverRoot). Not
    // consumed, so the sender credits no replica and its verdict is 'failed'.
    if (this._neverRoot) return;
    // REGION ROLES: no backup outside the topic's region. Same answer: not
    // consumed, no replica credited. A root keeps its UNION_AT_ROOT path below.
    if (this._regionRoles) {
      let tb = null; try { tb = idBig(payload.topicId); } catch { tb = null; }
      if (tb !== null && !this.axonRoles.get(tb)?.isRoot && this._regionIneligible(tb)) { this._regionRefuse('backup', tb); return; }
    }
    // Root-side: UNION_AT_ROOT (keep the claim, converge to the union). Else:
    // enter the BACKUP nature. Both are the REPLICATE policy hooks in
    // _syncIngest; the body drains through the time-sliced pump (I-11).
    // DEPENDENCY (row 4): the principal this payload will install as
    // role.backupOf when processed — the same derivation _syncIngest uses.
    // Declared here so the duty gate sees it while the work is queued.
    let dep = null;
    if (payload.from && isHexId(lc(payload.from))) dep = lc(payload.from);
    else if (meta?.fromId != null) { try { dep = lc(idHex(idBig(meta.fromId))); } catch { /* unresolvable: no pin */ } }
    const how = await this._ingestEnqueue(() => this._syncIngest(payload, meta, 'REPLICATE'), dep);   // inline path completes here; queued path returns at once
    // 4.160.0 (Aster 0fe7b43e; shape Orion e4d19e7b). 'consumed' has always meant
    // "taken for ingest", and it is answered for a frame that was queued and for
    // one dropped at a full queue. A sender running REPLICATE_DELTA marks its
    // content pushes with `rd` and is told what was KEPT, in the reply this RPC
    // already returns. A sender that sends no `rd` gets the answer it always got.
    if (!payload.rd || typeof payload.rd !== 'object') return 'consumed';
    return { consumed: true, retained: this._replicaRetained(payload, dep, how) };
  },
  // RETAINED: true only when the ingest RAN TO ITS END in this call, every body
  // the frame carried is now held (or stands killed), and the frame continues
  // what this role already confirmed FROM THIS SENDER:
  //   a full push (since null) starts a chain at rd.hw;
  //   a delta (since S -> hw) is accepted only if the chain stands at S.
  // The chain is this node's own record. It is dropped when a frame for the
  // topic is queued or dropped, when a body the frame carried is not held, when
  // the caps evict a body (_cachePush), and when the sender changes. A backup
  // holding MORE than the root (a superset) does not break it.
  // DOES THE RECORD HELD HERE COVER THE DELETION IN THE FRAME (Aster 28643872).
  // A tombstone KEY is not that. One message can carry successive deletion
  // records (the author kills again; _onKill advances the tombstone), and a
  // record outlives its use until the sweep removes it. The record held covers
  // the one sent only when it is CURRENT (not past its own expiry) and, by the
  // ordering the kill path already uses:
  //   the frame carries a signed kill -> this node holds a signed kill by the
  //     SAME author that is not older on the author's clock (authorAfter);
  //   the frame carries none (proof-less carrier) -> the held root stamp is
  //     not below the frame's.
  _tombCovers(role, d) {
    const t = role.tombstones.get(d.msgId);
    if (!t || !((t.exp ?? 0) > this._now())) return false;
    const k = (this._killProofs && d.kill && typeof d.kill === 'object') ? d.kill : null;
    if (k) {
      const h = t.kill;
      if (!h || lc(h.signerPubkey ?? '') !== lc(k.signerPubkey ?? '')) return false;
      return !authorAfter(k.ts, k.seq, h.ts, h.seq);            // the frame's kill is not strictly after the one held
    }
    return !Number.isFinite(d.killTs) || (Number.isFinite(t.killTs) && t.killTs >= d.killTs);
  },
  _replicaRetained(payload, fromHex, how) {
    let tb = null; try { tb = idBig(payload.topicId); } catch { tb = null; }
    const role = tb !== null ? this.axonRoles.get(tb) : null;
    if (!role) return false;
    const rd = payload.rd;
    const drop = () => { role.replicaChain = null; return false; };
    if (how !== 'inline' || !fromHex || !Number.isFinite(rd.hw)) return drop();
    // 4.174.0 (Orion 2febed42 C, Aster eefe84db): on a latest-only role a body
    // this push carried counts as retained when ingest VERIFIED it in this very
    // push and found it superseded, AND a body at least as new is still held
    // now. The raw frame's timestamp is never enough: an item that failed its
    // envelope, topic or generation check is not in the set and is not covered.
    const sup = this._replicaSuperseded?.get(payload) ?? null;
    const newestHeld = (sup && role.latestOnly === true)
      ? role.cache.reduce((t, e) => Math.max(t, e.publishTs ?? -Infinity), -Infinity) : -Infinity;
    for (const m of (Array.isArray(payload.msgs) ? payload.msgs : [])) {
      if (!m) return drop();
      if (role.cacheIds.has(m.msgId) || role.tombstones.has(m.msgId)) continue;
      if (sup && sup.has(m.msgId) && newestHeld >= sup.get(m.msgId)) continue;
      return drop();
    }
    // DELETIONS TOO (Aster 650e31bf). Every push carries the sender's active
    // deletion records, and the eager kill path confirms a kill on this answer.
    // A record this node did not install is not retained.
    for (const d of (Array.isArray(payload.dels) ? payload.dels : [])) {
      if (!d || !d.msgId || !this._tombCovers(role, d)) return drop();
    }
    if (rd.since === null || rd.since === undefined) {
      // WF-3 (Orion d44026ba): a full push cut into parts stands the chain only
      // when its LAST part is retained, each part in order. Installing it on
      // part 1 let a delta step a backup to current while parts 2..N were still
      // out, or lost.
      const of = Number.isInteger(payload.of) ? payload.of : 1;
      const part = Number.isInteger(payload.part) ? payload.part : 1;
      if (of <= 1) { role.replicaStage = null; role.replicaChain = { from: fromHex, hw: rd.hw }; return true; }
      if (part === 1) { role.replicaChain = null; role.replicaStage = { from: fromHex, hw: rd.hw, of, next: 2 }; return true; }
      const s = role.replicaStage;
      if (!s || s.from !== fromHex || s.hw !== rd.hw || s.of !== of || s.next !== part) { role.replicaStage = null; return drop(); }
      if (part < of) { s.next = part + 1; return true; }
      role.replicaStage = null; role.replicaChain = { from: fromHex, hw: rd.hw }; return true;
    }
    const c = role.replicaChain;
    if (c && c.from === fromHex && c.hw === rd.since) { c.hw = rd.hw; return true; }
    return drop();
  },

  // ── DELIVER (parent → subscriber; a relay re-fans down the tree) ──────
  async _onDeliver(payload, meta) {
    if (meta.targetId !== this.nodeId) return;        // forward (intermediate hop)
    const topicBig = idBig(payload.topicId);
    // ARMED, a DELIVER that names a generation re-pins only if the attachment
    // decision below accepts it (Aster TL-B11: the decision precedes every
    // control effect, the pin included). Unarmed, or a frame naming no
    // generation (an older kernel), re-pins as 4.116.0 did.
    // THE ATTACHMENT DECISION (Topic Lifetime 4.1; Aster TL-B07, B11, B12), made
    // ONCE here and read by the pin below and the attachment block further down.
    // Three outcomes per holder (a relay role, this node's own subscription):
    //   'commit'  the frame echoes a nonce of an attempt NEWER than the last
    //             committed one: this is the reply to our own request, the
    //             selected transition — any generation, any parent; commits it.
    //   'data'    the frame echoes a nonce we recognise as obsolete or already
    //             committed, or one we do not recognise at all: a delayed or
    //             repeated reply; bodies are kept, nothing else moves — no
    //             attachment, no pin, no custody credit.
    //   'forward' the frame echoes nothing (fan-out) AND comes from the parent
    //             we currently select (the pinned upstream) AND names the
    //             current root at an epoch not lower: the parent's own
    //             generation moved forward; accepted. Fan-out from any other
    //             node, or naming another root, or before a first attachment,
    //             is 'data'. Same root and epoch do not identify the parent.
    // ONE record per topic (TL-B13): the relay role and the node's own reader
    // share it, so there is exactly one decision and one selected parent.
    const gated = this._topicLifetime && payload.from && this._genValid(payload.gen);
    let decision = null;   // { v: 'commit'|'data'|'forward', k, g, fromHex, a }
    if (gated) {
      const g = this._genNorm(payload.gen);
      const fromHex = lc(payload.from);
      const nonce = typeof payload.attach === 'string' ? payload.attach : null;
      const pin = (this._upstream.get(topicBig) || [])[0] || null;
      const a = this._attach.get(topicBig) || null;
      const role0 = this.axonRoles.get(topicBig);
      let v = 'data', k = 0;
      if (role0 && role0.isRoot) v = 'data';                              // a root is attached to nothing
      else if (nonce) {
        k = (a && a.attempts && a.attempts.has(nonce)) ? (a.attempts.get(nonce) | 0) : 0;   // an attempt in the window; older ones are unknown
        v = (k > 0 && k > ((a && a.committed) | 0)) ? 'commit' : 'data';
      } else if (a && a.gen && pin && fromHex === pin && a.gen.root === g.root && (g.epoch | 0) >= (a.gen.epoch | 0)) v = 'forward';
      decision = { v, k, g, fromHex, a };
    }
    // HANDOVER (armed): the SELECTED parent (the pin, or the reply to our own
    // live attempt) names a child to take its seat; the pin and the attachment's
    // parent move to the child, the generation and the attempt do not.
    if (gated && typeof payload.delegate === 'string' && isHexId(lc(payload.delegate)) && lc(payload.delegate) !== lc(idHex(this.nodeId))) {
      // THE SAME FENCE AS EVERY OTHER CONTROL EFFECT (Aster b0748c4c X2): a
      // handover rides a frame the decision accepted — a reply to a live newer
      // attempt, or fan-out from the selected parent at the current root at an
      // epoch not lower. An obsolete attempt or an older epoch moves nothing,
      // whoever sent it.
      const fromSelected = decision.v !== 'data';
      if (fromSelected) {
        const child = lc(payload.delegate);
        const a = decision.a || { gen: null, from: null, nonce: null, seq: 0, attempts: new Map(), committed: 0 };
        // THE ACCEPTED GENERATION GOES WITH THE PARENT CHANGE (Aster 31f7527f X3):
        // a forward handover names the selected parent's newer epoch and the
        // attachment follows it, as the same frame without a delegate would;
        // the attempt advances only on a commit.
        if (decision.v === 'commit') a.committed = decision.k;
        a.gen = decision.g;
        a.from = child; this._attach.set(topicBig, a);
        this._upstream.set(topicBig, [child]);
        const s = this.mySubscriptions.get(topicBig); if (s) s.interval = this.renewFastMs;
        const role1 = this.axonRoles.get(topicBig);
        if (role1 && !role1.isRoot) { role1.upstreamHeld = new Set(); role1.upstreamHeldFrom = child; }
        this._log('info', 'delegated-by-parent', { topic: idHex(topicBig).slice(0, 12), from: decision.fromHex.slice(0, 10), to: child.slice(0, 10) });
      } else {
        this._log('info', 'delegate-ignored', { topic: idHex(topicBig).slice(0, 12), from: decision.fromHex.slice(0, 10), why: 'not-selected-parent' });
      }
      return 'consumed';
    }
    const accepted = !gated || decision.v !== 'data';
    if (payload.from && accepted) {
      const fromHex = lc(payload.from);
      const prev = this._upstream.get(topicBig);
      // Re-pin to our relay. If the relay CHANGED (re-home after a churn), snap the
      // adaptive renewal interval back to fast — so we monitor the new attachment
      // closely and re-home quickly again if it too churns (the mobile common case).
      if ((!prev || prev[0] !== fromHex)) {
        const s = this.mySubscriptions.get(topicBig);
        if (s) s.interval = this.renewFastMs;
      }
      this._upstream.set(topicBig, [fromHex]);
      this._disc(topicBig, 'sub-root', { root: fromHex ? String(fromHex).slice(0, 12) : null });
    }

    const role = this.axonRoles.get(topicBig);        // set iff I'm a relay → re-fan
    // ATTACHMENT (Topic Lifetime 4.1, Aster TL-B01): the generation this DELIVER
    // names is the one this node is attached to; a notice or a REHOME binds to it
    // exactly. Recorded on the relay role and, for a reader, on the manager.
    // FORWARD ONLY within a root (Aster 848688cb TL-B04): a delayed DELIVER of
    // an older epoch of the SAME root never rolls the attachment back, so an
    // old notice cannot be made to match again by reordered traffic. A
    // different root is a different generation and re-attaches (no global
    // epoch order across roots). The bodies in an obsolete DELIVER are still
    // valid bodies and are handled below; only the attachment ignores it.
    // CUSTODY EVIDENCE IS BOUND TO THE ATTACHMENT (TL-B05): when the upstream
    // or the generation changes, a relay's upstreamHeld set is cleared — an
    // old sender having once sent a body says nothing about the current one.
    // AUTHORIZED OR FORWARD-ONLY (Aster 0cfdd82d TL-B07). A DELIVER that echoes
    // this node's current or previous attachment nonce answers ITS OWN SUB and
    // may attach to any generation it names (that is the selected transition);
    // one that echoes nothing is fan-out and may only ADVANCE the attachment
    // within the current root (same root, epoch not lower), never switch
    // roots and never make a first attachment. A different root id alone is
    // not evidence of a new selection. `deliverAccepted` is read below: body
    // custody is credited only from an accepted current-generation DELIVER.
    let deliverAccepted = false;
    if (decision) {
      const { g, fromHex, v, k } = decision;
      if (v !== 'data') {
        const a = decision.a || { gen: null, from: null, nonce: null, seq: 0, attempts: new Map(), committed: 0 };
        if (v === 'commit') a.committed = k;                               // this attempt's selection is committed; older replies are data only
        const changed = !a.gen || a.gen.root !== g.root || (a.gen.epoch | 0) !== (g.epoch | 0) || a.from !== fromHex;
        a.gen = g; a.from = fromHex;
        this._attach.set(topicBig, a);
        if (role && !role.isRoot) {
          if (changed || role.upstreamHeldFrom !== fromHex) { role.upstreamHeld = new Set(); role.upstreamHeldFrom = fromHex; }
          deliverAccepted = true;
        }
      } else {
        this._log('info', 'deliver-attachment-ignored', { topic: idHex(topicBig).slice(0, 12), from: fromHex.slice(0, 10), gen: g.root.slice(0, 10), epoch: g.epoch, nonce: typeof payload.attach === 'string', k, reader: this.mySubscriptions.has(topicBig) });
      }
    }
    for (const m of (Array.isArray(payload.msgs) ? payload.msgs : [])) {
      if (!m) continue;
      if (m.del) {
        // A propagated proof is verified + BOUND (topicId+msgId+signer) BEFORE it can
        // be retained or re-fanned (Aster B1). A proof that fails is stripped, so
        // _applyKill installs the tombstone WITHOUT an unverified/cross-carrier proof.
        let mm = m;
        if (this._killProofs && m.kill && !(await this._verifyKillProof(role, topicBig, m))) { const { kill, ...rest } = m; mm = rest; }
        else if (!this._killProofs && m.kill) { const { kill, ...rest } = m; mm = rest; }
        if (mm.claims) { const { claims, ...rest } = mm; mm = this._killProofs ? { ...rest, claims: await this._verifyKillClaims(role, topicBig, mm) } : rest; }
        // THE READER'S SHARE IS RECORDED AT THE ACCEPTED DELIVER, VERSIONED OR NOT (revision 6; Aster c1f576e9). An accepted
        // DELIVER that names no generation still comes through THIS attachment, and the deletion it carries is the
        // attachment's to hold until the attachment ends. Without a share of its own the record was untagged; the
        // next grant listing the same deletion made the backup its ONLY owner, and the end of the appointment took the
        // record while the reader was still attached: a late body then entered.
        this._applyKill(role, topicBig, mm, null, (deliverAccepted && decision && decision.g) ? { root: decision.g.root, epoch: decision.g.epoch, duty: 'attach' }
          // no generation named: the kernel makes no acceptance decision for such a DELIVER and applies it as it always did, so
          // the share is recorded wherever it is applied, at any node that is not the root (a root is attached to nothing)
          : ((this._topicLifetime && !gated && role && !role.isRoot) ? { duty: 'attach', unversioned: true } : null));
        continue;
      }
      // 4.131.0 (Aster 61bad8a8 R2): DELIVER bodies are not verified on this
      // path, so a frame may only remove a tombstone (revoke or supersede) after
      // its envelope verifies and binds to the msgId. The verdict is re-read
      // after the await; a supersede commits only once the body is cached.
      let tv = this._tombstoneVerdict(role, m.msgId, m.json, m.publishTs, { stampTrusted: !!(this._topicLifetime && deliverAccepted) });
      if (tv?.kind === 'suppress') continue;                               // killed → suppress (don't cache/deliver/re-fan)
      if (tv) {
        let ok = false;
        // ...and binds to THIS topic: the msgId omits the topic, so the same
        // signed content on another topic carries the same msgId (Orion D2).
        try {
          const env = JSON.parse(m.json);
          ok = env?.msgId === m.msgId && (await verifyEnvelope(env))?.ok === true
            && (await deriveTopicIdBig({ region: env.topic?.region, owner: env.topic?.owner, name: env.topic?.name, write: env.topic?.write })) === topicBig;
        } catch { ok = false; }
        if (!ok) { this._log('warn', 'tombstone-unverified-body', { msgId: String(m.msgId).slice(0, 12), kind: tv.kind }); continue; }
        tv = this._tombstoneVerdict(role, m.msgId, m.json, m.publishTs, { stampTrusted: !!(this._topicLifetime && deliverAccepted) });
        if (tv?.kind === 'suppress') continue;
        // Provenance (Orion e47eb97c, D1): armed, a supersede is taken only
        // from an ACCEPTED current-generation DELIVER (as TL-B08 credits
        // custody); a data-only or ungated frame cannot lift a kill.
        if (tv?.kind === 'supersede' && this._topicLifetime && !deliverAccepted) { this._log('warn', 'tombstone-unaccepted-deliver', { msgId: String(m.msgId).slice(0, 12) }); continue; }
      }
      // the CURRENT upstream SENT this body: it holds it (Topic Lifetime 4.7, TL-B02/B05). Armed only; the set is bound to the attachment above and pruned with the cache.
      if (deliverAccepted && role.upstreamHeldFrom === lc(payload.from)) { (role.upstreamHeld ??= new Set()).add(m.msgId); }   // credited only by an ACCEPTED current-generation DELIVER (TL-B08)
      if (role && !role.cacheIds.has(m.msgId)) {       // relay: cache once + re-fan once
        // LATEST-ONLY needs the topic's kind; this path is unverified, so the body's
        // descriptor counts only if it derives to THIS topic id (once per role).
        if (role.latestOnly === undefined) {
          try {
            const d = JSON.parse(m.json)?.topic;
            if (d && await deriveTopicIdBig({ region: d.region, owner: d.owner, name: d.name, write: d.write }) === topicBig) this._noteMetricRole(role, d);
          } catch { /* undecided: cached as an ordinary topic until a bound body arrives */ }
        }
        const pushed = this._cachePush(role, { msgId: m.msgId, publishTs: m.publishTs, json: m.json, seq: m.seq });
        // 4.174.0 (Orion 2febed42 B, Aster eefe84db): a latest-only body older
        // than the newest held was not cached. Keep the edge receipt; send it on
        // to no child and to no app. seq does NOT move here (Aster 127b0715,
        // Orion 9f6c6eb6): this path is unverified and the body is discarded.
        // The counter is recovered on VERIFIED stamped ingest (_ingestStamped).
        if (pushed === 'superseded') { this._edgeRecv(m.msgId, lc(payload.from)); continue; }
        if (tv) {                                        // a tombstone stood: it falls only with a cached body (Orion D3)
          if (!role.cacheIds.has(m.msgId)) continue;     // not cached: no fan-out, no app delivery, the tombstone stands
          this._tombstoneCommit(role, m.msgId, tv);
        }
        if (Number.isFinite(m.seq) && m.seq > role.seq) role.seq = m.seq;   // keep counter ready if we're promoted to root
        this._fanout(role, m, lc(payload.from));       // exclude the sender (m carries seq)
      }
      this._edgeRecv(m.msgId, lc(payload.from));   // edge-join receipt: from=upstream sender, to=self (Aster c755397a)
      // 4.174.0 (Orion 34331633 1B): on a latest-only topic a snapshot no newer
      // than the newest this app has seen goes no further. A leaf decides the
      // class from a bound descriptor; a relay reads its role (Orion ab2c3712:
      // a merge-pinned older snapshot already in cacheIds skips the cache block
      // above, and must not reach this node's own app either).
      if (this.mySubscriptions.has(topicBig) && (role ? role.latestOnly === true : await this._leafLatestOnly(topicBig, m.json) === true)) {
        const prev = this._lastSeenTsByTopic.get(topicBig);
        if (Number.isFinite(prev) && Number.isFinite(m.publishTs) && m.publishTs <= prev) continue;
      }
      this._deliverToApp(topicBig, m.json, m.msgId, m.publishTs, m.seq);
    }
    return 'consumed';
  },

  // Fan a stamped message to every subscriber (optionally excluding the sender).
  _fanout(role, msg, excludeHex) {
    const gen = this._topicLifetime ? this._genCarried(role) : null;   // Topic Lifetime 4.1: a DELIVER names the generation it serves
    const base = { topicId: idHex(role.topicId), from: idHex(this.nodeId), msgs: [msg], ...(gen ? { gen } : {}) };
    // Publish-time expectation ledger (DRAFT, gated) — record the believed
    // recipient/lease set BEFORE the sends, at every fanning node. See _fanoutLedger.
    if (this._latTrace) this._fanoutLedger(role, msg?.msgId, excludeHex);
    for (const subHex of role.subscribers.keys()) {
      if (excludeHex && subHex === excludeHex) continue;
      this._route(idBig(subHex), T.DELIVER, { ...base });
    }
  },

  // Replay the cache delta (publishTs > since) to one subscriber, chunked by
  // bytes. `ping` forces a (possibly empty) deliver so a freshly-seated
  // subscriber repins to us even when the cache has nothing newer.
  // `latest` (since:'latest') also includes the single NEWEST retained entry
  // regardless of age — folded into this same DELIVER, no extra message. The
  // ts-floor delta can't express "newest regardless of age": a current value
  // published before the subscriber's now-anchored floor sits below it and is
  // filtered out (the "subscribe latest → no callback" bug). Receiver dedups.
  _replayTo(role, subHex, sinceTs, ping, latest = false, attach = null) {
    const subBig = idBig(subHex);
    const isSelf = subBig === this.nodeId;
    const genT = this._topicLifetime ? this._genCarried(role) : null;   // Topic Lifetime 4.1
    // The reply to a SUB echoes its attachment nonce on every DELIVER it sends
    // (TL-B07): that is what makes it an authorized attachment at the receiver.
    const gx = { ...(genT ? { gen: genT } : {}), ...(this._topicLifetime && attach ? { attach } : {}) };
    let batch = [], bytes = 0, sent = false;
    const inBatch = new Set();
    const room = Math.max(1024, WIRE_PACK_BODY - utf8Bytes(JSON.stringify({ topicId: idHex(role.topicId), from: idHex(this.nodeId), ...gx })));
    const flush = () => {
      if (!batch.length) return;
      sent = true;
      if (isSelf) for (const m of batch) this._deliverToApp(role.topicId, m.json, m.msgId, m.publishTs, m.seq);
      else this._route(subBig, T.DELIVER,
        { topicId: idHex(role.topicId), from: idHex(this.nodeId), msgs: batch, ...gx });
      batch = []; bytes = 0;
    };
    // 4.174.0 (Orion 34331633): a latest-only topic replays its newest snapshot
    // only. An older one a merge pins or custody keeps is held for the round; it
    // is never sent to a reader over the newer.
    const replayed = role.latestOnly === true ? [this._newestEntry(role)].filter(Boolean) : role.cache;
    for (const c of replayed) {
      if (c.publishTs <= sinceTs) continue;
      // 4.164.0: the batch is budgeted by what it costs ON THE WIRE (UTF-8 bytes,
      // the body's escaping included), to the frame target. It was 96 KiB of
      // body length, which left as a frame of up to about 229 KB.
      const e = { json: c.json, publishTs: c.publishTs, msgId: c.msgId, seq: c.seq };
      const cost = wireEntryBytes(e);
      if (batch.length && bytes + cost > room) flush();
      batch.push(e);
      inBatch.add(c.msgId);
      bytes += cost;
    }
    if (latest && role.cache.length) {               // ensure the current value rides along
      const newest = this._newestEntry(role);
      if (!inBatch.has(newest.msgId)) {
        const e = { json: newest.json, publishTs: newest.publishTs, msgId: newest.msgId, seq: newest.seq };
        if (batch.length && bytes + wireEntryBytes(e) > room) flush();
        batch.push(e);
      }
    }
    flush();
    // Self-heal kills: re-send EVERY active (non-expired) tombstone on each
    // renewal — NOT gated on `since`. A since-delta can't express "you're missing
    // an OLD deletion": a node that missed the kill but kept receiving newer
    // messages has a `since` already PAST killTs, so a killTs>since gate would
    // never backfill it → it keeps the killed body forever and serves it to late
    // subscribers (the v4.8.7 permanent-leak edge found by the soak). Replaying all
    // live tombstones guarantees convergence; the receiver dedups idempotently
    // (tombstone-set gate on re-fan + exactly-once kill key on app delivery), so a
    // sub that already has them does no extra work. Bounded by the TTL'd tombstone
    // set. Carries killTs+signer so the receiver's tombstone matches.
    const dels = [];
    for (const [tgt, tomb] of role.tombstones) {
      if ((tomb?.exp ?? 0) > this._now()) dels.push({ del: true, msgId: tgt, killTs: tomb.killTs, signer: tomb.signer ?? null, publishTs: tomb.killTs, seq: tomb.seq, ...(this._killProofs && tomb.kill ? { kill: tomb.kill } : {}), ...(this._killProofs && tomb.claims?.size ? { claims: [...tomb.claims.values()] } : {}) });
    }
    if (dels.length) {
      sent = true;
      if (isSelf) for (const dm of dels) this._deliverKillToApp(role.topicId, dm.msgId, dm.killTs, dm.seq);
      else {
        // 4.164.0: the tombstone batch had no budget at all. Cut to the target.
        for (const part of packWireParts(dels, [], room, room)) {
          this._route(subBig, T.DELIVER, { topicId: idHex(role.topicId), from: idHex(this.nodeId), msgs: part.msgs, ...gx });
        }
      }
    }
    if (ping && !sent && !isSelf) {                    // repin even with no history
      this._route(subBig, T.DELIVER, { topicId: idHex(role.topicId), from: idHex(this.nodeId), msgs: [], ...gx });
    }
  },

  _replayLocal(role, sinceTs, latest = false) {
    const seen = new Set();
    const replayed = role.latestOnly === true ? [this._newestEntry(role)].filter(Boolean) : role.cache;   // 4.174.0: as _replayTo
    for (const c of replayed) if (c.publishTs > sinceTs) { this._deliverToApp(role.topicId, c.json, c.msgId, c.publishTs, c.seq); seen.add(c.msgId); }
    if (latest && role.cache.length) {               // since:'latest' — newest regardless of age
      const newest = this._newestEntry(role);
      if (!seen.has(newest.msgId)) this._deliverToApp(role.topicId, newest.json, newest.msgId, newest.publishTs, newest.seq);
    }
    // kills replay alongside the cache (exactly-once on the kill-specific key).
    for (const [tgt, tomb] of role.tombstones) if ((tomb?.exp ?? 0) > this._now()) this._deliverKillToApp(role.topicId, tgt, tomb.killTs, tomb.seq);
  },

  // Apply a (verified) kill: a kill is a publish-with-a-delete-side-effect. We
  // record a TOMBSTONE keyed by the target msgId — carrying the kill's stamp
  // (killTs) and its authorizing signer — drop the target from cache, and fan the
  // delete down ONCE. The tombstone is now first-class replayable state (see the
  // tombstone emit in _replayTo/_replayLocal): a subscriber that missed the live
  // delete re-acquires it on its next renewal, exactly like a missed publish
  // re-acquires from cache. Idempotent: the fan-out + cache-drop happen only the
  // first time we see the kill (tombstone-gated).
  // RETURNS false when refused at the cut (dual-root packet 4(d)); the caller
  // propagates it. Tombstones are mutations too, and they commit first.
  _applyKill(role, topicBig, m, cut = null, genTag = null) {
    const target = m.msgId;
    // OWNERSHIP IS A SET (Aster ef073745): the same deletion can arrive through
    // several live obligations, and each one that delivered it owns it; the
    // record goes only when its last owner ends. Armed only; untagged means
    // the carrier named no generation (a root's own, a legacy grant).
    // AN OWNER IS A DUTY OF A GENERATION, not a generation (revision 4; Aster e10f68a7): the backup appointment by
    // A/1 and the reader's attachment to the same A/1 are two owners. The end of one leaves the other's share.
    // An attachment whose DELIVERs name no generation has ONE key of its own. It names no generation because there is none
    // to name; it is never rewritten to a current one. It ends with that attachment (topicLifetime.js, UNVERSIONED_ATTACH).
    const ownerKey = genTag ? (genTag.unversioned ? UNVERSIONED_ATTACH : `${genTag.duty === 'attach' ? 'attach' : 'backup'}|${genTag.root}:${genTag.epoch | 0}`) : null;
    const own = (tomb) => { if (ownerKey && tomb) { (tomb.owners ??= new Set()).add(ownerKey); } };
    if (role && !this._cutHolds(role, cut)) {
      this._log('info', 'cut-refused', { topic: idHex(topicBig).slice(0, 12), at: 'applyKill', msgId: String(target).slice(0, 12), gated: !!role.merge?.gate, gen: role.gen | 0, gen0: cut ? cut.gen0 : null });
      return false;
    }
    // 4.131.0 (Orion KP-2/KP-3, CL-3): a carried proof (kill OR claim) that is NOT
    // after the kill this node already superseded (role.superseded, RAK-1a) is
    // that old kill again, whatever stamp the carrier gives it. Once a
    // republication superseded a kill here, the only kill that can retract that
    // msgId is one by the republication's author signed after the superseded
    // kill; a foreign or older one is dropped.
    const sup = role?.superseded?.get(target);
    const supLive = !!(sup && sup.exp > this._now());
    const staleK = (k) => supLive && ((sup.signer && lc(k?.signerPubkey ?? '') !== sup.signer) || !authorAfter(k?.ts, k?.seq, sup.authorTs, sup.authorSeq));
    let mKill = (role && m.kill && typeof m.kill.msgId === 'string' && m.kill.msgId === target) ? m.kill : null;
    let staleProof = !!(mKill && staleK(mKill));
    if (supLive && Array.isArray(m.claims)) m = { ...m, claims: m.claims.filter(k => !staleK(k)) };
    // Orion CL-7a: a stale kill may ride with a VALID claim by the republication's
    // author (a merged loser's {signer: foreign, kill: stale, claims: [kill2]}).
    // The stale kill is dropped; the surviving author claim decides.
    if (staleProof && this._killProofs && sup?.signer && Array.isArray(m.claims)) {
      const sc = m.claims.find(k => lc(k?.signerPubkey ?? '') === sup.signer) || null;
      if (sc) {
        const { kill: _stale, ...rest } = m; m = rest; mKill = null; staleProof = false;
        if (!role.cache.some(c => c.msgId === target)) { m = { ...m, signer: sup.signer, kill: sc, claims: [] }; mKill = sc; }
      }
    }
    if (role && !role.tombstones.has(target)) {
      if (staleProof) {
        this._log('info', 'kill-superseded-ignored', { msgId: String(target).slice(0, 12), killAuthorTs: mKill.ts, supersededTs: sup.authorTs });
        return;
      }
      // A body held here proves its author (msgId binds the publisher), so the
      // body decides whether this deletion is for it:
      //  - CL-3b: it must come from that author: their proof, their claim, or
      //    (proof-less legacy carrier) their signer. Any other is refused.
      //  - CL-6: an author proof or claim must be AFTER the held body on the
      //    author's clock; an older one retracts an earlier publication of the
      //    same msgId, whatever stamp it carries (no superseded record needed:
      //    a handoff heir or new backup holds none).
      //  - CL-5b: a verified author proof or claim is authoritative, so the
      //    root-stamp test (RAK-1b) does not apply to it: it becomes this
      //    marker's signer and kill, stamped past the held body.
      //  - RAK-1b: a proof-less legacy carrier stamped BELOW the held body
      //    retracts an earlier publication. Ignore it.
      const held = role.cache.find(c => c.msgId === target);
      if (held) {
        let heldAuthor = null, hTs = null, hSeq = null;
        try { const e = JSON.parse(held.json); heldAuthor = lc(e?.signerPubkey ?? '') || null; hTs = e?.ts; hSeq = e?.seq; } catch { heldAuthor = null; }
        if (heldAuthor) {
          const byProof = !!(mKill && lc(mKill.signerPubkey) === heldAuthor);
          const authorClaim = (!byProof && this._killProofs && Array.isArray(m.claims)) ? (m.claims.find(k => lc(k?.signerPubkey ?? '') === heldAuthor) || null) : null;
          const byLegacy = !mKill && !authorClaim && lc(m.signer ?? '') === heldAuthor;
          if (!byProof && !authorClaim && !byLegacy) {
            this._log('warn', 'del-not-by-body-author', { msgId: String(target).slice(0, 12), signer: String(m.signer ?? '').slice(0, 10) });
            return;
          }
          const ak = byProof ? mKill : authorClaim;
          if (ak) {
            if (Number.isFinite(hTs) && authorAfter(hTs, hSeq, ak.ts, ak.seq)) {   // the held body is strictly AFTER this kill
              this._log('info', 'kill-predates-held-body', { msgId: String(target).slice(0, 12), killAuthorTs: ak.ts, bodyTs: hTs });
              return;
            }
            let kts = m.killTs, kseq = m.seq;
            if (!(Number.isFinite(kts) && Number.isFinite(held.publishTs) && kts > held.publishTs)) {
              if (role.isRoot) { kts = Math.max(role.lastTs + 1, this._now(), (Number.isFinite(held.publishTs) ? held.publishTs : 0) + 1); role.lastTs = kts; kseq = ++role.seq; }   // Orion CL-7a: never at or below the held body
              else kts = (Number.isFinite(held.publishTs) ? held.publishTs : 0) + 1;
            }
            m = { ...m, signer: heldAuthor, kill: ak, killTs: kts, publishTs: kts, seq: kseq, claims: [] };
          } else if (Number.isFinite(m.killTs) && Number.isFinite(held.publishTs) && m.killTs < held.publishTs) {
            this._log('info', 'tombstone-predates-body', { msgId: String(target).slice(0, 12), killTs: m.killTs, publishTs: held.publishTs });
            return;
          }
        } else if (Number.isFinite(m.killTs) && Number.isFinite(held.publishTs) && m.killTs < held.publishTs) {
          this._log('info', 'tombstone-predates-body', { msgId: String(target).slice(0, 12), killTs: m.killTs, publishTs: held.publishTs });
          return;
        }
      }
    }
    // A retracted message has no durability obligation left. Cancel it BEFORE
    // the tombstone/fan-out work below, so no retry can outlive the retraction
    // (Aster: the kill must cancel atomically and preserve the tombstone).
    this._durability?.cancel(role, target);
    const killTs = m.killTs ?? this._now();
    const seq = m.seq;                                 // root-assigned dense counter for this kill
    if (role && Number.isFinite(seq) && seq > role.seq) role.seq = seq;   // recover counter (kill occupied a slot)
    // SIGNED-KILL PROOF (Aster Phase-3 blocker b): retain + transport a proof ONLY when
    // it is BOUND to this carrier — the kill's target IS this tombstone's target and it
    // binds to this topic. The SIGNATURE was already verified by the caller (_onKill's
    // verifyKill for a direct kill; _taVerifyBoundKill on every propagation funnel, which
    // also checks the signer and STRIPS an unverified proof before it reaches here). This
    // is the synchronous binding gate; a mismatched proof is never retained or re-fanned.
    let proof = null;
    if (this._killProofs && !staleProof && m.kill && typeof m.kill.msgId === 'string' && m.kill.msgId === target) {
      try { if (m.kill.topicId != null && idBig(m.kill.topicId) === topicBig) proof = m.kill; } catch { proof = null; }
    }
    // When a proof is retained, the proof's VERIFIED signer is authoritative and stamps
    // the tombstone + every proof-bearing marker we emit, so a receiver's _taVerifyBoundKill
    // (which now requires a present matching carrier signer) always accepts it — never an
    // internally inconsistent carrier (Aster S1/S2). Flag-off / proof-less keeps m.signer.
    let proofSigner = proof ? lc(proof.signerPubkey) : null;
    const existing = role ? role.tombstones.get(target) : null;
    if (existing) own(existing);                      // a second obligation delivering the same deletion owns it too
    // Claims: verified kills of this msgId by signers OTHER than the tombstone's.
    // Recorded, carried, never promoted to the tombstone's signer (Orion KP-1);
    // the arriving body's author decides between them (see _tombstoneVerdict).
    const addClaims = (tomb, list) => {
      let added = 0;
      for (const k of list) {
        const s = lc(k?.signerPubkey ?? '');
        if (!s || s === lc(tomb.signer ?? '')) continue;
        const map = (tomb.claims ??= new Map());
        const cur = map.get(s);
        if (cur) { if (authorAfter(k.ts, k.seq, cur.ts, cur.seq)) { map.set(s, k); added++; } continue; }   // Orion CL-1c: a claimant's newer kill advances its claim
        if (map.size < 4) { map.set(s, k); added++; }
      }
      return added;
    };
    const carried = (this._killProofs && Array.isArray(m.claims)) ? m.claims : [];
    if (role && existing) {
      const conflict = proof && existing.signer && lc(existing.signer) !== proofSigner ? [proof] : [];
      const added = addClaims(existing, [...conflict, ...carried]);
      if (conflict.length) { proof = null; proofSigner = null; }   // a foreign proof is a claim, never this tombstone's proof
      // Orion CL-7b: the tombstone's OWN author's newer kill can arrive as a claim
      // on a foreign-signed marker. addClaims skips the tombstone's signer, so use
      // it as this tombstone's proof: the advance / upgrade below then applies it.
      if (!proof && existing.signer) {
        const own = carried.find(k => lc(k?.signerPubkey ?? '') === lc(existing.signer) && k?.msgId === target);
        if (own) { proof = own; proofSigner = lc(own.signerPubkey); }
      }
      if (added) {
        this._log('info', 'tombstone-claim-added', { msgId: String(target).slice(0, 12), claims: existing.claims.size });
        this._fanout(role, { del: true, msgId: target, killTs: existing.killTs, signer: existing.signer, publishTs: existing.killTs, seq: existing.seq, ...(existing.kill ? { kill: existing.kill } : {}), claims: [...existing.claims.values()] }, null);
        if (role.isRoot && this._rootReplicas) { const bridge = (typeof this.dht.bridgeId === 'function') ? this.dht.bridgeId() : null; this._replicateRole(topicBig, role, bridge, this._now(), null, -1, EAGER).catch(() => {}); }
      }
    }
    // Orion CL-1b: the SAME author's NEWER kill advances the standing tombstone
    // (proof, stamp, expiry): otherwise a node holding kill1 ignores kill2 and a
    // delayed copy of the killed republication supersedes the stale kill1.
    if (role && existing && proof && existing.kill && lc(existing.signer ?? '') === proofSigner && authorAfter(proof.ts, proof.seq, existing.kill.ts, existing.kill.seq)) {
      existing.kill = proof;
      if (Number.isFinite(killTs) && killTs > (existing.killTs ?? 0)) { existing.killTs = killTs; if (Number.isFinite(seq)) existing.seq = seq; }
      if (Number.isFinite(existing.authorTs)) { existing.authorTs = proof.ts; existing.authorSeq = proof.seq; }
      existing.exp = this._now() + TTL_MS;
      this._log('info', 'tombstone-advanced', { msgId: String(target).slice(0, 12), killAuthorTs: proof.ts });
      this._fanout(role, { del: true, msgId: target, killTs: existing.killTs, signer: existing.signer, publishTs: existing.killTs, seq: existing.seq, kill: proof, ...(existing.claims?.size ? { claims: [...existing.claims.values()] } : {}) }, null);
      if (role.isRoot && this._rootReplicas) { const bridge = (typeof this.dht.bridgeId === 'function') ? this.dht.bridgeId() : null; this._replicateRole(topicBig, role, bridge, this._now(), null, -1, EAGER).catch(() => {}); }
      this._confirmPending(topicBig, target);          // Orion RAK-APP(c): the advanced kill confirms and reaches the app
      this._deliverKillToApp(topicBig, target, existing.killTs, existing.seq);
      return;
    }
    if (role && existing && proof && !existing.kill && (!existing.signer || lc(existing.signer) === proofSigner)) {   // Orion KP-1: never re-attribute a tombstone
      // B2 UPGRADE — a proof-less tombstone gains a verified, bound proof. Attach it and
      // converge it downstream (re-fan now + re-replicate; the replay / replicate /
      // handoff / pull emitters read tomb.kill). The destructive/idempotent side effects
      // (cache drop, app kill delivery, pending confirm) already ran on first sighting,
      // so this is a PURE proof-attach and must not repeat them.
      existing.kill = proof;
      existing.signer = proofSigner;   // the proof's verified signer becomes authoritative (Aster S2) — no stale/conflicting carrier
      this._fanout(role, { del: true, msgId: target, killTs: existing.killTs, signer: existing.signer, publishTs: existing.killTs, seq: existing.seq, kill: proof, ...(existing.claims?.size ? { claims: [...existing.claims.values()] } : {}) }, null);   // Orion CL-2: claims ride every fan-out
      if (role.isRoot && this._rootReplicas) {
        const bridge = (typeof this.dht.bridgeId === 'function') ? this.dht.bridgeId() : null;
        this._replicateRole(topicBig, role, bridge, this._now(), null, -1, EAGER).catch(() => {});
      }
      return;
    }
    if (role && !existing) {
      const tomb = { exp: this._now() + TTL_MS, killTs, signer: proof ? proofSigner : (m.signer ?? null), seq };
      if (Number.isFinite(m.authorTs)) { tomb.authorTs = m.authorTs; if (Number.isFinite(m.authorSeq)) tomb.authorSeq = m.authorSeq; }   // 4.131.0: the verified kill's own signed (ts, seq) (direct kill at the root only; never from the wire)
      if (proof) tomb.kill = proof;                    // retain only the bound, caller-verified proof
      addClaims(tomb, carried);                        // claims carried with the marker (verified by the funnel)
      // DELETION OWNERSHIP (Topic Lifetime 4.6; Aster b0748c4c X1): a tombstone
      // belongs to the generation that delivered it, so an obligation's end
      // drops only its own. Armed only; a root's own and a legacy carrier's are untagged.
      if (genTag) { if (!genTag.unversioned) tomb.gen = { root: genTag.root, epoch: genTag.epoch | 0 }; own(tomb); }
      role.tombstones.set(target, tomb);
      const i = role.cache.findIndex(c => c.msgId === target);
      if (i >= 0) { role.cacheBytes -= role.cache[i].bytes; role.cache.splice(i, 1); }
      role.cacheIds.delete(target);
      // fan the delete down — carries killTs + signer + seq so each receiver records
      // an identical tombstone (consistent replay + ordering + provisional authorship);
      // flag-on it also carries the BOUND signed kill + its verified signer so receivers verify it.
      this._fanout(role, { del: true, msgId: target, killTs, signer: tomb.signer, publishTs: killTs, seq, ...(proof ? { kill: proof } : {}), ...(tomb.claims?.size ? { claims: [...tomb.claims.values()] } : {}) }, null);   // Orion CL-2
      // Replicas/cohort aren't subscribers/children — they don't see the fan-out. Push the
      // new tombstone to the cohort EAGERLY (not on the next tick) so a co-hosting root or a
      // backup that promotes mid-window can't serve the killed body it already holds (the
      // kill-leak race). Same eager path a publish takes — a kill is just a publish + side effect.
      // PUB_DURABLE applies to kills too (#353): a self-rooted kill confirms only after the
      // eager replicate dispatch, so a kill→leave() publisher holds until the tombstone left.
      if (role.isRoot && this._rootReplicas) {
        const bridge = (typeof this.dht.bridgeId === 'function') ? this.dht.bridgeId() : null;
        // Q2/C4: same gate as the publish path — a kill is a publish plus a side
        // effect, so a tombstone whose every replication push failed must not
        // report durable either.
        this._replicateRole(topicBig, role, bridge, this._now(), null, -1, EAGER)
          .catch((e) => ({ attempted: 1, verified: 0, failed: 1, unsupported: 0, violation: 0, failures: [], reason: String(e?.message || e) }))
          .then((rep) => {
            if (rep.attempted > 0 && rep.verified === 0) {
              this._log('warn', 'pubsub:kill-replicate-all-failed', {
                topic: idHex(topicBig).slice(0, 12), attempted: rep.attempted,
                failed: rep.failed, unsupported: rep.unsupported, violation: rep.violation,
                targets: rep.failures,
              });
              return;                 // leave pending → the killer keeps retrying
            }
            this._confirmPending(topicBig, target);
          });
        this._deliverKillToApp(topicBig, target, killTs, seq);
        return;
      }
    }
    this._confirmPending(topicBig, target);            // our own kill landed → stop retrying it
    this._deliverKillToApp(topicBig, target, killTs, seq);
  },

  // ── side-function handlers (thin; TODO Phase 4) ──────────────────────
  async _onKill(payload, meta) {
    const d = this._topicDecision(payload, meta);
    if (d === 'forward') return;
    if (this._rootFwdReturned(idBig(payload.topicId), T.KILL, payload)) return 'consumed';   // 4.157.0: own closer-root forward came back
    if (d === 'reroute') { this._reroute(T.KILL, payload); return 'consumed'; }
    const topicBig = idBig(payload.topicId);
    if (this._holdIntercept(topicBig, T.KILL, payload)) return 'consumed';   // step-down hold (4.102.0)
    if (this._mergeGateIntercept(topicBig, T.KILL, payload)) return 'consumed';   // merge gate (dual-root 4(d))
    if (this._stagingIntercept(topicBig, T.KILL, payload)) return 'consumed';   // 3B-2: a staged role takes no tombstone
    // Root-beacon last-mile correction (KILL) — same one-shot semantics as PUB:
    // a kill landing on a near-miss node must reach the true root, not mint a
    // competing root that the rest of the tree never consults.
    if (!this.axonRoles.has(topicBig)) {
      const closer = this._liveCloserRoot(topicBig, { requireReachable: false });
      // _forwardToRoot, NOT _deferToRoot (v4.59.0) — same verdict-driven
      // transition as PUB. A tombstone fed to a corpse is the kill-leak class
      // all over again, with the extra sting that nothing ever retries a kill
      // the app believes it already sent.
      if (closer) { this._forwardToRoot(topicBig, T.KILL, payload, closer); return 'consumed'; }
    }
    if (!this.axonRoles.has(topicBig) && this._regionIneligible(topicBig)) return this._regionStop(T.KILL, topicBig);   // REGION ROLES
    const role = this.axonRoles.get(topicBig) || this._becomeRoot(topicBig, 'kill-terminal');
    if (!role) {
      // A tombstone is the one thing we least want to lose, but forwarding it
      // to ourselves loses it AND wedges the node. Forward or stop, loudly.
      if (!this._rerouteDeclined(T.KILL, payload)) this._undeliverable(T.KILL, topicBig, 'refused-no-forward');
      return 'consumed';
    }
    const kill = payload.kill;
    const target = kill?.msgId;
    if (!target) return 'consumed';
    const cut = this._cutCapture(role);                 // THE CUT: captured before the first await (dual-root 4(d))
    // AUTHZ: a kill must be signed, and only the AUTHOR of the target may kill it.
    // (1) signature self-valid (B-4 analog for kills).
    const v = await verifyKill(kill);
    if (!v.ok) { this._log('warn', 'drop-bad-kill', { reason: v.reason }); return 'consumed'; }
    // Phase 3 shadow: the ONLY kill-observe site — the signed kill is locally
    // verifyKill()-verified here, and _taObserveKill re-binds its topicId to this
    // topic before the shadow authority may act on it. No-op flag-off.
    if (this._tombAuthority) this._taObserveKill(topicBig, kill, v.signerPubkey);
    // (2) authorship: if we hold the target, enforce signer===author NOW; if we
    // don't (kill races ahead of the publish, or we're a fresh root), accept
    // PROVISIONALLY — record the kill's signer and enforce when the target arrives
    // (ingest checks the tombstone's signer; a forged kill is revoked on mismatch).
    const cached = role.cache.find(c => c.msgId === target);
    if (cached) {
      let author = null, bTs = null, bSeq = null; try { const e = JSON.parse(cached.json); author = e?.signerPubkey ?? null; bTs = e?.ts; bSeq = e?.seq; } catch { /* */ }
      if (!author || lc(author) !== lc(kill.signerPubkey)) {
        this._log('warn', 'drop-unauthorized-kill', { target: String(target).slice(0, 12) });
        return 'consumed';
      }
      // 4.131.0 (Orion RAK-1a): when the held body REPUBLISHED a msgId whose
      // tombstone it superseded, a kill that is not after THAT superseded kill
      // on the author's clock is a re-sent copy of it (or older): settled, acked,
      // never stamped or applied.
      // Orion CL-6 at a root that holds no superseded record (a promoted heir, a
      // new backup): a kill the cached body is strictly AFTER, on the author's
      // clock, retracts an earlier publication of this msgId. Settled, acked.
      if (Number.isFinite(bTs) && Number.isFinite(kill.ts) && authorAfter(bTs, bSeq, kill.ts, kill.seq)) {
        this._log('info', 'kill-predates-body', { target: String(target).slice(0, 12), killTs: kill.ts, bodyTs: bTs });
        this._sendIngestAck(meta?.fromId, role, target, 'kill', payload);
        return 'consumed';
      }
      const sup = role.superseded?.get(target);
      if (sup && sup.exp > this._now()) {
        if (!authorAfter(kill.ts, kill.seq, sup.authorTs, sup.authorSeq)) {
          this._log('info', 'kill-predates-body', { target: String(target).slice(0, 12), killTs: kill.ts, supersededTs: sup.authorTs });
          this._sendIngestAck(meta?.fromId, role, target, 'kill', payload);
          return 'consumed';
        }
      } else if (sup) role.superseded.delete(target);
    }
    // STAMP the kill like a publish (monotonic + dense counter) so it orders +
    // replays via `since` AND occupies a seq slot (a missed kill shows as a gap).
    // A DUPLICATE kill (the tombstone already stands) is the idempotent-success
    // case: it is acked below like a duplicate publish, but it must NOT take a
    // fresh stamp. Before 4.116.0 the stamp ran ahead of _applyKill's tombstone
    // gate, so every re-sent kill advanced lastTs and burned a seq slot — the
    // idle TTL restarted and subscribers saw a gap for a message that never
    // existed (Aster lifecycle v0.2 item 3, "age laundering"; confirmed from
    // source). _applyKill still runs for the existing tombstone so a bound
    // proof can attach (its B2 upgrade path), carrying the tombstone's own stamp.
    // The duplicate commits under the same cut as a fresh kill: a gate, a moved
    // generation or a retirement during the verify await refuses it, and a
    // refused duplicate is forwarded and NOT acked, exactly like a refused
    // fresh kill (Aster edfdd869).
    let existingTomb = role.tombstones.get(target);
    // Orion CL-1a: the SAME author's NEWER kill is not a duplicate. It takes a
    // fresh stamp below (its own authorTs), keeping the standing tombstone's
    // claims; the old tombstone comes back if the cut refuses the new one.
    let replacedTomb = null;
    if (existingTomb && lc(existingTomb.signer ?? '') === lc(kill.signerPubkey)) {
      const eTs = Number.isFinite(existingTomb.authorTs) ? existingTomb.authorTs : existingTomb.kill?.ts;
      const eSeq = Number.isFinite(existingTomb.authorTs) ? existingTomb.authorSeq : existingTomb.kill?.seq;
      if (Number.isFinite(eTs) && authorAfter(kill.ts, kill.seq, eTs, eSeq)) {
        replacedTomb = existingTomb; role.tombstones.delete(target); existingTomb = null;
      }
    }
    // A kill from a signer other than the tombstone's (Orion KP-1) takes the
    // duplicate path below: _applyKill records it as a CLAIM, never as the
    // tombstone's signer or proof, and the body's author decides on arrival.
    if (existingTomb) {
      if (this._applyKill(role, topicBig, { msgId: target, killTs: existingTomb.killTs, signer: lc(kill.signerPubkey), seq: existingTomb.seq, kill }, cut) === false) {
        this._cutDisposition(topicBig, T.KILL, payload);        // forwarded, not ingested: no ack from here
        return 'consumed';
      }
      // Orion CL-4: a foreign signer's kill is acked only if it was RECORDED as a
      // claim. Refused at the claim cap, it is not acked, so that sender's flight
      // keeps retrying (the arriving body's author settles it).
      const ks = lc(kill.signerPubkey);
      if (lc(existingTomb.signer ?? '') !== ks && !role.tombstones.get(target)?.claims?.has(ks)) {
        this._log('warn', 'kill-claim-not-recorded', { target: String(target).slice(0, 12), claims: role.tombstones.get(target)?.claims?.size ?? 0 });
        return 'consumed';
      }
      this._sendIngestAck(meta?.fromId, role, target, 'kill', payload);
      return 'consumed';
    }
    const prevTs = role.lastTs, prevSeq = role.seq, prevDemandAt = role.lastDemandAt;   // restored if the cut refuses the commit below
    const ts = Math.max(role.lastTs + 1, this._now());
    role.lastTs = ts;
    role.lastDemandAt = this._now();                    // a stamped kill is demand (Topic Lifetime 4.3); a duplicate above stamps nothing
    const seq = ++role.seq;
    // Pass the COMPLETE signed kill so _applyKill can retain + transport the proof
    // (blocker b). The root re-stamps ts/seq for replay ordering; the signed kill
    // keeps the author's own ts/seq for verifyKill() at every downstream node.
    if (this._applyKill(role, topicBig, { msgId: target, killTs: ts, signer: lc(kill.signerPubkey), seq, kill, authorTs: kill.ts, authorSeq: kill.seq, ...(replacedTomb?.claims?.size ? { claims: [...replacedTomb.claims.values()] } : {}) }, cut) === false) {
      role.seq = prevSeq; role.lastTs = prevTs; role.lastDemandAt = prevDemandAt;   // the stamp above did not commit
      if (replacedTomb && !role.tombstones.has(target)) role.tombstones.set(target, replacedTomb);   // CL-1a: the old tombstone stands
      this._cutDisposition(topicBig, T.KILL, payload);          // forwarded, not ingested: no ack from here
      return 'consumed';
    }
    // KILL completes on tombstone ingest, separately from PUB (v0.3 §1).
    // _applyKill is tombstone-gated internally; re-acking a duplicate kill is
    // the idempotent-success case, same as a duplicate publish.
    this._sendIngestAck(meta?.fromId, role, target, 'kill', payload);
    return 'consumed';
  },

  // _onUnpub — REMOVED v4.3.0 (keep kill, drop unpub)
  _onTouch(payload, meta) {
    const d = this._topicDecision(payload, meta);
    if (d === 'forward') return;
    if (d === 'reroute') { this._reroute(T.TOUCH, payload); return 'consumed'; }
    return 'consumed';
  },

  _onPull(payload, meta) {
    const role = this.axonRoles.get(idBig(payload.topicId));
    // Cache-hit early-answer (v4.11.1 by-msgId; v4.11.2 pull-latest too): a pull is a
    // read of replicated state — answer from the FIRST replica the routed PULL reaches
    // (a cohort member / child / host) instead of always driving it to the single root.
    //   • by-msgId    → exact: msgId = H(publisher‖message), so a nearer copy IS the copy.
    //   • pull-latest → served with whatever NEWEST this replica holds. Deliberately
    //     "recent, not necessarily THE newest": a hot read path (many pull-latest, e.g.
    //     polling current state) is spread across the cohort/children rather than
    //     hammering the root, which would otherwise be a read throughput bottleneck +
    //     SPOF. The small staleness window closes as the cohort converges (anti-entropy);
    //     a caller that needs the linearizable newest should pull a specific msgId.
    // A cached message is by definition NOT tombstoned here (a kill drops it), so neither
    // path can resurrect a killed message. A replica with an EMPTY cache does not
    // early-answer (nothing on hand) — it forwards so a populated node / the root answers.
    if (role && role.cache.length) {
      const hit = payload.postHash ? role.cache.find(c => c.msgId === payload.postHash)
                                   : this._newestEntry(role);
      if (hit) { this._answerPull(payload, hit, meta); return 'consumed'; }
    }
    const d = this._topicDecision(payload, meta);
    if (d === 'forward') return;
    if (d === 'reroute') { this._reroute(T.PULL, payload); return 'consumed'; }
    // Terminus (root/closest) fall-through: answer if we hold it, else a genuine null.
    const hit = role ? (payload.postHash ? role.cache.find(c => c.msgId === payload.postHash) : this._newestEntry(role)) : null;
    this._answerPull(payload, hit || null, meta);
    return 'consumed';
  },

  _answerPull(payload, hit, meta = null) {
    // Return route (Closer-Born v0.6, David 2026-11-03 "go ahead with the return
    // routes for reads"): the node that ANSWERS a read records the way back, at
    // the replica's early answer and at the terminus alike; a relay that only
    // forwards the PULL keeps nothing. The PULLRESP below then takes it.
    this._noteReturn(meta, [meta?.originId, payload?.requesterId]);
    const resp = { corrId: payload.corrId, json: hit ? hit.json : null, publishTs: hit ? hit.publishTs : null, requesterId: payload.requesterId };
    if (idBig(payload.requesterId) === this.nodeId) this._onPullResp(resp, { targetId: this.nodeId });
    else this._route(idBig(payload.requesterId), T.PULLRESP, resp);
  },

  _onPullResp(payload, meta) {
    if (meta.targetId !== this.nodeId && idBig(payload.requesterId) !== this.nodeId) return;
    const p = this._pending.get(payload.corrId);
    if (!p) return 'consumed';
    // REQUESTER GATE (Aster, council d17ece0b). A read is matched by the WHOLE
    // pair (corrId, requesterId), not corrId alone. The destination OR-guard
    // above admits any response routed to THIS node's targetId — so a certified
    // PULLRESP routed here carrying our corrId but a FOREIGN requesterId would
    // otherwise resolve, and delete, another party's pending read. The requester
    // we recorded when issuing the PULL is this node; a response whose
    // requesterId does not fold to it is not ours — ignore it (leave the pending
    // intact for the real answer / its timeout). A missing/malformed requesterId
    // (idBig throws) is likewise not a match; no conforming responder omits it.
    let respReq;
    try { respReq = idBig(payload.requesterId); } catch { return 'consumed'; }
    if (respReq !== p.requesterId) return 'consumed';
    clearTimeout(p.timer);
    this._pending.delete(payload.corrId);
    // Q1 TAGGED OUTCOME. These three cases were all collapsed to null:
    //   a reply carrying an envelope   -> { kind:'response', envelope }
    //   a reply carrying nothing       -> { kind:'response', envelope:null }
    //   a reply that will not parse    -> { kind:'invalid-response', reason }
    // The middle one is a RESPONDER's negative — this node says it holds nothing.
    // That is not proof the network holds nothing, it is not a timeout, and a caller
    // must be able to tell all three apart. (Aster, council 2026-07-31.)
    //
    // WHAT COUNTS AS A NO-HIT (Aster's Q1 review, and he was right — my first cut
    // was wrong). The ONE responder is `_onPull` at :779, and it ALWAYS sets the
    // field: `json: hit ? hit.json : null`. So a genuine responder negative is
    // `json === null`, exactly. An OMITTED json is not a polite way of saying
    // "nothing" — no conforming responder emits it — and neither is the STRING
    // 'null', which would parse to null and impersonate a no-hit. Accepting either
    // as an empty response would re-introduce the exact confusion Q1 exists to
    // remove, one layer further in: a malformed or foreign message read as an
    // authoritative "I do not have it".
    let outcome;
    if (payload.json === null) {
      outcome = { kind: 'response', envelope: null };            // the real no-hit
    } else if (typeof payload.json !== 'string') {
      outcome = { kind: 'invalid-response', reason: payload.json === undefined
        ? 'PULLRESP omitted json (a conforming responder always sets it)'
        : `PULLRESP json was ${typeof payload.json}, expected string or null` };
    } else {
      let parsed, bad = null;
      try { parsed = JSON.parse(payload.json); }
      catch (e) { bad = String((e && e.message) || e); }
      if (bad !== null) outcome = { kind: 'invalid-response', reason: bad };
      else if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
        // Parsed fine and is still not an envelope. 'null' lands here rather than
        // masquerading as a no-hit; so do bare scalars and arrays.
        outcome = { kind: 'invalid-response', reason: 'PULLRESP json did not parse to an envelope object' };
      } else outcome = { kind: 'response', envelope: parsed };
    }
    // Resolve the FULL envelope (msgId/ts/signer/message …) — the same shape a
    // sub() callback delivers, and what peer.pull has always documented. The
    // previous `parsed.message ?? parsed` unwrap discarded the identity at the
    // last step (task #355): publish-confirm loops comparing env.msgId could
    // never succeed, and pull-then-act (kill/reply/verify by msgId) was
    // impossible even though the wire carried everything.
    p.resolve(outcome);
    return 'consumed';
  },

  // METRICSON routes toward the topic like a SUB. At the root (terminal / via
  // waypoint holding the role) it arms a renewable publish lease. On the path it
  // caches the flag so an inheriting root picks it up on promotion and a second
  // requester's METRICSON short-circuits (fan-in dedup), while still re-forwarding
  // periodically so the root's lease stays alive.
  _onMetricsOn(payload, meta) {
    const topicBig = idBig(payload.topicId);
    const now = this._now();
    const d = this._topicDecision(payload, meta);
    if (d !== 'forward' && this._rootFwdReturned(topicBig, T.METRICSON, payload)) return 'consumed';   // 4.157.0: own closer-root forward came back
    if (d === 'reroute') { this._reroute(T.METRICSON, payload); return 'consumed'; }
    if (d === 'handle') {
      // Root-beacon last-mile correction (METRICSON): a metrics lease must arm
      // the TRUE root, not mint a competing one at a near-miss node.
      if (!this.axonRoles.has(topicBig)) {
        const closer = this._liveCloserRoot(topicBig);
        if (closer) { this._deferToRoot(topicBig, T.METRICSON, payload, closer); return 'consumed'; }
      }
      if (!this.axonRoles.has(topicBig) && this._rootClaim.holdFor(topicBig)) return 'consumed';   // step-down hold (4.102.0): metrics are cosmetic
      if (!this.axonRoles.has(topicBig) && this._regionIneligible(topicBig)) return this._regionStop(T.METRICSON, topicBig);   // REGION ROLES
      const role = this.axonRoles.get(topicBig) || this._becomeRoot(topicBig, 'metricson-terminal');
      if (!role) return 'consumed';   // refused: metrics are cosmetic, drop quietly
      this._maybePromoteRoot(role, payload, meta);
      role.metricsOn = now + METRICS_LEASE_MS;                 // arm/renew the publish lease
      // Answer the demand NOW (v4.16.1): the first snapshot rides back at routing
      // latency instead of waiting for the next 5 s refresh tick, so a subscriber
      // that just turned metrics on hears a count roughly when its data-topic
      // replay lands — the difference between "0 alerts" and "cache is near its
      // rollover cap" must not wait on a poll cycle. The METRICS_PUB_MS throttle
      // inside the helper keeps renewals from turning this into a per-METRICSON
      // publish storm; the net cadence stays ~20 s.
      this._publishMetricSnapshot(topicBig, role, now);
      return 'consumed';
    }
    // forward: remember the flag (short-circuit + inheritance) and coalesce upstream.
    const hadFresh = (this._metricsWanted.get(topicBig) || 0) > now;
    this._metricsWanted.set(topicBig, now + METRICS_LEASE_MS);
    const lastFwd = this._metricsFwdAt.get(topicBig) || 0;
    if (hadFresh && now - lastFwd < METRICS_COALESCE_MS) return 'consumed';  // root already informed recently → drop
    this._metricsFwdAt.set(topicBig, now);
    return;   // falsy → kernel forwards toward the root
  },

};

export default wireHandlersMethods;
