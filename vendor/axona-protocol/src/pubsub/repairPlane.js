// repairPlane.js — the REPAIR plane (refactor Phase 2).
//
// The kernel's one periodic scheduler (refreshTick) and every repair loop it
// drives: adaptive renewal + re-home, backup renewal, cohort replication,
// the bounded publish/kill retry (observation-confirmed, I-9), metrics
// leases, role sweep, beacon/verify cadence — plus the departure paths
// (peer-died sweep, graceful-leave handoff) and lifecycle (start/stop).
// Methods are mixed into AxonaManager.prototype; state lives on the façade.

import {
  T, RENEW_MS, RENEW_FAST_MS, RENEW_BACKOFF, DROP_MS, ROOT_CLAIM_MS,
  ROOT_REPLICAS, BACKUP_EVICT_MS, CACHE_MAX, CACHE_BYTES, MAX_DIRECT,
  DELEGATE_BATCH, MAX_VIA, VIA_HOP_BUDGET, TTL_MS, APP_DEDUP_MAX,
  PENDING_PUB_TTL_MS, PENDING_PUB_MAX_TRIES, COLD_BURST_TRIES,
  COLD_BURST_INTERVAL_MS, COLD_BURST_SLOW_TRIES, COLD_BURST_SLOW_INTERVAL_MS,
  COLD_PEER_THRESHOLD, FIRST_PUBLISH_RESEND_MS, REPLAY_CHUNK_BYTES,
  FUTURE_TOLERANCE_MS, BEACON_MS, BEACON_TTL_MS, BEACON_SEEN_MS,
  ROOT_VERIFY_FIRST_MS, ROOT_VERIFY_MS, ROOT_VERIFY_BATCH, METRICS_LEASE_MS,
  METRICS_PUB_MS, METRICS_COALESCE_MS,
  EMPTY_ROOT_PROBE_DELAY_MS, EMPTY_ROOT_PROBE_MAX, EMPTY_ROOT_PROBE_INTERVAL_MS,
  EMPTY_ROOT_PROBE_FANOUT, HANDOFF_ACK_MS, HANDOFF_TRIES,
  HANDOFF_ACK_PER_TOPIC_MS, HANDOFF_ACK_MAX_MS,
  ROOT_REPLICATE_FULL_MS, REPLICATE_FULL_BUDGET, INGEST_QUEUE_MAX,
  HELLO_DEADLINE_MS,
  INGEST_SLICE_MS, MESH_REWARM_MIN, MESH_REWARM_TICKS, MESH_REWARM_COOLDOWN_MS, MESH_REWARM_BACKOFF_MAX_MS,
  ROUTE_REPORT_TOP,
} from './constants.js';
import { idHex, idBig, lc, isHexId, pendingKey } from './ids.js';
import { makeRole } from './rootClaim.js';
import { dispatchVerdict } from './dispatch.js';

// Q2/C4 — classify what the TRANSPORT said about one send.
//
//   {consumed:true}  / 'consumed'  → 'consumed'      a routing verdict: delivered
//   {consumed:false}              → 'failed'        a routing verdict: it did not
//   declared non-reporting        → 'unsupported'   honest; no evidence either way
//   claims reporting, returns void→ 'violation'     contract breach; LOUD
//
// The third case is the one that matters and the one I got wrong first. A verdict
// is recognised BY SHAPE — an object carrying a boolean `consumed`. Adapters
// legitimately return other things (the sim returns nothing; test doubles return
// the length of a sends[] array), and reading an unrecognised value as failure is
// the same confident-false-negative as Q1, pointed the other way. Silence and
// gibberish both mean "I do not know", never "it failed".
// The classifier itself now lives in dispatch.js — the read path needs it too
// (v4.58.0 subscribe unpin), and a second copy would be two semantics under one
// name. Its header explains why 'consumed' credits here and 'failed' unpins there.

export const repairPlaneMethods = {
  /**
   * How long this role has gone without a message, in ms.
   * `role.lastTs` is the stamp of the last message it emitted or held and
   * SURVIVES the cache emptying, so it answers "when was the last message".
   * A role that never carried one is measured from its admission stamp.
   * Returns 0 when neither exists, which leaves the role un-reapable by age.
   */
  /**
   * THE ONE DETACH SITE (Aster edfdd869, 2026-10-19). A role leaves axonRoles
   * only here — the reapers' four paths and AxonaManager.resetState (Aster
   * 87632cbb) all call it — and it leaves MARKED: `retired` names the reason
   * and the generation moves. A handler parked in its verification await still holds
   * the object; when it resumes, `_cutHolds` reads the mark and refuses the
   * commit (the write is forwarded or left unacked for its sender to retry),
   * whether or not a replacement role has been admitted since. This is what
   * distinguishes a previously registered role from one a construction path
   * pushes into before registering it: the latter was never retired. The
   * detached object is served to nobody and goes with its last reference.
   */
  _retireRole(t, role, why) {
    role.retired = why;
    role.gen = (role.gen | 0) + 1;
    this.axonRoles.delete(t);
    this._upstream.delete(t);
    if (this._attach && !this.mySubscriptions.has(t)) this._attach.delete(t);   // the attachment outlives the role only for a reader (Topic Lifetime 4.1)
    if (this._tombAuthority) this._taPurgeTopic(t);   // Phase 3 shadow: node no longer holds this topic's bodies (no-op flag-off)
  },

  _roleIdleMs(role, now) {
    const anchor = (role.lastTs || 0) > 0 ? role.lastTs : (role.createdAt || 0);
    return anchor > 0 ? Math.max(0, now - anchor) : 0;
  },

  async refreshTick() {
    // E3 write flights: deadline sweep rides the kernel's one scheduler — no
    // per-flight timers, nothing to leak on teardown.
    try { this._flightSweep(); } catch (e) { this._log('warn', 'flight-sweep-error', { err: String(e?.message || e) }); }
    const now = this._now();

    // ── Observed tick timing (v4.47.0) ────────────────────────────────────
    // The gap between tick STARTS, minus the interval we asked for, is the
    // event-loop lag: the wall-clock time this node was unable to run its own
    // scheduled work. That is the #332 mechanism measured directly rather than
    // inferred — a node whose lag approaches the bridge's 5s hello window is
    // about to be closed, and can now know it before it happens.
    if (this._tickAt) {
      const gap = now - this._tickAt;
      this._tickLagMs = Math.max(0, gap - this.refreshIntervalMs);
      // ROLLING window (v4.49.0), not an all-time mark. Record this tick's lag
      // and take the maximum over the last TICK_LAG_WINDOW ticks: a stall stops
      // counting against this node one window after it stops happening. The
      // all-time peak is kept separately for diagnosis and drives nothing.
      this._tickLagRing[this._tickLagIdx] = this._tickLagMs;
      this._tickLagIdx = (this._tickLagIdx + 1) % this._tickLagRing.length;
      let windowed = 0;
      for (const v of this._tickLagRing) if (v > windowed) windowed = v;
      this._tickLagMax = windowed;
      if (this._tickLagMs > this._tickLagPeak) this._tickLagPeak = this._tickLagMs;
      if (this._tickLagMs >= HELLO_DEADLINE_MS) this._tickStalls++;
    }
    this._tickAt = now;
    // Pending delegations past ADOPT_ACK_MS roll back (dual-root packet 4(d)).
    try { this._delegationSweep(now); } catch (e) { this._log('warn', 'delegation-sweep-error', { err: String(e?.message || e) }); }
    // A gate past MERGE_TIMEOUT_MS from its bind aborts its round (dual-root packet 4(d)).
    try { this._mergeSweep(now); } catch (e) { this._log('warn', 'merge-sweep-error', { err: String(e?.message || e) }); }

    // REMOVED 2026-07-30 (D0 / M4). This loop stamped `lastServicedAt` on every
    // role here, at the top of the tick, before any work — and its own comment
    // defended that as necessary so cheap-to-service roles would not read as debt.
    // That trade is exactly what made the metric unable to report real debt: the
    // stamp meant "a tick began while this role existed", so servicePressure read
    // 0 while a role sat 95s past its own 60s replication deadline, and
    // admitPushedRole() kept returning true (measured: test/d0_probe.mjs, 89c0798).
    //
    // Obligations are now stamped at their COMPLETION POINTS instead — see
    // OBLIGATIONS in constants.js. `lastFullAt` (roots) was already correct and
    // merely unread; `lastRenewAt` is stamped in _emitSubscribe after the send.
    // Nothing replaces this loop: a blanket stamp is the defect, not the mechanism.

    // 1. Renew toward our upstream: app subscriptions + non-root relay roles
    //    (a root has no parent — its self-loop is a no-op, so we skip it).
    const toRenew = new Set(this.mySubscriptions.keys());
    for (const [t, role] of this.axonRoles) if (!role.isRoot && role.subscribers.size > 0) toRenew.add(t);
    for (const t of toRenew) {
      const role = this.axonRoles.get(t);
      if (role && role.isRoot) continue;
      const s = this.mySubscriptions.get(t);
      if (s) {
        // Stay at the fast floor while UNATTACHED (no upstream pin yet — a fresh
        // or stranded subscriber) so it retries + re-resolves quickly; back off
        // ×1.5 only once attached + stable. Paired with the unattached root-hint
        // re-resolve in _rootHint_, this turns a stranded subscriber's 60s-cached
        // dead-hint wait into a few-second re-home (the dead-pin case is already
        // covered by the route-via-dead-waypoint reroute).
        const attached = (this._upstream.get(t) || []).length > 0;
        // Reachable-root fallback: if we've been subscribed-but-unpinned past the
        // confirmation window (the iterative hint named a closer node that never
        // adopted us — unreachable / broken-but-authentic) AND no reachable
        // neighbour is closer to the topic than us, claim root locally rather than
        // defer forever to an unreachable node. Prefer a reachable root over a
        // closer-but-unconfirmed one. (A wrongly-claimed farther root self-corrects
        // via the strictly-closer beacon demotion in _onRootBeacon.)
        if (attached) {
          this._unattachedSince.delete(t);
        } else {
          if (!this._unattachedSince.has(t)) this._unattachedSince.set(t, now);
          if (now - this._unattachedSince.get(t) >= ROOT_CLAIM_MS) {
            if (this._rootClaim.selfClosestReachable(t)) {
              // claimReachable returns null when admission REFUSES the claim
              // (v4.49.0 — today only the HARD bridge fence). `continue` is
              // justified solely by "we are root now"; if the claim was refused
              // that justification is void, so fall through and keep renewing
              // the subscribe like any other unattached subscriber. Skipping the
              // renew instead would strand the topic on this node forever.
              if (this._rootClaim.claimReachable(t)) continue;   // we are root now — no upstream to renew toward
            } else {
              // Read-repair (#364 part 2): still unattached past the window but we
              // are NOT the closest reachable node → the topic-closest node is
              // reachable but not serving us (degraded / overloaded / ingest-
              // stalled — the alive-but-black-hole class the empty-root probe can't
              // reach, since that only fires for a node that IS a root). Routing
              // keeps pinning every SUB to it, so waiting is futile: recover the
              // history straight from the cohort backups into a non-root read-
              // holder. Fire-and-forget — never await a lookup in the tick (the
              // 4.18.1 lesson). The normal renew below still runs, so the instant
              // the primary recovers we re-home to it and the holder quiesces.
              this._readRepair(t).catch(() => {});
            }
          }
        }
        const iv = attached ? (s.interval || this.renewFastMs) : this.renewFastMs;
        if (now - s.lastRenewSent < iv) continue;
        s.lastRenewSent = now;
        s.interval = attached
          ? Math.min(this.renewMs, Math.round((s.interval || this.renewFastMs) * RENEW_BACKOFF))
          : this.renewFastMs;
      }
      this._sendSubscribe(t);
    }
    for (const t of this._hostedTopics) {
      // Route hosted re-announce through _sendSubscribe so it (a) renews toward the
      // current root via _upstream and (b) advertises our high-water (§6). The old
      // raw send omitted `hw`, so a cache-bearing host never told a freshly-promoted
      // root it held history → the root never issued PULLUP and the cache stayed
      // stranded below an empty root (lost on the original root's departure).
      this._sendSubscribe(t);
    }
    // 1b-rep. Singleton-root replication (warm backup roots) — push each root's full
    //         cache to its ROOT_REPLICAS nearest neighbours so a successor is always
    //         warm.
    this._successorTick();            // 6b (successorGate): an app-held root with no current successor re-seats before this push
    this._step5Tick();                // 6b gate: a handover to an ephemeral winner completes once a second holder is current
    this._replicateRoots();
    this._emptyRootProbeSweep(now);   // v4.24.0: empty self-roots re-pull the cohort (bounded)
    // TOPIC LIFETIME (axona-docs 11288d7; behind TOPIC_LIFETIME): the standby
    // lease, termination and the thin-branch step-down. Before loop 1b-bak so a
    // lapsed backup sends no further standby SUB, and before the reapers so a
    // retired appointment is read as an ordinary role on this same tick.
    this._lifetimeTick(now);
    // 1b-bak. Backups are subscribing CHILD RELAYS. Renew each backup's subscribe
    //         every tick so root election runs through the SAME probe-protected path
    //         as any subscriber/host (_rootHint_'s iterative lookup → one globally-
    //         closest terminus), instead of the old bespoke local-only _selfClosest
    //         promotion that split when two backups couldn't see each other. While the
    //         root lives the SUB routes to it (we sit as a warm child); when it churns
    //         the closest backup self-roots via the _onSub terminal and the rest
    //         re-home under it — a single root, gap-free from the prefetched cache.
    for (const t of this._backupTopics) {
      const role = this.axonRoles.get(t);
      if (!role) { this._backupTopics.delete(t); continue; }
      if (role.isRoot) continue;                       // won the election — a root doesn't subscribe to itself
      // Cleanup ONLY when we're a redundant spare — never when we might need to promote:
      // we've re-homed as a child under a LIVE root (upstream set to a reachable node
      // that isn't us) and the root stopped replicating to us for a while. A backup
      // whose root vanished and hasn't re-homed stays subscribed so it can win the
      // election (that path must never be pruned, or a split-brain topic gets NO root).
      const up = this._upstream.get(t);
      const rehomed = Array.isArray(up) && up.length > 0 && up[0] !== lc(idHex(this.nodeId)) && this._isReachableId(up[0]);
      if (rehomed && role.subscribers.size === 0 && (now - (role.lastReplicaAt || 0)) > BACKUP_EVICT_MS && !this._custodyAlive(role, now)) {   // custody-alive beside the seat exemption (dual-root 4(d) v0.14)
        this._rootClaim.retireBackup(t, role, 'rehomed-idle'); continue;
      }
      this._sendSubscribe(t);
    }

    // 1c. Persistent publish/kill retry (reliability under packet loss). A routed
    //     PUB/KILL is one-shot fire-and-forget; under loss the initial send +
    //     a single heal both dropping = the message never reaches the root and is
    //     lost for everyone. Re-send each tick toward the CURRENT root hint until
    //     the publisher observes its own msgId (implicit ack, _confirmPending) or
    //     maxTries/TTL — idempotent (the root dedups by msgId). Repro:
    //     test/repro_lossy_restart.mjs (root held full backlog ~20/30 → 30/30).
    for (const map of [this._pendingPub, this._pendingKill]) {
      if (!map) continue;
      const isKill = map === this._pendingKill;
      for (const [key, p] of map) {                    // keyed by pendingKey(topic, msgId); p.topicBig is the topic
        if (now - p.at > PENDING_PUB_TTL_MS || (p.tries || 0) >= PENDING_PUB_MAX_TRIES) { map.delete(key); continue; }
        p.tries = (p.tries || 0) + 1;
        const tb = p.topicBig;
        // 4.154.0 (pubHintLive): the previous send was pinned and a full tick
        // has passed with no sight of the message. No-op off, or unsubscribed.
        this._pubHintFailed(tb, p.via);
        const via = this._pubVia(tb);
        p.via = via[0] ?? null;
        if (isKill) this._send(T.KILL, { topicId: idHex(tb), via, kill: p.kill });
        else        this._send(T.PUB,  { topicId: idHex(tb), via, json: p.json });
      }
    }

    // 1d. Metrics (demand-driven, ANY root). (a) Renew our own metrics requests
    //     toward the root so its lease stays alive; (b) if WE are a root with a
    //     fresh lease, publish a snapshot to metricTopic(T) each METRICS_PUB_MS via
    //     the peer's publisher hook; (c) expire stale path flags.
    for (const [t, r] of this.myMetricsRequests) {
      if (now - (r.lastSent || 0) >= METRICS_PUB_MS) { r.lastSent = now; this._sendMetricsOn(t); }
    }
    if (this._metricsPublisher) {
      for (const [t, role] of this.axonRoles) {
        if (role.metricsOn <= now) continue;
        this._publishMetricSnapshot(t, role, now);
      }
    }
    for (const [t, exp] of this._metricsWanted) if (exp <= now) this._metricsWanted.delete(t);

    // 2. Evict stale subscribers; expire cache + tombstones; tear down a role
    //    that is empty and not locally needed.
    for (const [t, role] of this.axonRoles) {
      for (const [subHex, sub] of role.subscribers) {
        if (now - sub.lastRenewed > this.dropMs) { role.subscribers.delete(subHex); role.children.delete(subHex); role.sync.pulledLw.delete(subHex); }
      }
      this._expireTombstones(role, now);
      this._expireCache(role, now);
      // A ROOT holding non-expired cache MUST persist even with zero subscribers
      // — otherwise a message published before anyone subscribes (or after the
      // last subscriber leaves) is lost the moment refreshTick runs, breaking the
      // TTL hold + late-join replay. The cache itself ages out via _expireCache
      // (TTL), so the role naturally tears down once its history fully expires. A
      // non-root child relay with no subscribers carries only redundant cache (the
      // root has it) so it may tear down immediately.
      const holdsHistory = role.isRoot && role.cache.length > 0;
      // KEYSPACE HOSTING ("host whatever lands near me"): a node with keyspace
      // hosting on retains any topic it has become ROOT for — even with zero
      // current subscribers and an empty cache — so it stays an always-on,
      // durable home/convergence-anchor for topics in its keyspace neighborhood.
      // Without this the role is torn down the instant its cache empties, so the
      // no-arg host() volunteers nothing in the routing-only kernel (the relay
      // fleet's default mode). Root-ness is still decided by ROUTING (this only
      // protects roles the node legitimately won as terminus); the set is bounded
      // by the node's keyspace share of topics that actually see traffic.
      // The Phase-4 idle TTL is implemented below as `idleReap` (2026-09-23).
      // IDLE-ROLE REAP (David 2026-09-23): an EMPTY cache whose last message is
      // older than the idle TTL ends the role, whatever else would hold it —
      // root or child, with subscribers or without, pinned or not. `role.lastTs`
      // survives the cache emptying (only _expireCache drops entries), so it IS
      // "when the last message was"; a role that never carried one falls back to
      // its admission stamp, and a role with neither is left alone.
      // Deliberately NOT overridden: mySubscriptions and _hostedTopics — this
      // node's own explicit intent through peer.sub() / peer.host(). Reaping
      // those would break a local API contract rather than reclaim junk.
      // A BACKUP SEAT is exempt from BOTH reapers — see the long note at
      // `deadNow` below for why, and for where the discharge actually lives.
      // The 24 h rule is not an exception to that: Aster's correction is
      // precisely that a generic idle reaper defeats the election obligation on
      // the same seat the dead reaper would have taken, just later.
      const backupSeat = role.backupOf !== null || this._backupTopics.has(t);
      const custodyAlive = this._custodyAlive(role, now);   // dual-root 4(d) v0.14: never reaped while it holds
      // A root with a fresh metrics lease keeps publishing snapshots (read below).
      // 6c (Orion 6C-2): a standing root publishes nothing, so the 24 h idle
      // reaper must read the lease too; a metrics root never reached it only
      // because its snapshots refresh lastTs.
      const metricsLeased = role.isRoot && (role.metricsOn > now || this._standingLeased(role, now));   // 6c: a standing lease is held exactly as the metrics lease is
      const idleReap = this._roleIdleTtlMs > 0 && role.cache.length === 0
        && !backupSeat && !custodyAlive && !role.dismantling && !metricsLeased
        && !this.mySubscriptions.has(t) && !this._hostedTopics.has(t)
        && this._roleIdleMs(role, now) > this._roleIdleTtlMs;
      // EMPTY-ROLE GRACE (David 2026-10-19, "address the root issue with unreaped
      // topics raised by Aster"). Measured on sfo3 grizzly1 over seven days of
      // 4.114.1: the reapers fire exactly as specified — 1,315 idle root reaps,
      // every one in the 24 h bucket — and the fleet still carried 1,011 empty
      // roots at Aster's census (council f64a8dbd), because a keyspace host
      // forms ~200 roots a day per relay for single-use test topics and the pin
      // above holds each one for the whole idle TTL with NOTHING in it. The
      // keyspace pin's reason ("a durable home") is served by ROUTING: a later
      // SUB or PUB walks to the same terminus and re-forms the role. So the pin
      // is now a bounded GRACE, not an eternal exemption (Aster lifecycle v0.2
      // item 2 names "bounded keyspace idle grace" as the one retention reason
      // a generic keyspace host may claim). A role HOLDS NOTHING when every
      // retention reason is absent by the node's own state: no bodies, no
      // active tombstone or merge custody, no seated subscriber or child, not
      // a backup seat, no metrics lease, no local intent. `emptySince` is the
      // first tick that observed it so; a seat, a body or a tombstone clears
      // it, so the grace restarts from the last time the role held anything —
      // never from a beacon, a renewal or a duplicate kill. Once the grace is
      // spent the pin no longer applies and the dead-now rule takes the role.
      // ROLE_EMPTY_GRACE_MS 0 restores the eternal pin (bounded by the idle TTL).
      const holdsNothing = role.cache.length === 0 && role.subscribers.size === 0 && role.children.size === 0
        && !backupSeat && !custodyAlive && !metricsLeased
        && !this.mySubscriptions.has(t) && !this._hostedTopics.has(t);
      if (holdsNothing) { if (role.emptySince == null) role.emptySince = now; }
      else role.emptySince = null;
      const graceSpent = this._roleEmptyGraceMs > 0 && role.emptySince != null && (now - role.emptySince) > this._roleEmptyGraceMs;
      const keyspacePinned = this._hostKeyspace && role.isRoot && !graceSpent;
      // A BACKUP holds a deliberate warm copy of another root's history — never tear
      // it down for being subscriber-less, or the durability replica vanishes.
      // A root with a fresh metrics lease keeps publishing snapshots, so retain it
      // even with zero subscribers/cache — the lease self-expires (soft state), and
      // the role then tears down on a later tick like any other. (`metricsLeased`
      // is computed above, before the empty-role grace reads it.)
      // IMMEDIATE REAP (David 2026-09-23): a topic with NO subscribers and NO
      // messages is dead weight NOW, not in 24 h. What it uniquely overrides is
      // a pushed BACKUP replica (`role.backupOf`), because an empty replica
      // replicates nothing and the principal re-pushes through REPLICATE the
      // moment there IS history. On the west production bridge those empty
      // pushed replicas WERE the accrual: 141 roles over 141 distinct topics
      // with zero children and zero cached messages, 96 of them not even root.
      // "No subscribers" means no SEATED subscriber AND no local intent. This
      // node's own peer.sub() / peer.host() / backup membership / keyspace
      // hosting never seat it in role.subscribers — a root's own SUB self-loops
      // without seating — so they count AS subscribers here. Keyspace hosting in
      // particular EXISTS to retain an empty root as a durable home, which
      // smoke_keyspace_hosting pins; overriding it was an overreach and the
      // suite caught it.
      // `_backupTopics` is NOT on this list, and that distinction is the whole
      // fix. Its ONLY writer is `becomeBackup` (rootClaim.js), reached when this
      // node RECEIVES a pushed replica — it is inbound state, not local intent,
      // and it is set in the same breath as `role.backupOf`. Exempting it in
      // 4.91.0 blocked the reap on precisely the roles it was written for: west
      // ran 4.91.0 for two minutes and logged ZERO reaps while holding 144 roles
      // with zero children and zero cache. Measured, not reasoned.
      //
      // 4.94.0 — THE STANDBY SUCCESSOR EXEMPTION, and why the paragraph above is
      // only half right. An empty backup seat is not dead weight: while it
      // exists it renews a subscribe toward the topic every tick (loop 1b-bak),
      // and that renewal IS the root election. The comment there says so
      // outright — "a backup whose root vanished and hasn't re-homed stays
      // subscribed so it can win the election (that path must never be pruned,
      // or a split-brain topic gets NO root)" — and 4.92.0 pruned it. Measured:
      // an empty backup on 4.92.0/4.93.0 emits ONE subscribe and is reaped on
      // that same tick; the existing suite runs a single tick and cannot see it.
      // What production showed instead was a create-and-destroy cycle, 2.8 per
      // second on the west bridge for 2.4 hours, re-seating on every keepalive.
      //
      // Orion's reading (a backup is the designated standby successor, and an
      // empty cache is normal for a quiet, new or signalling topic) and Aster's
      // correction compose into one rule. Aster's correction is the load-bearing
      // half: sparing a seat only while its root is still KEEPALIVING protects
      // exactly the case that does not need protecting, because the obligation
      // is about the root being GONE — once freshness lapses, this reaper or the
      // 24 h one takes the same seat and defeats the same contract.
      //
      // SO: a BACKUP SEAT IS EXEMPT FROM BOTH REAPERS. Not "while fresh", not
      // "while un-rehomed" — both, which is all of them, because the design
      // ALREADY has the discharge and 4.92.0 simply bypassed it: loop 1b-bak
      // retires a backup that has re-homed under a live upstream AND has heard
      // nothing for BACKUP_EVICT_MS, and it runs EARLIER IN THIS SAME TICK. A
      // retired backup has `backupOf` cleared and leaves `_backupTopics`, so it
      // arrives here as an ordinary role and both reapers apply to it normally.
      // One discharge, in one place, already reviewed.
      //
      // WHAT THIS COSTS, stated plainly because it is the reason 4.92.0 existed:
      // the resident role count goes back up. West ran 144 seats under the
      // equivalent 4.91.0 exemption. Those seats are the cohort this node is
      // XOR-closest to, so the count is MEMBERSHIP and the lever on it is
      // bounding cohort size, not reaping standbys — a separate change with its
      // own falsifiers, deliberately not made here.
      //
      // OPEN, and Aster's condition for the disposition: a backup whose root
      // vanished and which never re-homes is retained for ever, because nothing
      // yet DISCHARGES a standby obligation in that state. That termination
      // condition has to be agreed on its own terms; until it is, retention is
      // the contract and this code honours it rather than guessing.
      // A DISMANTLING root (Topic Lifetime 4.5) belongs to its termination step:
      // it goes on the tick after its last notice, counted as terminated, not
      // to whichever reaper finds its last seat lapsed first.
      const dismantling = !!role.dismantling;
      const deadNow = role.subscribers.size === 0 && role.cache.length === 0
        && !backupSeat && !custodyAlive && !dismantling
        && !keyspacePinned && !metricsLeased
        && !this.mySubscriptions.has(t) && !this._hostedTopics.has(t);
      // `empty` = a keyspace-pinned root whose grace is spent (it would have
      // been retained before 4.116.0); `dead` = the on-sight rule; `idle` = the TTL.
      const why = deadNow ? (this._hostKeyspace && role.isRoot && graceSpent ? 'empty' : 'dead') : (idleReap ? 'idle' : null);
      if (idleReap || deadNow) {
        if (why === 'empty')     this._rolesReapedEmpty = (this._rolesReapedEmpty || 0) + 1;
        else if (why === 'dead') this._rolesReapedDead  = (this._rolesReapedDead  || 0) + 1;
        else                     this._rolesReapedIdle  = (this._rolesReapedIdle  || 0) + 1;
        this._log?.('info', 'pubsub:role-reaped', {
          why, topic: idHex(t).slice(0, 12), isRoot: !!role.isRoot,
          backup: role.backupOf !== null,
          subscribers: role.subscribers.size, children: role.children.size,
          idleMs: this._roleIdleMs(role, now), everPublished: (role.lastTs || 0) > 0,
          emptyMs: role.emptySince != null ? Math.max(0, now - role.emptySince) : null,
        });
      }
      if (idleReap || deadNow || (role.subscribers.size === 0 && !holdsHistory && !custodyAlive && !dismantling && !keyspacePinned && !role.backupOf && !this._backupTopics.has(t) && !metricsLeased && !this.mySubscriptions.has(t) && !this._hostedTopics.has(t))) {
        this._retireRole(t, role, why || 'teardown');
      }
    }

    // 3. Root beacons — advertise where each topic I root lives, to my XOR-closest
    //    neighbors (last-mile convergence aid). Throttled to BEACON_MS; expire the
    //    inbound pointer + flood-dedup caches by their TTLs.
    if (now - this._lastBeaconAt >= BEACON_MS) { this._lastBeaconAt = now; this._emitRootBeacons(); }
    this._verifyRoots(now);   // root self-verification (non-blocking lookups; batched)
    this._reportRouteOutcomes();
    for (const [t, b] of this._rootBeacons) if (b.exp <= now) this._rootBeacons.delete(t);
    for (const [id, exp] of this._beaconSeen) if (exp <= now) this._beaconSeen.delete(id);

    // 4. Mesh re-warm (task #332 facet 2, I-11): a relay whose inter-mesh
    //    dissolved (mass client departure; eviction during a historic ingest
    //    stall) never re-initiated — peers=1..2 forever, process green while the
    //    backbone is dead. If the mesh stays starved for MESH_REWARM_TICKS
    //    consecutive ticks, re-run self-integration (findKClosest(self) + open
    //    authenticated channels — idempotent, never throws), rate-limited by
    //    the cooldown. Fire-and-forget: never await a lookup inside the tick
    //    (the 4.18.1 lesson). No-op where the host peer injects no reintegrate
    //    hook (sim engines, unit fixtures).
    if (typeof this.dht.reintegrate === 'function' && typeof this.dht.neighbors === 'function') {
      const meshN = (this.dht.neighbors() || []).length;
      // R5 (Routed-Walk-Terminals v0.6): the ask backs off. The gap doubles
      // after every ask that found the mesh still starved, up to
      // MESH_REWARM_BACKOFF_MAX_MS, and resets to the cooldown on ANY bound
      // channel — a rise in the mesh count since the last tick, starved or
      // not. A node whose offers never complete therefore asks the bridge
      // 1, 2, 4, 8 … 10 min apart instead of every minute for ever.
      const lastN = this._meshRewarmLastN;
      this._meshRewarmLastN = meshN;
      if (lastN !== undefined && meshN > lastN) this._meshRewarmBackoffMs = MESH_REWARM_COOLDOWN_MS;
      if (meshN < MESH_REWARM_MIN) {
        this._meshStarvedTicks = (this._meshStarvedTicks || 0) + 1;
        const gap = this._meshRewarmBackoffMs ?? MESH_REWARM_COOLDOWN_MS;
        if (this._meshStarvedTicks >= MESH_REWARM_TICKS && now - (this._meshRewarmAt || 0) >= gap) {
          this._meshRewarmAt = now;
          this._meshStarvedTicks = 0;
          this._meshRewarmAsks = (this._meshRewarmAsks | 0) + 1;
          this._meshRewarmBackoffMs = Math.min(gap * 2, MESH_REWARM_BACKOFF_MAX_MS);
          this._log('info', 'mesh-rewarm', { peers: meshN, asks: this._meshRewarmAsks, nextGapMs: this._meshRewarmBackoffMs });
          Promise.resolve(this.dht.reintegrate()).catch(() => {});
        }
      } else {
        this._meshStarvedTicks = 0;
        this._meshRewarmBackoffMs = MESH_REWARM_COOLDOWN_MS;
      }
    }
  },

  // ── Bounded, time-sliced ingest queue (task #332, I-11 — receiver leg) ────
  // REPLICATE / REPLAYUP payload processing (per-message JSON parse + Ed25519
  // verify) is queued here instead of running inline in the wire handler. The
  // pump drains in INGEST_SLICE_MS slices with a macrotask yield between them,
  // so a join-storm's (or an attacker's) burst of thousands of pushes can
  // never monopolize the event loop — mesh keepalives keep their CPU share and
  // the node stays alive while it converges. Overflow drops the NEWEST payload
  // (logged, counted): both verbs are idempotent full-state pushes that
  // anti-entropy re-delivers within ROOT_REPLICATE_FULL_MS, so a drop costs
  // convergence latency, never durability. HANDOFF is deliberately NOT queued:
  // its ack must mean "state actually held" (#331), and departures are rare.
  // Hybrid: light traffic processes INLINE (the caller's await sees converged
  // state — sim harnesses and ordinary operation keep synchronous semantics);
  // once this macrotask's inline budget (INGEST_SLICE_MS) is spent, or a
  // backlog exists, work spills to the queue. Either way, ingest CPU per
  // macrotask turn is bounded.
  // DEPENDENCY (Hold-and-Fill v0.7 row 4, axona-docs 95c2ff4 "The duty gate").
  // A queued payload may install a role toward a peer when it is processed
  // (REPLICATE → becomeBackup(principal)); between arrival and processing
  // that peer is a duty this node has accepted and its role state does not
  // yet show. Every caller DECLARES the peer its payload will name (`dep`,
  // lowercase hex) or null, and the declaration rides the queue entry. The
  // duty gate (AxonaManager.obligationsOf / obligedPeers) reads the queued
  // and the in-flight dependencies, so a voluntary close cannot land in the
  // interval. The pin is held from enqueue through the end of fn(): that
  // covers the install, which happens before fn's first await, with margin.
  // An overflow drop pins nothing: nothing was accepted.
  //
  // IN-FLIGHT IS A COUNT PER DEPENDENCY, not one slot (Aster 01bb6555 R4-A):
  // an inline fn can be awaiting while the pump runs a queued one, two
  // entries can name the same principal, and the pin must hold until the
  // LAST active use of that principal completes.
  _pinInFlight(dep) {
    if (!dep) return;
    const m = (this._ingestInFlight ??= new Map());
    m.set(dep, (m.get(dep) || 0) + 1);
  },
  _unpinInFlight(dep) {
    if (!dep) return;
    const m = this._ingestInFlight;
    if (!m) return;
    const n = (m.get(dep) || 0) - 1;
    if (n <= 0) m.delete(dep); else m.set(dep, n);
  },
  async _ingestEnqueue(fn, dep = null) {
    const q = (this._ingestQueue ??= []);
    const dependency = (typeof dep === 'string' && dep) ? dep.toLowerCase() : null;
    // Inline is single-flight: a burst's SECOND arrival — landing while the
    // first is still verifying — goes to the queue, which is exactly what
    // distinguishes a storm from ordinary sequential traffic.
    if (q.length === 0 && !this._ingestPumping && !this._ingestInlineActive) {
      const nowMs = Date.now();
      if (this._inlineSliceStart == null) {
        this._inlineSliceStart = nowMs;
        const clear = () => { this._inlineSliceStart = null; };
        (typeof setImmediate === 'function' ? setImmediate(clear) : setTimeout(clear, 0));
      }
      if (nowMs - this._inlineSliceStart < INGEST_SLICE_MS) {
        this._ingestInlineActive = true;
        this._pinInFlight(dependency);
        try { await fn(); } catch { /* ingest is best-effort; anti-entropy re-heals */ }
        finally { this._ingestInlineActive = false; this._unpinInFlight(dependency); }
        return 'inline';                              // fn has RUN to its end (4.160.0: the caller may then read what was kept)
      }
    }
    if (q.length >= INGEST_QUEUE_MAX) {
      this._ingestDropped = (this._ingestDropped || 0) + 1;
      if ((this._ingestDropped & 255) === 1) this._log('warn', 'ingest-overflow', { dropped: this._ingestDropped, queued: q.length });
      return 'dropped';
    }
    q.push({ fn, dep: dependency });
    if (!this._ingestPumping) { this._ingestPumping = true; this._ingestPump(); }
    return 'queued';
  },

  async _ingestPump() {
    try {
      const q = this._ingestQueue;
      while (q.length) {
        const t0 = Date.now();                       // wall clock: CPU slicing, not sim time
        while (q.length && (Date.now() - t0) < INGEST_SLICE_MS) {
          const entry = q.shift();
          // The pin moves from the queue entry to the in-flight count in this
          // same synchronous step; no await between the shift and the start
          // of fn(), so the dependency is never unpinned before its install.
          this._pinInFlight(entry.dep);
          try { await entry.fn(); } catch { /* ingest is best-effort; anti-entropy re-heals */ }
          finally { this._unpinInFlight(entry.dep); }
        }
        if (q.length) await new Promise(r => (typeof setImmediate === 'function' ? setImmediate(r) : setTimeout(r, 0)));
      }
    } finally {
      this._ingestPumping = false;
    }
  },

  /** Row 4: peers that queued or in-flight ingest work will name when it is
   *  processed (lowercase hex). Read by the duty gate. */
  queuedDependencies() {
    const out = new Set();
    if (this._ingestInFlight) for (const [dep, n] of this._ingestInFlight) if (n > 0) out.add(dep);
    for (const e of (this._ingestQueue ?? [])) if (e && e.dep) out.add(e.dep);
    return out;
  },

  // Resolves once every queued ingest has been processed — for tests and for
  // teardown paths that must observe converged state ("flush the queue").
  async _ingestIdle() {
    while (this._ingestPumping || this._ingestInlineActive || (this._ingestQueue && this._ingestQueue.length)) {
      await new Promise(r => (typeof setImmediate === 'function' ? setImmediate(r) : setTimeout(r, 0)));
    }
  },

  // Replicate each SINGLETON root's cache to its N nearest neighbours as warm
  // backups, so an abrupt root churn doesn't lose the history (the dominant
  // post-churn since:'all' recovery failure). Only for roots with NO sub-axon tree
  // (children) — larger topics already have cache-holding relays. Idempotent: the
  // full cache+tombstones are (re)pushed each tick (singleton caches are small), which
  // also serves as a liveness heartbeat (refreshes the backup's lastReplicaAt) and
  // self-heals any miss. Backups track the closest-N: closer newcomers are recruited,
  // farther ones retired. On root churn the now-closest backup already holds everything
  // and promotes (via _onSub-terminal when a joiner routes to it, or the stale-promote
  // check below) with no gap.
  // OBSERVABILITY (#58 D3): one routed-outcome summary per tick, and ONLY when
  // something failed. Silence here means every routed send that reported a
  // verdict was consumed — which is the reading production could not previously
  // make, because failure resolves {consumed:false} and logged nothing.
  //
  // Counters are drained on report, so each line covers the interval since the
  // last one rather than all time. `top` names the worst offenders by id prefix,
  // which is what turns "routing is failing" into "routing to THIS id is
  // failing" — the same move that made replicate-all-failed attributable in
  // 4.76.2. Non-reporting adapters resolve no verdict and appear nowhere.
  _reportRouteOutcomes() {
    // 4.149.0 per-type tally: one line per tick while anything was counted,
    // drained on report. `la` is the lookahead answer count so far (cumulative).
    const tt = this._typeTally;
    if (tt && (tt.out.size || tt.in.size)) {
      const la = this.dht?._lookaheadAnswerStats;
      this._log('info', 'route-type-tally', { out: Object.fromEntries(tt.out), in: Object.fromEntries(tt.in), ...(la ? { la: { answers: la.answers, skipped: la.skipped } } : {}) });
      tt.out.clear(); tt.in.clear();
    }
    const s = this._routeStats;
    if (!s || s.fail === 0) { if (s) { s.ok = 0; s.by.clear(); } return; }
    const top = [...s.by.entries()]
      .sort((a, b) => b[1] - a[1])
      .slice(0, ROUTE_REPORT_TOP)
      .map(([id, n]) => ({ id, n }));
    this._log('info', 'routed-outcomes', { ok: s.ok, failed: s.fail, tracked: s.by.size, top });
    s.ok = 0; s.fail = 0; s.by.clear();
  },

  _replicateRoots() {
    if (!this._rootReplicas) return;
    const bridge = (typeof this.dht.bridgeId === 'function') ? this.dht.bridgeId() : null;
    const now = this._now();
    // Full-push budget + round-robin cursor (task #332, I-11): a node holding N
    // roles that gains a new cohort member (a joining relay) would otherwise
    // fire N full-state pushes at it within THIS one tick — the sender half of
    // the join-storm. At most REPLICATE_FULL_BUDGET roles get a full push per
    // tick; a role deferred by the budget is where the next tick's sweep starts
    // (cursor), so seeding a newcomer spreads over ticks instead of drowning
    // it. Keepalives are unbudgeted — empty and cheap.
    const keys = [...this.axonRoles.keys()];
    if (keys.length === 0) return;
    const start = (this._replicateCursor ?? 0) % keys.length;
    const budget = { left: REPLICATE_FULL_BUDGET, deferredAt: -1 };
    for (let i = 0; i < keys.length; i++) {
      const idx = (start + i) % keys.length;
      const role = this.axonRoles.get(keys[idx]);
      if (!role || !role.isRoot || role.dismantling) continue;   // a dismantling root replicates nothing (Topic Lifetime 4.5)
      // The result is no longer discarded: it drives the DURABILITY ledger, which
      // is how a pending entry ever reaches verified or expired. Fire-and-forget
      // was the gap Aster found — record() ran only at ingress, so the lifecycle
      // this module documents was never actually executed.
      this._replicateRole(keys[idx], role, bridge, now, budget, idx)
        .then((rep) => { if (rep) this._durability.recordTopic(role, rep); })
        .catch(() => {});   // async (findKClosest); never rejects into the tick
    }
    // The first role the budget defers sets this._replicateCursor to its own
    // index (inside _replicateRole — the decision happens after an await, so a
    // synchronous readback here would always miss it). Next tick resumes there;
    // the rotation is best-effort, correctness rides on the sync ledger.
  },

  // Empty-self-root re-probe sweep (v4.24.0): a root STILL empty at renewal
  // time re-pulls the cohort (a holder may have joined/recovered since the
  // birth probe), bounded by EMPTY_ROOT_PROBE_MAX and rate-limited. Its own
  // sweep — deliberately NOT inside _replicateRoots, which no-ops when
  // replication is disabled (rootReplicas: 0) and would silently disable the
  // pull with it. Fire-and-forget — never await an iterative lookup inside
  // the tick (the 4.18.1 lesson).
  _emptyRootProbeSweep(now) {
    for (const [t, role] of this.axonRoles) {
      if (!role.isRoot || role.cache.length) {
        if (role.holderDegraded && role.cache.length) { role.holderDegraded = null; this._log('info', 'holder-found', { topic: idHex(t).slice(0, 12), cache: role.cache.length }); }
        continue;
      }
      if (role.holderDegraded === 'no-holder-found') continue;   // 3a: the probe budget is spent
      if (role.sync.probeInflight) continue;
      if (role.sync.probeTries >= EMPTY_ROOT_PROBE_MAX) continue;
      if (role.sync.probeDeferred) {
        // RE-ARM (dual-root packet (a)): a deferred try re-runs once the node can
        // route (servingCapable is the kernel's word for it) or after
        // 4 × EMPTY_ROOT_PROBE_INTERVAL_MS, and at most EMPTY_ROOT_PROBE_MAX times;
        // past that the probe stops and the 45 s self-verify is what remains.
        if ((role.sync.probeDeferrals | 0) >= EMPTY_ROOT_PROBE_MAX) continue;
        let routable = false;
        try { routable = (typeof this.dht?.servingCapable === 'function') ? !!this.dht.servingCapable() : false; } catch { routable = false; }
        if (!routable && now - role.sync.probeDeferredAt < 4 * EMPTY_ROOT_PROBE_INTERVAL_MS) continue;
      } else if (now - role.sync.probeAt < EMPTY_ROOT_PROBE_INTERVAL_MS) continue;
      this._emptyRootProbe(t).catch(() => {});
    }
  },

  // ── empty-self-root cohort pull (v4.24.0 — the alert-bot read-miss fix) ──
  // Field-captured mechanism: a cold subscriber's SUB terminates at itself →
  // it becomes the topic's root with an EMPTY cache while a live holder
  // (ex-root / backup / host) still has the history. Nothing tells the holder
  // about the new closer root, so the empty state is STICKY (82% of Howard's
  // misses; unrecovered at 600s). The new root PULLS instead of waiting to be
  // found: PULLUP(sinceHw:0) to the K-closest cohort plus the nodes on its own
  // iterative lookup path (the runner-up closest is usually the prior root).
  // Holders answer via the existing REPLAYUP → verified union-ingest (B-4
  // re-verify, msgId dedup, tombstone suppression), so the pull is idempotent
  // and needs no new wire verb. Quenches: probe only while empty, at most
  // EMPTY_ROOT_PROBE_MAX times.
  _scheduleEmptyRootProbe(topicBig) {
    if (this._stopped) return;                                 // a stopped manager arms nothing (Environment-Gated Disconnect r2)
    const h = setTimeout(() => {
      this._burstTimers.delete(h);
      this._emptyRootProbe(topicBig).catch(() => {});
    }, EMPTY_ROOT_PROBE_DELAY_MS);
    if (typeof h.unref === 'function') h.unref();
    this._burstTimers.add(h);
  },

  async _emptyRootProbe(topicBig) {
    if (this._stopped) return;                                 // found by the fence: this probe ran a lookup 1.8 s after closeUrgent()
    const pre = this.axonRoles.get(topicBig);
    if (!pre || !pre.isRoot || pre.cache.length) return;      // filled meanwhile / demoted / gone
    if (this._probeBudgetSpent(pre, topicBig)) return;        // HP-2 (Orion 3046d876): 3a's budget before any lookup
    if (pre.sync.probeTries >= EMPTY_ROOT_PROBE_MAX) return;
    if (pre.sync.probeInflight) return;                        // (a): one try at a time; its verdicts decide whether it counted
    pre.sync.probeInflight = true; pre.sync.probeAt = this._now();
    try { await this._emptyRootProbeTry(topicBig); }
    finally { const r = this.axonRoles.get(topicBig); if (r) r.sync.probeInflight = false; }
  },

  // One try. COUNTED only when at least one pull resolved consumed:true, or when
  // the adapter declares no verdicts (no evidence either way → counted as the
  // pre-(a) kernel did). A try whose every pull resolved consumed:false or a
  // transport error is DEFERRED: not counted, its targets stay eligible, and
  // the sweep re-arms it once the node can route or after a wait — the Windows
  // relay of 2026-10-17 fired all three tries inside the window where its
  // routed sends were failing 6–12 per tick and never probed again.
  async _emptyRootProbeTry(topicBig) {
    const pre = this.axonRoles.get(topicBig);
    // Candidates — two complementary views, both excluding self:
    //  · local findKClosest: cheap, but a cold node's thin table may know nobody
    //  · iterative lookup PATH: the traversal's hops; its tail is the closest
    //    node the network routed through before us = the likely prior holder
    const cand = new Set(), pathSet = new Set();
    for (const h of (pre?.sync?.probeEvidence ?? [])) { try { const b = idBig(h); if (b !== this.nodeId) cand.add(b); } catch { /* */ } }   // 3a: evidence first
    // OBLIGATION LOOP (David 2026-12-26). A STANDBY seat says of itself that it holds this topic for a root that has
    // gone: its SUB is the only reason this empty root exists. It is the first node to ask, whether or not this node's
    // table would have named it. Without this a root with no neighbour asked nobody, ended empty, and was born again
    // at the standby's next SUB, for as long as the standby's deletion record lived.
    if (this._topicLifetime && pre?.subscribers) for (const [h, s] of pre.subscribers) { if (!s || s.kind !== 'standby') continue; try { const b = idBig(h); if (b !== this.nodeId) cand.add(b); } catch { /* */ } }
    if (typeof this.dht.findKClosest === 'function') {
      try {
        for (const id of (await this.dht.findKClosest(topicBig, EMPTY_ROOT_PROBE_FANOUT + 1)) || []) {
          let b; try { b = idBig(id); } catch { continue; }
          if (b !== this.nodeId) cand.add(b);
        }
      } catch { /* thin table — the lookup path below still applies */ }
    }
    if (this._stopped) return;                                 // stopped while the table read above awaited
    if (typeof this.dht.lookup === 'function') {
      try {
        const r = await this.dht.lookup(topicBig);
        for (const id of (r && Array.isArray(r.path) ? r.path : [])) {
          let b; try { b = idBig(id); } catch { continue; }
          if (b !== this.nodeId) { cand.add(b); pathSet.add(b); }
        }
      } catch { /* best-effort */ }
    }
    if (this._stopped) return;                                 // stopped during the lookup: no probe is sent
    // Re-check after the awaits: a REPLAYUP/HANDOFF may have landed meanwhile.
    const role = this.axonRoles.get(topicBig);
    if (!role || !role.isRoot || role.cache.length) return;
    if (this._probeBudgetSpent(role, topicBig)) return;   // HP-2: also when nobody is left to ask
    if (!cand.size) return;
    // Candidate hardening (#364-A2, diagnosis 2026-07-21): the probe chain
    // itself is sound (smoke_ghost_read: ungraceful root death heals from
    // backups) — live failures came from WHERE the probes went. Two rules:
    //  · REACHABLE-FIRST — a candidate we hold an open channel to can
    //    actually receive the PULLUP; an unbound id (dead slice, WAN island)
    //    soaks up fanout for nothing.
    //  · NO RE-PROBING NON-RESPONDERS — with 3 tries × fanout 4, hitting the
    //    same silent top-4 every round burns the whole budget on corpses.
    //    Rotate: exclude ids probed in earlier rounds while fresh candidates
    //    remain (a responder would have filled the cache and ended probing).
    if (!(role.sync.probed instanceof Set)) role.sync.probed = new Set();
    const reach = (b) => { try { return typeof this._isReachableId === 'function' && this._isReachableId(lc(idHex(b))); } catch { return false; } };
    if (this._probeBudgetSpent(role, topicBig)) return;   // 3a: the probe stops; degraded: no-holder-found
    const ordered = this._holderProbe ? this._orderProbeCandidates(role, cand, pathSet, reach)
      : [...cand].sort((a, b) => (reach(b) ? 1 : 0) - (reach(a) ? 1 : 0));
    const fresh = ordered.filter((b) => !role.sync.probed.has(b));
    const targets = (fresh.length ? fresh : ordered).slice(0, EMPTY_ROOT_PROBE_FANOUT);
    if (!targets.length) return;
    const out = this._holderProbe ? this._openProbeTry(role, targets) : null;
    const sends = [];
    for (const b of targets) {
      try { sends.push({ b, p: Promise.resolve(this._syncPullAwait(b, topicBig, 'EMPTY_ROOT_PROBE', { sinceHw: 0, probe: out?.nonce ?? null, gen: this._topicLifetime ? this._genOf(role) : null })) }); }
      catch { /* best-effort */ }
    }
    const n = sends.length;
    if (!n) return;
    // AWAIT THE VERDICTS (dual-root packet (a)). _route resolves every send to
    // routing's own verdict and never rejects; allSettled is belt and braces.
    // A try counts when at least one pull was consumed somewhere, or when the
    // adapter declares no verdicts at all (silence is not evidence of failure).
    const declares = this.dht?.verdictsSupported === true;
    const results = await Promise.allSettled(sends.map((x) => x.p));
    let reached = 0;
    for (const r of results) {
      const v = (r.status === 'fulfilled') ? r.value : null;
      if (v && typeof v === 'object' && v.consumed === true) reached++;
    }
    const live = this.axonRoles.get(topicBig);
    if (!live || !live.isRoot) return;                      // demoted or gone while the pulls were out
    // HP-1 (Orion 3046d876): a target the pull never reached cannot answer
    // no-role; it must not hold the refund hostage. Reached targets only.
    if (out && declares && reached > 0) {
      results.forEach((r, i) => { const v = (r.status === 'fulfilled') ? r.value : null; if (!(v && typeof v === 'object' && v.consumed === true)) out.targets.delete(lc(idHex(sends[i].b))); });
    }
    if (declares && reached === 0) {
      // DEFERRED: not counted against EMPTY_ROOT_PROBE_MAX, targets stay eligible,
      // the sweep re-arms it once the node can route or after a wait.
      live.sync.probeDeferred = true;
      live.sync.probeDeferrals = (live.sync.probeDeferrals | 0) + 1;
      live.sync.probeDeferredAt = this._now();
      this._log('info', 'empty-root-probe-deferred',
        { topic: idHex(topicBig).slice(0, 12), fanout: n, deferrals: live.sync.probeDeferrals });
      return;
    }
    // 3a: a try every target of which already answered no-role is not
    // counted; one whose NACKs complete later is refunded (_onProbeNack).
    if (out && live.sync.probeOut === out && out.nacked.size === out.targets.size) {
      live.sync.probeDeferred = false;
      for (const x of sends) live.sync.probed.add(x.b);
      this._log('info', 'empty-root-probe-refunded', { topic: idHex(topicBig).slice(0, 12), nacked: out.nacked.size, tries: live.sync.probeTries | 0 });
      return;
    }
    live.sync.probeTries++;
    if (out) out.counted = true;
    live.sync.probeDeferred = false;
    for (const x of sends) live.sync.probed.add(x.b);
    this._log('info', 'empty-root-probe',
      { topic: idHex(topicBig).slice(0, 12), fanout: n, tries: live.sync.probeTries, reached: declares ? reached : null });
  },

  // ── stuck-subscriber cohort read-repair (#364 part 2) ─────────────────────
  // The read-side mirror of the eager cohort WRITE. The empty-root probe above
  // heals a node that IS a root but sits empty; it cannot help the OTHER read
  // failure the 4.32 forensics named — a subscriber pinned by routing to a
  // topic-closest node that is ALIVE-but-not-serving (degraded / overloaded /
  // ingest-stalled). That node is still a mesh neighbour, so it isn't purged as
  // a ghost; it's still XOR-closest, so every renewing SUB terminates AT it and
  // dies; and it isn't us, so the reachable-root self-claim can't fire. The
  // subscriber holds no role, so nothing recovers the history the cohort backups
  // still hold (repro_degraded_read: 0/5 today).
  //
  // Fix: once genuinely stuck (subscribed, unattached past the confirmation
  // window, and NOT the closest reachable node), pull the history DIRECTLY from
  // the K nearest reachable cohort backups — SKIPPING the degraded primary that
  // routing pins us to — into a NON-ROOT read-holder role. isRoot stays false:
  // we never claim the topic, so no root split (the previously-rejected
  // reluctant-root failure mode). The holder ingests via the standard verified
  // REPLAYUP → union → _deliverToApp path and is protected from GC while the
  // subscription is live (the mySubscriptions guard in the role sweep); it tears
  // down like any subscriber role on unsubscribe. If the primary recovers, the
  // normal SUB renewal re-homes us onto it and the holder simply stops probing.
  // Bounded (EMPTY_ROOT_PROBE_MAX) + rate-limited (EMPTY_ROOT_PROBE_INTERVAL_MS),
  // reusing the probe ledger; reachable-first + rotate (the 4.33 hardening).
  async _readRepair(topicBig) {
    if (!this.mySubscriptions.has(topicBig)) return;                 // not (any longer) subscribed
    if ((this._upstream.get(topicBig) || []).length) return;         // attached → the live tree serves us
    let role = this.axonRoles.get(topicBig);
    // A real root heals via the empty-root sweep; a filled holder is done; a
    // legit relay/backup role is never ours to repair-pull into.
    if (role && (role.isRoot || role.cache.length || role.backupOf || this._backupTopics.has(topicBig))) return;
    const now = this._now();
    if (!role && this._regionIneligible(topicBig)) return;           // REGION ROLES: a read holder is a role-table entry that holds bodies
    if (!role) { role = makeRole(topicBig, false, this._now()); role.readHolder = true; this.axonRoles.set(topicBig, role); }
    if (!role.readHolder) return;
    if (role.sync.probeTries >= EMPTY_ROOT_PROBE_MAX) return;
    if (now - role.sync.probeAt < EMPTY_ROOT_PROBE_INTERVAL_MS) return;
    role.sync.probeAt = now;                                         // rate-limit BEFORE the await (races quench)

    // Cohort = K-closest to the topic. Exclude self, the bridge, and the primary
    // hint (the reachable-but-degraded closest routing already pins us to — the
    // non-server; re-pulling the black hole wastes the budget).
    const bridge = (typeof this.dht.bridgeId === 'function') ? this.dht.bridgeId() : null;
    const primary = this._rootHint_(topicBig);
    const cand = new Set();
    if (typeof this.dht.findKClosest === 'function') {
      try {
        for (const id of (await this.dht.findKClosest(topicBig, EMPTY_ROOT_PROBE_FANOUT + 2)) || []) {
          let b; try { b = idBig(id); } catch { continue; }
          if (b === this.nodeId || (bridge != null && b === bridge)) continue;
          if (primary && lc(idHex(b)) === primary) continue;        // skip the non-server
          cand.add(b);
        }
      } catch { /* thin table — nothing to pull from this round */ }
    }
    // Re-check after the await: a REPLAYUP may have landed, we may have attached,
    // or become root, or unsubscribed.
    const r2 = this.axonRoles.get(topicBig);
    if (!this.mySubscriptions.has(topicBig) || !r2 || r2 !== role || r2.isRoot || r2.cache.length ||
        (this._upstream.get(topicBig) || []).length || !cand.size) return;
    if (!(role.sync.probed instanceof Set)) role.sync.probed = new Set();
    const reach = (b) => { try { return typeof this._isReachableId === 'function' && this._isReachableId(lc(idHex(b))); } catch { return false; } };
    const ordered = [...cand].sort((a, b) => (reach(b) ? 1 : 0) - (reach(a) ? 1 : 0));
    const fresh = ordered.filter((b) => !role.sync.probed.has(b));
    const targets = (fresh.length ? fresh : ordered).slice(0, EMPTY_ROOT_PROBE_FANOUT);
    let n = 0;
    role.sync.probeTries++;
    for (const b of targets) {
      try { this._syncPull(b, topicBig, 'READ_REPAIR', { sinceHw: 0 }); role.sync.probed.add(b); n++; } catch { /* best-effort */ }
    }
    if (n) this._log('info', 'read-repair',
      { topic: idHex(topicBig).slice(0, 12), fanout: n, tries: role.sync.probeTries });
  },

  // Drive read-repair for every stuck subscription. refreshTick fires _readRepair
  // per-subscription inline (fire-and-forget); this sweep is the awaitable form
  // used by deterministic tests to settle the probes on demand.
  async _readRepairSweep(now = this._now()) {
    for (const t of [...this.mySubscriptions.keys()]) {
      if ((this._upstream.get(t) || []).length) continue;
      const since = this._unattachedSince.get(t);
      if (since == null || now - since < ROOT_CLAIM_MS) continue;
      if (typeof this._rootClaim?.selfClosestReachable === 'function' && this._rootClaim.selfClosestReachable(t)) continue;
      await this._readRepair(t).catch(() => {});
    }
  },

  // Replicate a root's full cache+tombstones to its K-closest COHORT — the set a
  // subscriber can actually land on. We target `findKClosest(topic, K)` (the same
  // local, non-probing nearest source subscribe resolves its root with), NOT just our
  // direct neighbours: a late subscriber attaches to the GLOBALLY closest node, which
  // may be several hops from us, so a neighbour-only push silently misses it (the
  // post-churn "message reaches one root but not the root the joiner picks" loss — a
  // KILL just makes that loss conspicuous). Because the cohort = the K closest and a
  // subscriber routes to the closest-1, the joiner's node is by construction in the
  // cohort. Idempotent FULL-state push (singleton caches are small) → also a liveness
  // heartbeat + anti-entropy: co-hosting roots converge to the union of cache+tombstones,
  // and tombstones keep killed bodies suppressed. Called every tick AND eagerly the
  // instant a message is stamped or a kill lands, so no holder lags the cohort.
  // Returns {attempted, verified, failed, unsupported, violation, reason?} —
  // ALWAYS, and with EVERY key present, including on every early return, so a
  // caller gating a durability confirm on the shape does not crash on the paths
  // that are hit most and matter least. The early return previously carried a
  // dead `unreported` key (a v4.57.0 leftover) and omitted unsupported/violation,
  // so those read `undefined` on exactly the quiet paths.
  // REPLICA STAMPS (4.160.0 REPLICATE DELTA; Orion eed879b0 RD-0, RD-2, RD-3).
  // role.replicaHw: memberHex -> the stamp up to which that member is known to
  // hold everything. role.replicaHwGen counts invalidations; a push in flight
  // across one records no stamp when its verdict lands.
  //   _replicaHwClear(role)        every stamp (a ROOT transition)
  //   _replicaHwClear(role, hex)   one member (a push not consumed; left the cohort)
  //   _replicaHwBelow(role, ts)    a body entered the cache at ts (called from
  //                                _cachePush, the one place a body is added):
  //                                every stamp >= ts no longer proves the member
  //                                holds everything up to it, and a push in flight
  //                                that would record such a stamp must not
  // role.replicaHwSent: the largest stamp any round has been sent with. A body at
  // or below it may be missing from a push still in flight.
  // A stamp is _highWater at the send. The cache is in ARRIVAL order, so that can
  // be BELOW the newest body the push carried (Orion RD-4: a DELIVER from a root
  // whose clock runs ahead, then a local publish). A stamp that is too low is
  // safe: the next delta re-sends what lies above it and the ingest is a union.
  // A stamp is never above what was sent, and _replicaHwBelow removes it the
  // moment a body enters at or below it.
  _replicaHwClear(role, hex = null) {
    role.replicaHwGen = (role.replicaHwGen | 0) + 1;
    if (hex == null) role.replicaHw?.clear(); else role.replicaHw?.delete(hex);
  },
  _replicaHwBelow(role, ts) {
    if (ts <= (role.replicaHwSent ?? -Infinity)) role.replicaHwGen = (role.replicaHwGen | 0) + 1;
    if (role.replicaHw?.size) for (const [hex, hw] of role.replicaHw) if (ts <= hw) role.replicaHw.delete(hex);
  },

  async _replicateRole(t, role, bridge, now, budget = null, idx = -1, opts = null) {
    // `dispatched` and `snapshot` are the DURABILITY EVIDENCE FLAGS (Aster,
    // council 2026-08-01). The counters alone cannot carry the distinction the
    // ledger needs, and v4.58.1 proved it by getting both halves wrong:
    //
    //   dispatched:false — nothing was sent. A deferral is not a failed attempt.
    //     nil() returns attempted:0, and DurabilityLedger.record reads
    //     attempted===0 as "no cohort exists" → EXPIRED. So a message whose
    //     snapshot was never put on the wire went TERMINAL-UNDURABLE purely
    //     because the tick ran out of budget. That inverts fail-closed: absence
    //     of evidence became evidence of failure.
    //
    //   snapshot:false — an empty KEEPALIVE went out. It still resolves
    //     consumed, so it still counts verified>0 — and recordTopic then marked
    //     every pending message on the topic durable although the payload
    //     carried none of them. A keepalive proves a cohort member is reachable.
    //     It cannot prove a body arrived that it did not contain.
    //
    // Both are the week's one defect again: an outcome that is not evidence,
    // read as evidence. The flags exist so the ledger can refuse rather than
    // infer — see DurabilityLedger.recordTopic, which is fail-closed on them.
    // NO-DISPATCH IS NOT ONE THING (Aster, council 2026-08-01, on v4.58.2). My
    // fail-closed guard collapsed every "nothing was sent" into a single no-op,
    // and that swallowed a case which is genuinely TERMINAL: no cohort exists to
    // send to. A budget deferral is "not yet, ask again"; an empty cohort is
    // "there is nobody, and this node holds the only copy" — which is the honest
    // singleton answer the ledger already had, and which I regressed into
    // pending-forever. `noCohort` restores the distinction explicitly rather
    // than letting it fall out of attempted===0.
    const nil = (reason, extra = {}) =>
      ({ attempted: 0, verified: 0, failed: 0, unsupported: 0, violation: 0,
         reason, dispatched: false, snapshot: false, noCohort: false, ...extra });
    if (!this._rootReplicas || !role || !role.isRoot) return nil('not-a-replicating-root');
    if (role.dismantling) return nil('dismantling');   // Topic Lifetime 4.5: nothing is pushed from a terminating root
    if (role.cache.length === 0 && role.tombstones.size === 0) return nil('nothing-to-preserve');
    // WHY `want` IS EMPTY MATTERS (Aster, council 2026-08-01, on v4.58.3). I
    // added the no-cohort TERMINAL last commit without asking how the cohort
    // list becomes empty. There are four ways, and they are not one fact:
    //
    //   1. discovery answered, nobody eligible          → genuinely no cohort
    //   2. discovery REJECTED, swallowed to []          → UNKNOWN, not "nobody"
    //   3. no findKClosest; neighbours table empty      → genuinely no cohort
    //   4. no findKClosest; neighbours() threw          → UNKNOWN, not "nobody"
    //
    // Cases 2 and 4 are a temporary failure to ASK. Reporting them as "the
    // network has nobody" retires the message to permanently-undurable on the
    // strength of a lookup that never returned — the same category error as the
    // deferral and the keepalive, one layer further down, and this time in the
    // branch I had just written. `discoveryFailed` keeps them retryable.
    let want;
    let discoveryFailed = false;
    if (typeof this.dht.findKClosest === 'function') {
      let arr = [];
      // Over-fetch so the cohort has spare candidates to choose from.
      try { arr = await this.dht.findKClosest(t, (this._rootReplicas + 1) * 2); }
      catch { arr = []; discoveryFailed = true; }
      const seen = new Set(); const cand = [];
      for (const id of (Array.isArray(arr) ? arr : [])) {
        let b; try { b = idBig(id); } catch { continue; }
        if (b === this.nodeId || (bridge != null && b === bridge)) continue;   // never self / bridge
        if (this._regionRoles && !this._roleRegionOk(t, b)) continue;          // REGION ROLES: a backup is in the topic's region
        const hex = lc(idHex(b)); if (seen.has(hex)) continue; seen.add(hex);
        cand.push(hex);
      }
      // The closest reachable nodes fill the replica cohort, whatever their region.
      // findKClosest already returns them closest-first; region is a placement hint
      // folded into the id, never a selection gate. (UNARMED. With regionRoles armed a role goes only to a node in the topic's region: regionRoles.js, David 2026-11-13.)
      want = this._replicaInherit ? this._inheritCohort(t, role, cand, bridge) : cand.slice(0, this._rootReplicas);
    } else {
      // Case 4: neighbours() throwing used to propagate out of a function that
      // catches everywhere else. Caught here so it lands as UNKNOWN rather than
      // as a rejection some caller has to re-interpret.
      try { want = this._nearestReachable(t, this._rootReplicas, bridge); }     // sim/fallback: neighbour-based
      catch { want = []; discoveryFailed = true; }
      if (this._replicaInherit) want = this._inheritCohort(t, role, want, bridge);
    }
    const wantSet = new Set(want);
    for (const hex of [...role.replicas.keys()]) if (!wantSet.has(hex)) { role.replicas.delete(hex); this._replicaHwClear(role, hex); }   // retire those no longer in the cohort
    // role.attempted is pruned to the SAME cohort, for the same reason and on the
    // same tick. It was described as "bounded" and was not: every failed,
    // unsupported or violating target stayed forever, so a long-lived root under
    // churn accumulated one entry per peer it had ever tried — a leak wearing a
    // log's clothing (Aster, council 2026-08-01). A diagnostic that outgrows the
    // thing it describes stops being a diagnostic.
    if (role.attempted) {
      for (const hex of [...role.attempted.keys()]) if (!wantSet.has(hex)) role.attempted.delete(hex);
    }
    if (want.length === 0) {
      // No cohort: nothing is outstanding, so nothing may be remembered as
      // outstanding. Returning early WITHOUT this left the last cohort's failures
      // pinned for the lifetime of the role.
      role.attempted?.clear();
      // A FAILED LOOKUP IS NOT AN EMPTY NETWORK. noCohort:false keeps this a
      // retryable no-dispatch: pending stays pending, no attempt is burned, and
      // the next tick asks again. Only a lookup that ANSWERED may declare the
      // terminal below.
      if (discoveryFailed) return nil('cohort-lookup-failed');
      // TERMINAL, not "ask again": discovery answered and there is nobody to
      // dispatch to, so no future tick can produce evidence either. The ledger
      // expires these as UNDURABLE — a true statement (this node holds the only
      // copy) and the one leave() must be able to see.
      return nil('no-cohort-available', { noCohort: true });
    }
    // Delta gate (v4.24.1, #333): push the FULL state only when it changed, a
    // new cohort member needs seeding, or the anti-entropy backstop elapsed —
    // otherwise this tick's push is an empty KEEPALIVE (refreshes the backup's
    // lastReplicaAt; empty ingest is a no-op). The per-tick full-cache re-send
    // was the bandwidth fuel of the #332 role-bloat collapse. The signature is
    // cheap and captures every convergence-relevant change (count, high-water,
    // tombstones); any union-ingest bumps it and re-arms one full push.
    const sig = `${role.cache.length}:${this._highWater(role)}:${role.tombstones.size}`;
    // 4.160.0 REPLICATE DELTA (armed + eager caller only). A member gets a delta
    // only with evidence it holds everything up to a known stamp: it is credited
    // (role.replicas, 'consumed' — the only crediting path), a high-water was
    // recorded at that credit and no push to it has failed since (a failure
    // clears the stamp), and the last full push is inside the backstop.
    // Everyone else falls through to the full/keepalive decision below, unchanged.
    // role.sync.sig is NOT advanced by a round that sent ANY member a delta (Orion
    // RD-1): sig and lastFullAt mean "every member of this cohort was sent the
    // full snapshot at sig", and the next sweep relies on that to decide between
    // a full push and a keepalive.
    // gen0 / epoch0 (Orion RD-3): this function awaits its sends. A stamp is
    // recorded afterwards only if nothing invalidated stamps meanwhile and the
    // role is still the same ROOT incarnation. Captured here, in the same
    // synchronous stretch that assembles the payloads below.
    const hwNow = this._highWater(role);
    if (this._replicateDelta && !(hwNow <= role.replicaHwSent)) role.replicaHwSent = hwNow;
    const gen0 = role.replicaHwGen | 0, epoch0 = role.epoch;
    const deltaFor = new Map();
    if (this._replicateDelta && opts?.eager && (now - (role.sync.lastFullAt || 0)) < ROOT_REPLICATE_FULL_MS) {
      for (const hex of want) {
        const hw = role.replicaHw?.get(hex);
        if (role.replicas.has(hex) && Number.isFinite(hw)) deltaFor.set(hex, hw);
      }
    }
    // Armed, an eager round after a stamp was dropped is full for that reason
    // alone (Orion RD-4): sig can stand still across a publish when the cache is
    // at its cap or its last entry is not its newest.
    const full = sig !== role.sync.sig
      || (this._replicateDelta && !!opts?.eager && want.some((hex) => !Number.isFinite(role.replicaHw?.get(hex))))
      || want.some((hex) => !role.replicas.has(hex))
      || (now - (role.sync.lastFullAt || 0)) >= ROOT_REPLICATE_FULL_MS;
    // Full-push budget (task #332, I-11): when the tick's budget is spent, a
    // role needing a full push is DEFERRED whole — no sends, no ledger updates,
    // so next tick re-decides identically and the cursor resumes here. Sending
    // only the keepalive instead would mark a new cohort member as seeded
    // without ever giving it the state. Deferral costs convergence latency,
    // never correctness: the sync ledger still records nothing happened.
    if (full && budget) {
      if (budget.left <= 0) {
        if (budget.deferredAt < 0) { budget.deferredAt = idx; this._replicateCursor = idx; }
        return nil('deferred-no-budget');
      }
      budget.left--;
    }
    // C4 (partial — the half both reviewers agree on regardless of how the
    // completion CONTRACT resolves): credit a cohort member only if the push
    // was actually dispatched. Crediting a target whose _syncPush threw made the
    // role believe it held a backup that had never received one byte.
    //
    // I first wrote here that the false credit also SUPPRESSED THE RETRY, since
    // `full` re-arms on `want.some(hex => !role.replicas.has(hex))` above. The
    // fence does not show that: with the pre-fix code and every push throwing,
    // pushes still continued on later ticks (fence_replica_ledger 2a passes both
    // ways), because the signature check and the ROOT_REPLICATE_FULL_MS backstop
    // re-arm independently. Whether the FULL-vs-keepalive distinction is starved
    // is untested and remains a hypothesis, not a finding. What is demonstrated
    // is narrower and sufficient: the ledger claimed replicas that do not exist.
    //
    // NOTE ON THE NAME: `replicas` still overclaims. A non-throwing _syncPush
    // proves LOCAL DISPATCH, not remote possession — Aster's three-way split of
    // selection / dispatch / receipt. Renaming it (and deciding what discharges
    // the ROOT obligation) is the open C4 decision; this change deliberately
    // does not pre-empt it, and lastFullAt below is untouched for that reason.
    // The ledger records the EVIDENCE, per Aster's selection / dispatch / receipt
    // split. routeMessage reports failure by RESOLVING {consumed:false,...} rather
    // than throwing, so the verdict comes from the resolved value:
    //   consumed:true    → role.replicas   via:'consumed'     — verified dispatch
    //   consumed:false   → role.attempted  via:'failed'       — explicit failure
    //   rejection        → role.attempted  via:'failed'       — explicit failure
    //   declared none    → role.attempted  via:'unsupported'  — honest, no evidence
    //   claimed, void    → role.attempted  via:'violation'    — contract breach, LOUD
    //
    // ONLY 'consumed' CREDITS. An earlier version of this comment — and of the
    // code — recorded a void return as 'unreported' and credited it as a replica,
    // which let test doubles set a production durability semantic. Both reviewers
    // rejected the inference itself: capability is DECLARED, never guessed
    // (v4.58.0). See dispatch.js.
    //
    // Pushes are issued together and classified afterwards. Serialising them would
    // put one routing round-trip per cohort member on the publish confirm path,
    // which wireHandlers awaits.
    const declares = this.dht?.verdictsSupported;
    const sent = want.map((hex) => {
      let p;
      // rd (armed, content-bearing pushes only): what this push claims. `since`
      // is the stamp a delta starts from (null on a full push), `hw` the stamp it
      // reaches. A receiver that understands it answers `retained` (Aster 0fe7b43e).
      const isDelta = deltaFor.has(hex);
      const rd = (this._replicateDelta && (isDelta || full)) ? { since: isDelta ? deltaFor.get(hex) : null, hw: hwNow } : null;
      try { p = this._syncPush(idBig(hex), t, role, 'COHORT_REPLICATE', isDelta ? { sinceHw: deltaFor.get(hex), rd } : { full, rd }); }
      catch { return { hex, verdict: 'failed' }; }                  // sync throw
      return Promise.resolve(p).then(
        (r) => ({ hex, verdict: dispatchVerdict(r, declares), retained: (r && typeof r === 'object') ? r.retained : undefined }),
        () => ({ hex, verdict: 'failed' }),                          // async reject
      );
    });
    // dispatched:true — these pushes really went out, so the outcome IS evidence.
    // snapshot carries whether the payload contained the role's state: only a
    // FULL push can testify about a message. See the nil() header above.
    // The full-push record advances only when EVERY member was sent the full
    // snapshot (RD-1). `snapshot` below is the weaker fact, that content went out.
    const fullSent = !!full && deltaFor.size === 0;
    const contentSent = (!!full && want.some((hex) => !deltaFor.has(hex))) || deltaFor.size > 0;
    const out = { attempted: want.length, verified: 0, failed: 0, unsupported: 0, violation: 0, unretained: 0,
                  dispatched: true, snapshot: contentSent, delta: deltaFor.size, failures: [] };
    // role.attempted is a BOUNDED DIAGNOSTICS RECORD, deliberately outside
    // role.replicas and outside every repair, confirm and handoff decision path.
    // It exists so the difference between "no evidence" and "evidence of failure"
    // is inspectable rather than inferred. Nothing reads it to decide anything.
    role.attempted ??= new Map();
    const verdicts = await Promise.all(sent);
    const fresh = role.isRoot && role.epoch === epoch0 && (role.replicaHwGen | 0) === gen0;   // RD-3: read ONCE, before this round's own failures bump it
    // DURABILITY IS ABOUT ONE MESSAGE (Aster 0fe7b43e). Armed, the eager caller
    // names the pending message's stamp. A member counts toward `verified` only
    // if its push COVERED that stamp (a full push, or a delta starting below it)
    // and the receiver answered `retained: true`. Armed, a bare `consumed` is a
    // receipt for dispatch and is NOT durability evidence, for a full push as for
    // a delta (Aster 650e31bf): a peer that answers only the receipt still gets
    // its full pushes and is still credited in role.replicas, and counts toward
    // no publish's or kill's durability. Unarmed, nothing here changes.
    const coverTs = this._replicateDelta && Number.isFinite(opts?.coverTs) ? opts.coverTs : null;
    for (const { hex, verdict, retained } of verdicts) {
      if (verdict === 'consumed') {
        const isDelta = deltaFor.has(hex);
        const covered = coverTs === null || (isDelta ? deltaFor.get(hex) < coverTs : !!full);
        const kept = !this._replicateDelta || retained === true;
        if (covered && kept) out.verified++; else out.unretained++;
        role.inheritRefused?.delete(hex);
        role.replicas.set(hex, { at: now, via: 'consumed' });        // the ONLY crediting path
        // 4.160.0: a content-bearing push that was consumed proves the member holds
        // everything up to hwNow (full) or had up to its old stamp and now the rest
        // (delta). A keepalive proves nothing new about content.
        // Never backwards (two rounds may land out of order), and never after an
        // invalidation that happened while this push was in flight (RD-3).
        // ONLY ON THE RECEIVER'S WORD (Aster 0fe7b43e). `consumed` is a receipt for
        // dispatch: _onReplicate answers it for a frame it queued and for one it
        // dropped. A stamp is recorded only when the receiver answered
        // `retained: true`, which it does after its ingest has run. A kernel that
        // does not answer it never earns a stamp and keeps getting full pushes.
        if (fresh && retained === true && (full || isDelta)) {
          const prev = (role.replicaHw ??= new Map()).get(hex);
          role.replicaHw.set(hex, Number.isFinite(prev) ? Math.max(prev, hwNow) : hwNow);
        } else if (retained !== true && role.replicaHw?.has(hex)) {
          this._replicaHwClear(role, hex);                           // it held a stamp and did not confirm this push: the next one is full
        }
        continue;
      }
      this._replicaHwClear(role, hex);   // 4.160.0: no delta after a push that was not consumed; the next push to it is full
      if (this._replicaInherit) (role.inheritRefused ??= new Map()).set(hex, now);   // RI-2: read only by _inheritCohort
      out[verdict]++;
      out.failures.push({ id: hex.slice(0, 12), v: verdict });   // WHO the push failed to + its dispatch verdict — replication-failure attribution (#45/#432/#397)
      role.attempted.set(hex, { at: now, via: verdict });
      if (verdict === 'violation') {
        this._log('error', 'pubsub:dispatch-contract-violation', {
          topic: idHex(t).slice(0, 12), peer: hex.slice(0, 12),
          detail: 'adapter declares verdictsSupported but returned no verdict',
        });
      }
    }
    // A prior credit is NOT deleted when this tick fails: that entry records what
    // was true at its own `at`, and erasing it would replace a past fact with a
    // present one.
    if (fullSent) { role.sync.sig = sig; role.sync.lastFullAt = now; }
    return out;
  },

  // 3c REPLICAS INHERIT (Closer-Born v0.6; David 2026-11-03 "go ahead with
  // 3c"; option replicaInherit). The candidate set is condition C1's: the
  // nodes that hold a role for the topic (this root's seated subscribers,
  // whatever their kind) plus the nodes its walks visited, beside the
  // discovery list. Closest first; the farthest current replica is displaced
  // by any closer candidate and, no longer pushed to, lapses on its standby
  // lease. Never self, never the bridge.
  _inheritCohort(t, role, discovered, bridge) {
    const K = this._rootReplicas;
    if (K <= 0) return [];
    const skip = new Set();
    for (const b of [bridge, (typeof this._closerBornBridge === 'function') ? this._closerBornBridge() : null]) {
      if (b != null) { try { skip.add(lc(idHex(idBig(b)))); } catch { /* */ } }
    }
    const selfHex = lc(idHex(this.nodeId));
    const pool = new Map();   // hex -> source
    const add = (id, src) => {
      let hex; try { hex = lc(idHex(idBig(id))); } catch { return; }
      if (hex === selfHex || skip.has(hex) || pool.has(hex)) return;
      if (this._regionRoles && !this._roleRegionOk(t, hex)) return;           // REGION ROLES
      pool.set(hex, src);
    };
    for (const id of (Array.isArray(discovered) ? discovered : [])) add(id, 'discovered');
    // RI-2 (Orion 867c3048): a seated or walked candidate whose last push
    // failed (a remote bridge refuses REPLICATE) is not re-picked for RENEW_MS,
    // so it cannot hold a cohort slot that never credits. Discovery keeps its
    // existing semantics.
    const refused = role.inheritRefused;
    if (refused) for (const [h, at] of [...refused]) if (this._now() - at >= RENEW_MS) refused.delete(h);   // RI-3 (Orion 7af4822f): bounded under churn
    const fresh = (h) => !(refused && refused.has(h));
    for (const h of (role.subscribers?.keys?.() ?? [])) if (fresh(lc(h))) add(h, 'seated');
    const seen = role.verifySeen;
    if (seen && (this._now() - seen.at) <= 2 * ROOT_VERIFY_MS) for (const h of seen.ids) if (fresh(h)) add(h, 'walked');
    const ranked = [...pool.keys()].sort((a, b) => ((idBig(a) ^ t) < (idBig(b) ^ t) ? -1 : 1));
    const want = ranked.slice(0, K);
    const before = [...(role.replicas?.keys?.() ?? [])];
    const entering = want.filter((h) => !role.replicas?.has(h));
    if (entering.length && before.length) {
      this._log('info', 'replica-inherit', {
        topic: idHex(t).slice(0, 12),
        in: entering.map((h) => `${h.slice(0, 10)}:${pool.get(h)}`),
        out: before.filter((h) => !want.includes(h)).map((h) => h.slice(0, 10)),
        pool: pool.size,
      });
    }
    return want;
  },

  _nearestReachable(tBig, n, bridge) {
    if (n <= 0 || typeof this.dht.neighbors !== 'function') return [];
    const cand = [];
    for (const nb of (this.dht.neighbors() || [])) {
      let b; try { b = idBig(nb); } catch { continue; }
      if (b === this.nodeId || (bridge != null && b === bridge)) continue;
      if (this._regionRoles && !this._roleRegionOk(tBig, b)) continue;        // REGION ROLES
      cand.push(b);
    }
    cand.sort((a, b) => (a ^ tBig) < (b ^ tBig) ? -1 : 1);
    return cand.slice(0, n).map(b => lc(idHex(b)));
  },

  // ── The EARLY-RESEND PUMP (v4.25.0, Phase 6 consolidation) ──────────────
  // One implementation for every sub-tick publish re-send. Before this there
  // were two mechanisms with identical quench and idempotence but separate
  // timer plumbing: the cold-publish burst and the warm first-publish resend.
  // A publish now registers ONE plan (a list of inter-send gaps, chosen by
  // _earlyResendPlan at pubsubPublish) and this pump walks it with a single
  // chained timer, re-resolving the root hint each step (the background
  // lookup that nudges integration) and stopping the moment the pending entry
  // vanishes (confirmed by observation, I-9, or aged out). The tick's coarse
  // retry (refreshTick 1c) is the third leg of the same policy: same map,
  // same quench, tries/TTL bounded there. Idempotent end-to-end: roots dedup
  // by msgId.
  _earlyResendPlan(cold, firstPublish) {
    if (cold) return [
      // fast wave (~1s) while the table warms, then a slower wave (~2s more)
      // keeps re-shooting at the true root as integration continues
      ...Array(COLD_BURST_TRIES).fill(COLD_BURST_INTERVAL_MS),
      ...Array(COLD_BURST_SLOW_TRIES).fill(COLD_BURST_SLOW_INTERVAL_MS),
    ];
    if (firstPublish) return [FIRST_PUBLISH_RESEND_MS];  // catch a tree formed microseconds before
    return [];
  },

  _earlyResendPump(topicBig, msgId, gaps) {
    let i = 0;
    const step = () => {
      if (i >= gaps.length) return;
      const h = setTimeout(() => {
        this._burstTimers.delete(h);
        const p = this._pendingPub?.get(pendingKey(topicBig, msgId));
        if (!p) return;                                 // confirmed or aged out → quench
        const via = this._pubVia(topicBig);
        p.via = via[0] ?? null;
        this._send(T.PUB, { topicId: idHex(topicBig), via, json: p.json });
        i++; step();
      }, gaps[i]);
      if (typeof h.unref === 'function') h.unref();
      this._burstTimers.add(h);
    };
    step();
  },

  // "Cold" = this node hasn't accreted enough neighbours to route reliably to an
  // arbitrary topic root yet (a freshly-joined node). Cheap, and self-clearing:
  // once the synaptome fills past the threshold, publishes go back to a single send.
  _isColdPublisher() {
    if (typeof this.dht.neighbors !== 'function') return false;
    let n = 0; try { n = (this.dht.neighbors() || []).length; } catch { /* */ }
    return n < COLD_PEER_THRESHOLD;
  },

  // Implicit ACK for the persistent publish/kill retry: when this node OBSERVES a
  // msgId locally (it became root and cached it / it relayed it / it was delivered
  // to our app, or a kill tombstoned it), any pending publish/kill we hold for that
  // msgId has demonstrably reached a holder — stop re-sending it. Publishers that
  // never observe their own msg (non-subscribed, non-root) fall back to the bounded
  // maxTries/TTL in refreshTick.
  // 4.156.0: confirm is PER TOPIC. A msgId is not unique across topics (it
  // carries no topic), so seeing the message on one topic says nothing about
  // the same body published to another. Every caller names the topic it saw.
  // A caller without a topic (none today) falls back to the old msgId-wide
  // confirm rather than leaving entries to run out their tries.
  _confirmPending(topicBig, msgId) {
    if (!msgId) return;
    if (topicBig !== null && topicBig !== undefined) {
      const key = pendingKey(topicBig, msgId);
      this._pendingPub?.delete(key);
      this._pendingKill?.delete(key);
      return;
    }
    for (const map of [this._pendingPub, this._pendingKill]) {
      if (!map) continue;
      for (const [key, p] of map) if (p.msgId === msgId) map.delete(key);
    }
  },

  // A peer died (channel closed / evicted) or announced its departure: every
  // root beacon naming it is now a ghost. Purge them so the defer gates
  // (SUB/PUB/promotion) stop steering topics at a corpse — otherwise, until
  // the 50s TTL, stranded traffic keeps deferring to a node that can never
  // serve, and promotions stay suppressed.
  //
  // The dead peer can't be anyone's UPSTREAM either. A pin on a corpse is not
  // a blackhole — the next renewal routed toward it is popped at the live
  // terminal ('reroute') and re-seats at the true root, which re-pins us via
  // the deliver `from` — but while pinned, `attached` stays true, so an app
  // subscriber's adaptive renewal can sit at the backed-off ceiling (up to
  // RENEW_MS = 60s of staleness) before that healing renewal fires, and the
  // reachable-root fallback stays gated off. Drop the pin NOW and reset the
  // renewal clock so the very next tick re-homes unpinned (external review
  // finding, validated 2026-07-13).
  pubsubPeerDied(deadHex) {
    if (typeof deadHex !== 'string') return;
    const dead = lc(deadHex);
    for (const [t, b] of this._rootBeacons) {
      if (b?.root === dead) this._rootBeacons.delete(t);
    }
    for (const [t, up] of this._upstream) {
      if (Array.isArray(up) && up[0] === dead) {
        this._upstream.delete(t);
        const s = this.mySubscriptions.get(t);
        if (s) { s.interval = this.renewFastMs; s.lastRenewSent = null; }  // null = 'renew now', NOT a time (C2)
      }
    }
  },

  // Called from AxonaPeer.leave() while the transport is still up: for every
  // topic we ROOT and hold cache for, push the cache to the heir (next-closest
  // live node) so the history isn't lost when we go. Best-effort; never throws.
  // Pick heir + runner-up from a candidate id list (closest-first as supplied).
  // The heir adopts the root claim; any reachable node is a valid, findable root,
  // so region is not a selection gate — it is only a placement hint in the id. (UNARMED. With regionRoles armed a role goes only to a node in the topic's region: regionRoles.js, David 2026-11-13.)
  _pickHeirs(topicBig, ids) {
    const ordered = [];
    for (const id of (Array.isArray(ids) ? ids : [])) {
      let b; try { b = idBig(id); } catch { continue; }
      if (b === this.nodeId) continue;
      if (this._regionRoles && !this._roleRegionOk(topicBig, b)) continue;    // REGION ROLES: the heir is in the topic's region, or there is none
      ordered.push(b);
    }
    const heir = ordered.length > 0 ? ordered[0] : null;
    let alt = null;
    for (const b of ordered) { if (heir !== null && b !== heir) { alt = b; break; } }
    return { heir, alt };
  },

  // Can this departing NON-ROOT holder prove the topic's root is alive right
  // now? STRICT by design — the opposite default from _isReachableId (which
  // optimistically returns true when the mesh isn't introspectable, correct
  // for avoiding root splits but lethal here: a false "alive" drops the last
  // copy of a message forever). Liveness = a candidate root (the principal in
  // role.backupOf, or a fresh beacon's root) is a CURRENT direct neighbour.
  // No neighbour introspection → cannot confirm → hand off.
  _rootAliveForLeave(topicBig, role) {
    if (typeof this.dht.neighbors !== 'function') return false;
    let neigh; try { neigh = this.dht.neighbors() || []; } catch { return false; }
    const now = this._now();
    const candidates = new Set();
    if (role.backupOf) { try { candidates.add(idBig(role.backupOf)); } catch { /* */ } }
    const b = this._rootBeacons.get(topicBig);
    if (b && b.exp > now && b.root) { try { candidates.add(idBig(b.root)); } catch { /* */ } }
    candidates.delete(this.nodeId);
    if (!candidates.size) return false;
    for (const n of neigh) {
      let nb; try { nb = idBig(n); } catch { continue; }
      if (candidates.has(nb)) return true;
    }
    return false;
  },

  async pubsubLeaveHandoff() {
    if (typeof this.dht.findKClosest !== 'function') return;
    const sleep = (ms) => new Promise(r => setTimeout(r, ms));
    // Environment-Gated Disconnect (Aster fe176420): a handoff cut off by
    // leave()'s hard deadline, or whose manager stopped, ENDS. It starts no
    // further lookup, send or wait. Checked at every loop head below.
    this._leaveHandoffAbort = false;
    const cut = () => this._leaveHandoffAbort === true;
    this._handoffAcked = new Set();
    this._handoffXfer = new Map();          // 4.164.0: cut handoffs out, by topic (syncEngine._syncPush)

    // Phase A — resolve heirs, PARALLEL with bounded concurrency. This used to
    // be one topic at a time — one iterative network lookup each — so a burst
    // publisher that had rooted a few dozen fresh topics (field case: an alert
    // bot left holding 25 roots) could not finish inside leave()'s time bound,
    // and every topic past the cutoff died with the departing node. Eight
    // lookups in flight turns 25 sequential round-trips into ~3 rounds.
    const jobs = [];
    for (const [t, role] of this.axonRoles) {
      if (!role.cache.length) continue;
      // NON-ROOT holders (backup replicas, caching children) hand off too —
      // gated on root liveness. The old `!role.isRoot` skip silently dropped
      // a departing backup's cache; when churn had already cascaded the LAST
      // copy of a message onto that backup, the message died with it — the
      // alert-bot "9-13% of pubs never preserved, no replay recovers them"
      // loss (diag: 100% of restart-loss was exactly this HANDOFF_GAP).
      // Skip only on POSITIVE confirmation that the topic's root is alive
      // RIGHT NOW (open mesh link): beacons/keepalives stay "fresh" for tens
      // of seconds after a root departs, so on a mass teardown every passive
      // signal lies. The asymmetry sets the default — a false "alive" loses
      // the last copy forever; a false "dead" costs one redundant handoff
      // that the heir's handoffArrived/liveCloserRoot reconciliation
      // converges harmlessly (demote + push-up).
      if (!role.isRoot && this._rootAliveForLeave(t, role)) continue;
      jobs.push({ t, role, heir: null, alt: null, key: lc(idHex(t)) });
    }
    // Priority order (leave() races this whole handoff against a time bound,
    // so what runs FIRST is what survives a cut-off departure):
    //   1. SINGLETON roots (replicas.size === 0) — we hold the network's ONLY
    //      copy; if the handoff dies before these send, the history is gone
    //      forever (the alert-bot ~10% deterministic loss: a burst publisher's
    //      300+ roles never finished inside the flat bound, and the same
    //      topics past the cutoff died on every run).
    //   2. Replicated roots — a backup exists, but the heir still needs the
    //      claim transfer for prompt convergence.
    //   3. Non-root holders — redundancy pushes; cheapest and least urgent.
    // Within a tier, larger caches first (more messages at stake per send).
    const tier = (j) => j.role.isRoot ? ((j.role.replicas?.size ?? 0) === 0 ? 0 : 1) : 2;
    jobs.sort((a, b) => (tier(a) - tier(b)) || (b.role.cache.length - a.role.cache.length));
    // Row 4: every party to a handoff in flight is a duty while this runs
    // (AxonaManager._walkObligations reads heir/alt from here).
    // LIFETIME, exactly (Aster 01bb6555): the marker is set here, at job
    // construction, and cleared when this function RETURNS, after Phase C
    // has ISSUED its fire-and-forget pushes. It represents the ORCHESTRATION
    // of the handoff, not the completion of any send, and it is not custody
    // discharge: an acked handoff is discharged by its ack (handoffArrived),
    // never by this marker clearing. After the return the node is departing;
    // the gate has no further voluntary close to guard, and leave() may
    // abandon this promise at its time bound, which leaves the marker set on
    // a node that is leaving anyway. Retry selection may overwrite heir/alt
    // while an earlier send is unresolved; the marker then names the current
    // targets, and the earlier target is protected by nothing but the
    // departure itself.
    this._handoffInFlight = jobs;
    let i = 0;
    const resolver = async () => {
      while (i < jobs.length && !cut()) {
        const job = jobs[i++];
        try {
          // Over-fetch so the in-region preference has candidates (#362).
          const arr = await this.dht.findKClosest(job.t, 8);
          const picked = this._pickHeirs(job.t, arr);
          job.heir = picked.heir; job.alt = picked.alt;
        } catch { /* fall through to the iterative probe */ }
        // findKClosest is LOCAL-only; a leaver with a thin table (fresh burst
        // publisher) can see nobody but itself even though the network is
        // populated. Mirror _rootHint_'s self-closest escape: probe with the
        // ITERATIVE lookup before giving up on the topic's history.
        if (job.heir === null && typeof this.dht.lookup === 'function') {
          try {
            const r = await this.dht.lookup(job.t);
            // path[] = terminus + nearby candidates; apply the same in-region
            // preference (#362) rather than blindly taking the terminus.
            const picked = this._pickHeirs(job.t, (r && Array.isArray(r.path)) ? r.path : []);
            if (picked.heir !== null) { job.heir = picked.heir; if (job.alt === null) job.alt = picked.alt; }
          } catch { /* no heir resolvable → the cohort spray below still fires */ }
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(8, jobs.length) }, resolver));

    // Phase B — CONFIRMED handoff (v4.24.0), batch-phased. The old single
    // fire-and-forget _route silently transferred nothing whenever delivery
    // failed or no heir was resolvable (diagnosis: gone=40/40 at leaveMs≈11ms —
    // a confirmation failure, not a window failure). Send a whole ROUND to
    // every unacked heir, then wait ONE shared ack window (early-exit as acks
    // land), then retry the stragglers — total added latency is bounded by
    // ~HANDOFF_TRIES×HANDOFF_ACK_MS regardless of topic count, preserving the
    // parallelism that phase A bought.
    //
    // `from` names the DEPARTING root so the heir can (a) purge our stale root
    // beacon and (b) never defer its new claim back to us — without it, the
    // heir adopted the history and then immediately demoted toward our
    // still-fresh beacon, undoing the handoff.
    const sendable = jobs.filter(j => j.heir !== null);
    const unacked = () => sendable.filter(j => !this._handoffAcked.has(j.key));
    for (let round = 0; round < HANDOFF_TRIES && unacked().length && !cut(); round++) {
      // Heir re-resolve on retry rounds (Phase 8, #340 — FLAGGED behavior
      // change): a round-0 heir that never acks is often GONE, not slow — the
      // total-cohort-teardown case (fleet restart: everyone leaves at once and
      // every leaver's round-0 table names other leavers). Retrying the same
      // corpse for every round burned the whole ack budget and the history
      // died with the last holder. Re-resolve each unacked topic's heir from
      // the CURRENT table before retrying, prefer a REACHABLE candidate, and
      // remember the previous pick as the runner-up for Phase C.
      if (round > 0) {
        for (const j of unacked()) {
          if (cut()) break;
          try {
            const arr = await this.dht.findKClosest(j.t, 8);
            // Reachability first: a reachable heir can adopt the claim now. Region
            // is not a selection gate — only a placement hint folded into the id. (UNARMED. With regionRoles armed a role goes only to a node in the topic's region: regionRoles.js, David 2026-11-13.)
            const reachTier = [], rest = [];
            for (const id of (Array.isArray(arr) ? arr : [])) {
              let b; try { b = idBig(id); } catch { continue; }
              if (b === this.nodeId) continue;
              if (this._regionRoles && !this._roleRegionOk(j.t, b)) continue;   // REGION ROLES
              let hex = null; try { hex = lc(idHex(b)); } catch { continue; }
              const reach = typeof this._isReachableId === 'function' && this._isReachableId(hex);
              (reach ? reachTier : rest).push(b);
            }
            const ordered = reachTier.concat(rest);
            const pick = ordered.length > 0 ? ordered[0] : null;
            if (pick !== null && pick !== j.heir) { j.alt = j.heir; j.heir = pick; }
          } catch { /* keep the previous heir */ }
        }
      }
      for (const j of unacked()) {
        try {
          // Q2 FOLLOW-UP (Aster, council 2026-07-31). _syncPush RETURNS the dispatch
          // promise as of v4.57.0; it previously returned undefined. A caller that drops
          // it now creates an UNHANDLED REJECTION, and Node >=15 TERMINATES the process
          // on those — a crash I introduced, on the leave path, in shipped code.
          // ACK/no-claim semantics deliberately unchanged: this HANDOFF is retried via
          // unacked() and makes no ledger claim. Only the rejection is absorbed.
          if (j.role.isRoot) {
            Promise.resolve(this._syncPush(j.heir, j.t, j.role, 'HANDOFF')).catch(() => {});
            continue;
          }
          // A departing NON-ROOT holder must not mint a root at the receiver.
          // HANDOFF makes the heir ADOPT; multiple departing backups each
          // handing off (possibly to different mid-churn heirs) minted
          // competing roots whose subscribers starved of live fan-out (POST
          // all-delivered 90%→60% in the paired restart harness). REPLICATE
          // carries the same cache with the right ingest semantics — union-
          // ingest at a root, backup nature elsewhere — so the history lands
          // without an adoption. Fire-and-forget to the heir + runner-up (no
          // ack exists for REPLICATE): this is a TARGETED push to the topic-
          // closest node — which post-churn is normally the already-promoted
          // heir — not the 4.24.0 K-closest cohort spray (Phase C note below).
          // Q2/C4 — THE EXEMPTION IS EARNED, NOT ASSUMED. This previously marked
          // the handoff acked unconditionally, on the strength of a call that had
          // not thrown. routeMessage reports failure by RESOLVING exhausted, so a
          // departing holder whose push went nowhere retired itself from the retry
          // rounds and took the history with it — the #361 loss mode, on the one
          // path where a dropped push is PERMANENT because the sender is leaving.
          // No REPLICATE ack exists, so the evidence available is dispatch: an
          // explicit failure keeps `j` in unacked() for the next round; a silent
          // (unreporting) adapter is treated as sent, exactly as before.
          // v4.58.0: EXPLICIT verified-success. This was `dispatchVerdict(r) !== 'failed'`
          // — a negative test, which is precisely how 'unknown' sneaks into a success
          // path (Aster named this line). A departing holder now earns its permanent
          // retry exemption ONLY from a verified dispatch.
          const decl = this.dht?.verdictsSupported;
          const dispatched = (p) => Promise.resolve(p).then(
            (r) => dispatchVerdict(r, decl) === 'consumed',
            () => false,
          );
          const sends = [dispatched(this._syncPush(j.heir, j.t, j.role, 'REPLICATE'))];
          if (j.alt !== null && j.alt !== j.heir) {
            sends.push(dispatched(this._syncPush(j.alt, j.t, j.role, 'REPLICATE')));
          }
          Promise.all(sends).then((oks) => {
            if (oks.some(Boolean)) this._handoffAcked.add(j.key);   // exempt from retry rounds + Phase C
          });
        } catch { /* best-effort */ }
      }
      // Ack window — SCALED and PROGRESS-AWARE (review 2026-07-25). The flat
      // HANDOFF_ACK_MS window was batch-size-invariant while heir-side ingest
      // is O(topics received): a mass leaver's heirs (a few relays absorbing
      // dozens of simultaneous cache ingests, time-sliced per I-11) ack in
      // O(K), so "unacked" overwhelmingly meant ACKED LATE (Phase C note
      // below) and sole-copy topics fell through to a single unconfirmed
      // fallback send. Window = base + per-topic margin (capped); early-exit
      // when all acked (unchanged); stall-exit when no NEW ack lands for a
      // full base window — acks stopped flowing, further waiting is dead time
      // (same evidence-not-time shape as leave()'s drain stall clock).
      const windowMs = Math.min(HANDOFF_ACK_MAX_MS,
        HANDOFF_ACK_MS + HANDOFF_ACK_PER_TOPIC_MS * unacked().length);
      let deadline = Date.now() + windowMs;
      const hardDeadline = Date.now() + HANDOFF_ACK_MAX_MS;
      // WF-2 (Orion d44026ba): a cut handoff acks part by part. An acked part
      // is progress; counting whole topics only called a 20-part transfer
      // stalled at 700 ms while its parts were still being acked. The round's
      // window was sized for one frame per topic, so a part acked also moves
      // the round's end one base window on, never past the per-round cap.
      let lastAckCount = this._handoffAcked.size, lastPart = this._handoffPartProgress ?? 0, lastProgressAt = Date.now();
      while (Date.now() < deadline && unacked().length && !cut()) {
        await sleep(25);
        const partNow = this._handoffPartProgress ?? 0;
        if (partNow > lastPart) deadline = Math.min(hardDeadline, Math.max(deadline, Date.now() + HANDOFF_ACK_MS));
        if (this._handoffAcked.size > lastAckCount || partNow > lastPart) {
          lastAckCount = this._handoffAcked.size; lastPart = partNow; lastProgressAt = Date.now();
        } else if (Date.now() - lastProgressAt >= HANDOFF_ACK_MS) break;
      }
    }

    if (cut()) return;

    // Phase C — durability fallback (v4.24.1, #333). A departing node must
    // NEVER send REPLICATE: 4.24.0 sprayed every unacked topic's cache to the
    // K-closest cohort here, and each recipient became a BACKUP of a root that
    // was — by definition — about to be gone. Those orphan backups re-subscribe
    // toward the topic every tick; under load their SUBs strand into duplicate
    // sub-terminal roots, every duplicate replicates its cache to ITS cohort,
    // and the soak collapsed the backbone twice on exactly this loop (roles
    // >2000 → ingest storms → heartbeat evictions → mesh death). And because
    // the ack window is a race against load, "unacked" usually meant "acked
    // late" — the spray fired for topics whose heir already held the history.
    //
    // The fallback is now a single extra HANDOFF to the runner-up candidate:
    // the recipient adopts through the normal heir path (proper holder, purges
    // our beacon, never defers back to us) and the worst case plants TWO
    // holders that reconcile via union-ingest — the 4.22.1 footprint plus one
    // alternative, instead of an unbounded backup cascade. Heirless AND
    // alt-less topics get the honest warn (nothing routable exists to hold the
    // history — same terminal case as 4.22.1).
    const leftovers = jobs.filter(j => !this._handoffAcked.has(j.key));
    const lastPushes = [];   // WF-2: the fallback's parts must leave before the channels close
    for (const j of leftovers) {
      const target = (j.alt !== null && j.alt !== j.heir) ? j.alt : j.heir;
      this._log('warn', 'handoff-unacked',
        { topic: idHex(j.t).slice(0, 12), heir: j.heir === null ? 'none' : idHex(j.heir).slice(0, 10),
          fallback: target === null ? 'none' : idHex(target).slice(0, 10) });
      if (target === null) continue;
      // Role nature decides the push, never region: a departing ROOT hands the
      // claim to its heir (adopt → becomes the findable root, valid regardless of
      // region), while a departing BACKUP replicates to a durable holder and never
      // mints a root — a backup-minted root would spawn a competing root from
      // replica state (the #333 orphan-backup cascade). This mirrors the primary
      // dispatch above; region is a placement hint in the id, not a rooting gate.
      const policy = j.role.isRoot ? 'HANDOFF' : 'REPLICATE';
      // Same unhandled-rejection absorption. This last-gasp fallback makes no claim
      // on the result — nothing follows it — so semantics are unchanged.
      try {
        lastPushes.push(Promise.resolve(this._syncPush(target, j.t, j.role, policy)).catch(() => {}));
      } catch { /* best-effort */ }
    }
    // WF-2 (Orion d44026ba): a cut push sends its parts one after another. This
    // returned at once, leave() said peer-leaving and stopped the transport, and
    // parts 2..N of the last copy never left. Wait for them; leave() bounds the
    // whole handoff with its own race.
    if (lastPushes.length) await Promise.allSettled(lastPushes);
    this._handoffInFlight = null;
  },

  // ── lifecycle: renewal + eviction + TTL sweep ────────────────────────
  start() {
    this._stopped = false;
    if (this._timer) return;
    // Duration is measured HERE, not inside refreshTick: the tick is async with
    // several awaits, so a tail assignment inside the body would stop the clock
    // before the awaited work finished and under-report every slow tick.
    // Duration = work this node DID; lag (measured at tick start) = time it was
    // DENIED. A long duration with low lag is busy-but-healthy; high lag is a
    // node losing the event loop, which is the failure that gets it kicked.
    this._timer = setInterval(() => {
      const t0 = this._now();
      this.refreshTick()
        .catch(() => {})
        .finally(() => { this._tickDurMs = Math.max(0, this._now() - t0); });
    }, this.refreshIntervalMs);
    if (typeof this._timer.unref === 'function') this._timer.unref();
  },

  stop() {
    // Environment-Gated Disconnect (Orion eb617ade 3c): a stopped manager is
    // marked stopped, and its cold-subscribe steer cycles end. They gate on
    // mySubscriptions, which a stop does not empty, so their SUB_RETRY_MS
    // timers kept running lookups and sending SUBs after closeUrgent().
    this._stopped = true;
    this._leaveHandoffAbort = true;                                    // a leave handoff still running ends with the manager
    this._coldSteerGen?.clear?.();
    if (this._timer) { clearInterval(this._timer); this._timer = null; }
    this._verifyInflight?.clear?.();   // VW-2 note (Orion 867c3048): a verify settling after a standalone stop acts on nothing
    for (const h of this._burstTimers) clearTimeout(h);
    this._burstTimers.clear();
  },

};

export default repairPlaneMethods;
