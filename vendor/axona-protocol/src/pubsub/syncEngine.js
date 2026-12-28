// =====================================================================
// syncEngine.js — the sync engine, repair side (v0.2 refactor, Phase 8).
//
// ONE operation moves topic state between peers for repair/durability.
// Before this module the six repair policies each hand-rolled their own
// snapshot assembly, verb emission, and receiver composition across
// wireHandlers.js and repairPlane.js — the 4.22.0 lw-pull storm, the 4.24.0
// departure spray, and the #353 ephemeral-publisher strand all lived in the
// seams between those hand-rolled copies. Now:
//
//   · SYNC_POLICIES is the NORMATIVE policy table (Axona-Architecture §VIII).
//     Every row is typed by the role natures (Phase 7): it names the nature
//     it creates on the receiver and that nature's eviction path — the
//     principal-liveness rule (INVARIANTS I-10) made machine-checkable.
//   · _syncPull / _syncPush / _syncAnswerPull are the ONLY emission sites
//     for the repair verbs (PULLUP, REPLAYUP, REPLICATE, HANDOFF) — enforced
//     statically by test/smoke_emission_sites.mjs.
//   · _syncIngest is the ONE receiver composition (tombstones first, then
//     verified stamped ingest) with per-policy hooks.
//   · Per-pair quench ledgers (role.sync, Phase 6) are consulted INSIDE the
//     engine, not at call sites — a new policy cannot forget its quench.
//
// The hot delivery path (fan-out, replay-on-seat, DELIVER) is deliberately
// OUT (plan §7 Phase 8): it is high-rate, latency-sensitive, its quench
// machinery is already unified in topicStore, and no incident has lived
// there. It joins the engine only if it earns its way in.
// =====================================================================

import { T, METRICS_LEASE_MS, APPOINTMENT_SKEW_MS, STANDING_LEASE_MAX_MS, STANDBY_LEASE_MS } from './constants.js';
import { idHex, idBig, lc, isHexId } from './ids.js';
import { makeRole, RootClaim } from './rootClaim.js';
import { utf8Bytes, packWireParts, WIRE_PACK_BODY, WIRE_BODY_MAX } from '../transport/wire.js';

// ── The typed policy table ──────────────────────────────────────────────
// Fields (all required — smoke_sync_engine.mjs asserts completeness):
//   mode              'pull' | 'push' | 'ingest' | 'gate'
//   verb              wire verb the policy emits (or rides on)
//   trigger           when the policy fires (prose, normative)
//   summary           what evidence the decision compares (hw/lw/sig/…)
//   createsOnReceiver role nature planted on the receiving node, or null
//   evictor           that nature's eviction path (principal-liveness, I-10)
//   ledger            the role.sync quench state the engine consults, or null
//   rateBound         what bounds the policy's send rate
export const SYNC_POLICIES = Object.freeze({
  REPLAY_UP: Object.freeze({
    mode: 'pull', verb: 'PULLUP',
    trigger: "renewal SUB advertises a child hw ABOVE mine (I hold less than my child)",
    summary: 'hw', createsOnReceiver: null,
    evictor: 'natural quench: my hw catches up to the child’s on union',
    ledger: null, rateBound: 'one pull per triggering renewal; delta-only answer',
  }),
  SPLIT_UNION: Object.freeze({
    mode: 'pull', verb: 'PULLUP',
    trigger: "renewal SUB advertises a child lw BELOW my lw (pre-transition half I never saw)",
    summary: 'lw', createsOnReceiver: null,
    evictor: 'natural quench: my lw drops to the child’s on union',
    ledger: 'pulledLw (one-shot per (child, lw); re-arms only if lw DECREASES — 4.22.1 storm guard)',
    rateBound: 'ledger one-shot',
  }),
  EMPTY_ROOT_PROBE: Object.freeze({
    mode: 'pull', verb: 'PULLUP',
    trigger: 'a root with an EMPTY cache (birth probe + renewal sweep) pulls the cohort',
    summary: 'empty-cache', createsOnReceiver: null,
    evictor: 'natural quench: probe only while empty',
    ledger: 'probeTries/probeAt (per-topic, max EMPTY_ROOT_PROBE_MAX, rate EMPTY_ROOT_PROBE_INTERVAL_MS — enforced at the trigger sweep)',
    rateBound: 'EMPTY_ROOT_PROBE_MAX tries, EMPTY_ROOT_PROBE_FANOUT targets',
  }),
  COHORT_REPLICATE: Object.freeze({
    mode: 'push', verb: 'REPLICATE',
    trigger: 'live root, every tick (keepalive) + eager on stamp/kill; full state on sig delta',
    summary: 'sig (count:hw:tombstones)', createsOnReceiver: 'backup',
    evictor: 'principal gone + re-homed + BACKUP_EVICT_MS (rootClaim.retireBackup)',
    ledger: 'sig/lastFullAt (delta gate) + replicas (cohort membership)',
    rateBound: 'REPLICATE_FULL_BUDGET full pushes per tick (round-robin cursor)',
  }),
  UNION_AT_ROOT: Object.freeze({
    mode: 'ingest', verb: 'REPLICATE',
    trigger: 'a REPLICATE arriving at a node that itself holds the ROOT claim',
    summary: 'none (full union)', createsOnReceiver: null,
    evictor: 'n/a — receiver keeps its claim; no backup bookkeeping (no usurpation)',
    ledger: null, rateBound: 'bounded time-sliced ingest queue (I-11)',
  }),
  HANDOFF: Object.freeze({
    mode: 'push', verb: 'HANDOFF',
    trigger: 'graceful leave: departing root pushes each rooted cache to its heir',
    summary: 'departure', createsOnReceiver: 'root (heir adopts the claim)',
    evictor: 'demote to a strictly-closer live root (rootClaim.handoffArrived); never back to the leaver (I-2)',
    ledger: 'handoffAcked (leaver-side ack set; HANDOFFACK)',
    rateBound: 'HANDOFF_TRIES rounds × HANDOFF_ACK_MS, heirs re-resolved per round (#340)',
  }),
  PUB_DURABLE: Object.freeze({
    mode: 'gate', verb: 'REPLICATE',
    trigger: 'a SELF-ROOTED stamp (publisher is the topic’s root) with a non-empty cohort',
    summary: 'dispatch of the eager cohort replicate', createsOnReceiver: 'backup',
    evictor: 'same as COHORT_REPLICATE',
    ledger: '_pendingPub (confirm deferred until ≥1 REPLICATE dispatched — #353: leave()’s evidence drain then holds an ephemeral publisher until its history has left the node)',
    rateBound: 'one gate per stamped publish',
  }),
});

export const syncEngineMethods = {
  // ── state assembly: ONE place a role's transferable state is serialized ──
  _syncSnapshot(role) {
    return {
      msgs: role.cache.map(c => ({ json: c.json, publishTs: c.publishTs, msgId: c.msgId, seq: c.seq })),
      dels: this._activeDels(role),
    };
  },
  _syncDelta(role, sinceHw) {
    return {
      msgs: role.cache.filter(c => c.publishTs > sinceHw)
                      .map(c => ({ json: c.json, publishTs: c.publishTs, msgId: c.msgId, seq: c.seq })),
      dels: this._activeDels(role),
    };
  },

  // ── PULL side: ask `target` to replay its stamped history up to me ──────
  // The per-pair quench ledger is consulted HERE (not at call sites): a
  // SPLIT_UNION pull is one-shot per (child, lw) and re-arms only when the
  // child's lw decreases. Returns true iff the pull was sent.
  // Returns true (sent) / false (quenched by the SPLIT_UNION ledger) — the
  // synchronous contract smoke_sync_engine pins. A caller that needs the
  // route's VERDICT uses _syncPullAwait below.
  _syncPull(targetBig, topicBig, policyName, opts = {}) {
    return this._syncPullAwait(targetBig, topicBig, policyName, opts) !== false;
  },
  // Same send; returns the ROUTE'S PROMISE (dual-root packet (a)) or false
  // when quenched. The promise resolves to the verdict routing already
  // produces ({consumed, …}, or undefined from a non-reporting adapter) and
  // never rejects (_route contains that). The empty-root probe awaits it so a
  // try that reached nobody is not counted as a try.
  _syncPullAwait(targetBig, topicBig, policyName, { sinceHw = 0, lw = null, role = null, probe = null, gen = null } = {}) {
    if (policyName === 'SPLIT_UNION') {
      const peerHex = lc(idHex(targetBig));
      const prev = role.sync.pulledLw.get(peerHex);
      if (!(prev === undefined || lw < prev)) return false;
      role.sync.pulledLw.set(peerHex, lw);
    }
    return this._emitPullUp(targetBig, { topicId: idHex(topicBig), sinceHw, parentId: idHex(this.nodeId), ...(typeof probe === 'string' ? { probe } : {}), ...(gen ? { gen } : {}) });   // probe: 3a, a role-less target NACKs; gen: the asking root's generation (obligation hand-over)
  },
  // THE ONE PULLUP EMISSION SITE and THE ONE REPLAYUP EMISSION SITE
  // (smoke_emission_sites pins each verb to one `_route` in this engine). The
  // merge machine (dual-root 4(d)) emits its corr-bearing pulls and frames
  // through these two, never through its own route call.
  _emitPullUp(targetBig, payload) {
    return this._route(targetBig, T.PULLUP, payload);
  },
  _emitReplayUp(targetBig, payload) {
    return this._route(targetBig, T.REPLAYUP, payload);
  },

  // Answer a PULLUP: replay my cache delta (and active tombstones) UP to the
  // asking parent. The only REPLAYUP emission site.
  _syncAnswerPull(payload) {
    const role = this.axonRoles.get(idBig(payload.topicId));
    if (!role) return;
    // A TOMBSTONE-ONLY role transfers its dels (dual-root packet 4(d)): the
    // old `!role.cache.length` return answered nothing for a role whose
    // whole state is deletions, and a puller then resurrected the killed body.
    if (!role.cache.length && !this._activeDels(role).length) return;
    const sinceHw = Number.isFinite(payload.sinceHw) ? payload.sinceHw : 0;
    // The hand-over ticket is taken BEFORE the answer's snapshot (revision 3; Aster bcd7513f case 2): the completion of
    // THIS answer may record a hand-over only if nothing spent or replaced the appointment while it was on its way.
    const ticket = this._handOverTicket(role);
    const { msgs, dels } = this._syncDelta(role, sinceHw);
    if ((msgs.length || dels.length) && isHexId(lc(payload.parentId))) {
      // 4.164.0: the answer is cut into frames under the wire ceiling, sent in
      // order, deletions first. The asker's ingest is a union per entry, so
      // several frames read as one did.
      const head = { topicId: idHex(role.topicId) };
      const room = this._wirePartRoom(head);
      const parts = packWireParts(msgs, dels, room, room);
      const to = idBig(payload.parentId);
      const sendFrom = (i) => {
        if (i >= parts.length) return;
        Promise.resolve(this._emitReplayUp(to, { ...head, msgs: parts[i].msgs, dels: parts[i].dels, ...(parts.length > 1 ? { part: i + 1, of: parts.length } : {}) }))
          .then((r) => { if (i + 1 >= parts.length && r && r.consumed) this._noteHandedOver(role, payload, ticket); if (i + 1 < parts.length && r && r.consumed) sendFrom(i + 1); else if (i + 1 < parts.length) this._log('info', 'replayup-parts-stopped', { topic: head.topicId.slice(0, 12), sent: i + 1, of: parts.length }); }, () => {});
      };
      sendFrom(0);
    }
  },
  /**
   * Bytes of entries one packed frame may carry beside its fixed fields. The
   * frame packs to the target; where the fixed fields alone are near the target
   * (a full subscriber list is about 28 KB) the entries still get 8 KiB, or what
   * the ceiling leaves, and never less than 1 KiB so a push always advances.
   */
  _wirePartRoom(fixed) {
    const f = utf8Bytes(JSON.stringify(fixed));
    return Math.max(WIRE_PACK_BODY - f, Math.min(8192, WIRE_BODY_MAX - f), 1024);
  },

  // ── PUSH side: move a role's full state to one peer ─────────────────────
  // The only REPLICATE / HANDOFF emission site. `full:false` sends an empty
  // KEEPALIVE (refreshes the backup's lastReplicaAt; empty ingest is a no-op).
  // RETURNS the dispatch promise (Q2/C4). Every caller here is free to ignore it
  // — HANDOFF and the repair-plane retries remain fire-and-forget — but the one
  // caller that writes a durability ledger (_replicateRole) must be able to see
  // whether the send actually went anywhere.
  _syncPush(targetBig, topicBig, role, policyName, { full = true, sinceHw = null, rd = null } = {}) {
    // 4.160.0 REPLICATE DELTA: with sinceHw the push carries only messages newer
    // than that stamp (plus the active tombstones, as a full push does). The
    // receiver's REPLICATE ingest is a union (_ingestStampedBatch), so a partial
    // push adds and never erases. The subscriber list and leases ride full pushes
    // only, as before.
    const delta = Number.isFinite(sinceHw);
    if (delta) full = false;
    const { msgs, dels } = delta ? this._syncDelta(role, sinceHw) : full ? this._syncSnapshot(role) : { msgs: [], dels: [] };
    const payload = { topicId: idHex(topicBig), from: idHex(this.nodeId), msgs, dels, ...(rd ? { rd } : {}) };
    const firstOnly = {};   // 4.164.0: what rides the FIRST part of a cut push and no other
    // SUBSCRIBER-LIST REPLICATION: on a FULL push, carry the root's direct
    // subscriber/children list so the backup can re-adopt them into its fanout on
    // promotion (collapses the post-migration orphan window). Only from a live root
    // (a backup has none to give), only on full pushes, size-bounded.
    if (full && this._replicateSubs && role.isRoot && role.subscribers && role.subscribers.size) {
      const subs = [];
      for (const [h, s] of role.subscribers) {
        subs.push({ id: h, since: (s && Number.isFinite(s.since)) ? s.since : 0, child: role.children?.has(h) ? 1 : 0 });
        if (subs.length >= 256) break;   // bound the payload
      }
      if (subs.length) firstOnly.subs = subs;
    }
    // METRICS-LEASE REPLICATION (#47): on a full push, carry the root's remaining
    // publish lease so a promoted backup keeps emitting metricTopic(T) snapshots across
    // the transition instead of going metrics-dark until a METRICSON renewal re-routes
    // to it — which a lingering dead-root can still swallow (#28). Sent as a DURATION,
    // not an absolute expiry: the backup re-bases it on its own clock, so a constant
    // offset between separated relays (M4/M1) cancels instead of arming a subscriber-
    // stale lease or refusing a live one (Vega, review of 3e8537f). ALWAYS present on a
    // full push (0 = no/lapsed lease) so a push that finds the lease gone CLEARS the
    // backup's inherited value rather than letting a last-seen expiry outlive demand.
    if (full && this._replicateSubs && role.isRoot) {
      firstOnly.metricsRemainingMs = role.metricsOn > this._now() ? (role.metricsOn - this._now()) : 0;
      // 6c: the standing lease rides the same full push, so a promoted backup keeps it.
      if (this._standingLease) firstOnly.standingRemainingMs = role.standingUntil > this._now() ? (role.standingUntil - this._now()) : 0;
    }
    // TOPIC LIFETIME (4.1, 4.4; armed only): a REPLICATE names the generation it
    // appoints to and carries its own issue stamp, so the receiver can drop a
    // grant delivered outside D + S and one under a LEFT record. A departing
    // non-root holder names its principal's generation, when it knows one.
    if (this._topicLifetime) {
      payload.issuedAt = this._now();
      if (role.isRoot) payload.gen = this._genOf(role);
      else if (role.standbyGen) payload.gen = { ...role.standbyGen };
    }
    // ── 4.164.0 THE CUT (David 2026-12-08: every node-to-node message under the
    // 64 KiB frame). A push used to leave as ONE frame holding the whole cache
    // and every live tombstone; the relay's WebRTC library refuses a send over
    // 262,144 bytes, so a large enough cache could not be replicated or handed
    // off at all. Now the entries are packed into parts under the ceiling.
    //   · Deletions first, bodies after, and the parts are sent IN ORDER, each
    //     after the one before it was consumed: a retraction is never applied
    //     after its body, and a receiver ingests each part inline.
    //   · The subscriber list and the two leases ride part 1 ONLY. The receiver
    //     reads an absent field as "leave what is installed" and an empty list or
    //     a zero as "clear", so a later part must not carry them.
    //   · The generation and the issue stamp ride every part: each is a grant.
    //   · A push that fits one part is byte-for-byte the frame it always was.
    //   · The result is the first part's failure, or the last part's answer with
    //     `retained` true only if EVERY part answered retained. A root credits a
    //     backup on that result exactly as it did on one frame's.
    const { msgs: _m, dels: _d, ...every } = payload;
    const firstFixed = { ...every, ...firstOnly };
    const parts = packWireParts(msgs, dels, this._wirePartRoom(firstFixed), this._wirePartRoom(every), undefined,
      Object.keys(firstOnly).length ? WIRE_BODY_MAX - utf8Bytes(JSON.stringify(firstFixed)) : Infinity);
    const n = parts.length;
    const handoff = policyName === 'HANDOFF';
    // A cut HANDOFF names its transfer and each part, and the heir echoes them:
    // the leaver holds the topic acked only when every part of THIS transfer was
    // acknowledged in full (_onHandoffAck). A one-part handoff is unchanged.
    let xfer = null;
    if (handoff) {
      const key = lc(payload.topicId);
      if (n > 1) {
        // WF-2 (Orion d44026ba): one entry per TRANSFER, not per topic. A retry
        // round starts a new transfer while the round before is still sending;
        // replacing its entry refused that round's last acks.
        xfer = Math.random().toString(16).slice(2, 14).padEnd(12, '0');
        const byTopic = (this._handoffXfer ??= new Map());
        let xs = byTopic.get(key);
        if (!(xs instanceof Map)) { xs = new Map(); byTopic.set(key, xs); }
        if (xs.size >= 8) xs.delete(xs.keys().next().value);
        xs.set(xfer, { of: n, got: new Set() });
      }
      else this._handoffXfer?.delete(key);
    }
    const frame = (i) => {
      const f = { ...every, ...(i === 0 ? firstOnly : {}), msgs: parts[i].msgs, dels: parts[i].dels };
      if (n > 1) {
        f.part = i + 1; f.of = n;
        if (xfer) f.xfer = xfer;
        // A delta's chain at the receiver steps since -> hw on part 1; the
        // later parts continue from hw (wireHandlers._replicaRetained).
        if (i > 0 && rd && rd.since !== null && rd.since !== undefined) f.rd = { since: rd.hw, hw: rd.hw };
      }
      return f;
    };
    const emit = (f) => (handoff ? this._route(targetBig, T.HANDOFF, f) : this._route(targetBig, T.REPLICATE, f));
    // WF-4 (Orion d44026ba): ONE cut full replicate at a time per (topic, target).
    // On a hot topic each write started another N-part loop to the same backup;
    // the loops interleaved. A full push that arrives while one is out is not
    // sent: it marks the running one dirty and its caller gets the answer of the
    // ONE rerun that follows, which snapshots the cache afresh.
    const coalesce = !handoff && full && n > 1;
    const pk = coalesce ? `${payload.topicId}|${idHex(targetBig)}` : null;
    if (coalesce) {
      const act = (this._pushActive ??= new Map());
      const a = act.get(pk);
      if (a) {
        a.dirty = true; a.opts = { full, sinceHw, rd };
        this._pushCoalesced = (this._pushCoalesced ?? 0) + 1;
        return new Promise((res) => a.waiters.push(res));
      }
      act.set(pk, { dirty: false, opts: null, waiters: [] });
    }
    const done = (r) => {
      if (!coalesce) return r;
      const a = this._pushActive.get(pk);
      this._pushActive.delete(pk);
      if (a && a.dirty) {
        const again = this.axonRoles.get(topicBig) === role
          ? Promise.resolve().then(() => this._syncPush(targetBig, topicBig, role, policyName, a.opts))
          : Promise.resolve(undefined);
        again.then((rr) => a.waiters.forEach((w) => w(rr)), () => a.waiters.forEach((w) => w(undefined)));
      }
      return r;
    };
    let first;
    try { first = emit(frame(0)); } catch (e) { done(undefined); throw e; }
    if (n === 1) return first;
    this._wireCut = (this._wireCut ?? 0) + 1;
    return Promise.resolve(first).then(async (r0) => {
      let r = r0, allRetained = !!(r0 && r0.retained === true);
      for (let i = 1; i < n; i++) {
        if (!(r && r.consumed)) { this._log('info', 'push-parts-stopped', { topic: payload.topicId.slice(0, 12), policy: policyName, sent: i, of: n }); return r; }
        r = await emit(frame(i));
        if (!(r && r.retained === true)) allRetained = false;
      }
      return (r && typeof r === 'object' && r.consumed && 'retained' in r) ? { ...r, retained: allRetained } : r;
    }).then(done, (e) => { done(undefined); throw e; });
  },

  // ── INGEST side: the ONE receiver composition ───────────────────────────
  // Tombstones first (a killed body in the same batch must be suppressed),
  // then the verified stamped ingest (B-4 re-verify, msgId dedup, fanout +
  // app delivery). Policy hooks:
  //   REPLAY_UP  — role must already exist (I asked for this history)
  //   HANDOFF    — adopt as root (heir), then departure rules + confirming ack
  //   REPLICATE  — at a root: UNION_AT_ROOT (keep claim, no backup
  //                bookkeeping); else: enter the BACKUP nature (rootClaim)
  async _syncIngest(payload, meta, policyName) {
    let topicBig; try { topicBig = idBig(payload.topicId); } catch { return; }

    if (policyName === 'HANDOFF') {
      // ADMISSION (v4.46.0). A handoff is PUSHED at us — we did not choose it,
      // and an alternative demonstrably exists (the leaver picks its heir from a
      // candidate list and retries). So this is where refusal has real teeth.
      //
      // Refusing here is only SAFE because 4.45.0 (#402) made the ack honest:
      // before that, a refusal and a successful adoption were indistinguishable
      // on the wire, so the leaver would mark the topic acked, skip retry and
      // cohort spray, and depart — dropping the last copy. We now hold no role
      // and send no ack, so the leaver's unacked path re-homes the topic.
      let role = this.axonRoles.get(topicBig);
      // A WHOLE transfer at a GATED heir is refused before anything is applied
      // (dual-root packet 4(d)): no del, no body, NO HANDOFFACK — the silence
      // the leaver already understands (it retries another heir and cohort-
      // sprays). A short ack would be wrong: held = sent = 0 on a tombstone-
      // only transfer reads as success at the leaver.
      if (role?.merge?.gate) {
        this._log('warn', 'handoff-refused-gated', { topic: String(payload.topicId).slice(0, 12), from: typeof payload.from === 'string' ? payload.from.slice(0, 12) : null, corr: role.merge.gate.corr.slice(0, 8) });
        return;
      }
      if (!role && !this.admitPushedRole(topicBig)) return;   // refuse: stay silent, leaver retries
      if (!role) role = this._becomeRoot(topicBig, 'handoff-heir');
      if (!role) return;                 // hard refusal (bridge) — no role, no ack, leaver re-homes
      const cut = this._cutCapture(role);                      // THE CUT: before the first await (dual-root 4(d))
      const delsOk = await this._applyDels(role, topicBig, payload.dels, cut);
      const tally = delsOk ? await this._ingestStampedBatch(role, payload.msgs, cut)
                           : { sent: Array.isArray(payload.msgs) ? payload.msgs.length : 0, held: 0, rejected: Array.isArray(payload.msgs) ? payload.msgs.length : 0, refused: true };
      if (tally.refused) {
        // Refused at the cut mid-transfer: the whole transfer is refused, NO
        // HANDOFFACK (the leaver retries elsewhere), nothing further applied.
        this._log('warn', 'handoff-refused-cut', { topic: String(payload.topicId).slice(0, 12), from: typeof payload.from === 'string' ? payload.from.slice(0, 12) : null, sent: tally.sent, held: tally.held });
        return;
      }
      // Departure rules — purge the leaver's ghost beacon, never defer back to
      // the leaver, yield only to a strictly-closer live root (rootClaim).
      const leaver = typeof payload.from === 'string' ? lc(payload.from) : null;
      this._rootClaim.handoffArrived(topicBig, leaver);
      // Confirm receipt, HONESTLY (#402): the ack carries what we actually hold.
      // A leaver on >=4.45.0 treats held < sent as NOT acked and keeps retrying /
      // cohort-spraying. Older leavers ignore the extra fields and behave as
      // before, so this is wire-compatible in a mixed fleet.
      if (leaver && isHexId(leaver)) {
        try {
          this._route(idBig(leaver), T.HANDOFFACK,
            { topicId: payload.topicId, held: tally.held, sent: tally.sent,
              // 4.164.0: a part of a cut handoff is acknowledged AS that part.
              ...(typeof payload.xfer === 'string' && Number.isInteger(payload.part) ? { xfer: payload.xfer, part: payload.part, of: payload.of } : {}) });
        } catch { /* best-effort */ }
      }
      // RECORD, not diagnostic (dual-root packet Part 5.1, axona-docs 14a6bd8):
      // this line is the only record a host keeps of a handoff landing. At
      // debug it was absent from every relay log on six hosts when eleven
      // #council entries arrived at the Windows relay on 2026-10-17 03:04Z,
      // and the carrier of that merge stayed a hypothesis. Info, always; the
      // leaver is named by prefix so the carrier can be matched to its leave.
      this._log(tally.rejected ? 'warn' : 'info', 'handoff-ingested',
        { topic: String(payload.topicId).slice(0, 12), from: leaver ? leaver.slice(0, 12) : null, policy: 'HANDOFF',
          sent: tally.sent, held: tally.held, rejected: tally.rejected, dels: Array.isArray(payload.dels) ? payload.dels.length : 0,
          acked: !!(leaver && isHexId(leaver)) });
      return;
    }

    if (policyName === 'REPLICATE') {
      const mine = this.axonRoles.get(topicBig);
      if (mine?.isRoot) {
        // UNION_AT_ROOT — the cohort anti-entropy contract: co-hosting roots
        // converge to the union of cache+tombstones. We keep our claim.
        const cut = this._cutCapture(mine);
        if (await this._applyDels(mine, topicBig, payload.dels, cut)) {
          const tally = await this._ingestStampedBatch(mine, payload.msgs, cut);
          // 4.174.0 (Orion 34331633): the same verified-superseded record as the
          // backup path below, so a co-hosting root's answer counts them too.
          if (tally?.superseded?.length) (this._replicaSuperseded ??= new WeakMap()).set(payload, new Map(tally.superseded.map((x) => [x.msgId, x.publishTs])));
        }
        return;
      }
      if (!this._rootReplicas) return;                  // backup duty disabled on this node
      if (this._neverRoot) return;                      // RI-2: a bridge never holds a backup
      if (this._regionIneligible(topicBig)) { this._regionRefuse('backup', topicBig); return; }   // REGION ROLES
      let from = null;
      if (payload.from && isHexId(lc(payload.from))) from = lc(payload.from);
      else if (meta?.fromId != null) { try { from = lc(idHex(idBig(meta.fromId))); } catch { /* */ } }
      let role = this.axonRoles.get(topicBig);
      // TOPIC LIFETIME — THE GRANT RULE (4.1, 4.2, 4.4; armed only). A REPLICATE
      // is an appointment or a renewal only if: it names a generation not under a
      // LEFT record here, and its apparent age is within D + S. A frame naming no
      // generation (an older kernel) is an appointment only from this node's
      // CURRENT principal and never creates a role from nothing, so a mixed fleet
      // retains more, never less. Refused grants are counted and logged; nothing
      // is applied.
      let gen = null;
      if (this._topicLifetime) {
        const now = this._now();
        const topic = String(payload.topicId).slice(0, 12);
        gen = this._genValid(payload.gen) ? this._genNorm(payload.gen) : null;
        if (!gen) {
          if (!role || role.backupOf === null || role.backupOf !== from) {
            this._grantsRefused++;
            this._log('info', 'grant-refused', { topic, why: 'legacy-not-principal', from: from ? from.slice(0, 10) : null });
            return;
          }
        } else if (this._leftRefuses(topicBig, gen)) {
          this._grantsRefused++;
          this._log('info', 'grant-refused', { topic, why: 'left-record', gen: gen.root.slice(0, 10), epoch: gen.epoch });
          return;
        } else if (!(gen.epoch >= 1)) {
          // 4.130.0 (Orion SCW-1, cca38450): every root incarnation mints
          // epoch >= 1 (rootClaim._set / become); a grant naming epoch 0 or no
          // epoch is malformed. Admitted, it would turn off claimWins' epoch
          // order on this backup: a closer epoch-0 grant usurps a higher-epoch
          // principal and locks it out for the lease, and three roots can
          // cycle. Checked here, not in _genValid, so the current principal's
          // malformed grant is not read as a legacy renewal either.
          this._grantsRefused++;
          this._log('info', 'grant-refused', { topic, why: 'invalid-epoch', gen: gen.root.slice(0, 10), epoch: gen.epoch });
          return;
        } else if (!Number.isFinite(payload.issuedAt)) {
          // A gen-bearing grant with NO issue stamp cannot be aged and is not a
          // legacy renewal either (Aster c5adedec TL-B03): refused, created or renewed.
          this._grantsRefused++;
          this._log('info', 'grant-refused', { topic, why: 'no-stamp', gen: gen.root.slice(0, 10) });
          return;
        } else if (this._grantFresh(payload, now) === false) {
          this._grantsRefused++;
          this._log('info', 'grant-refused', { topic, why: 'stale', ageMs: now - payload.issuedAt, gen: gen.root.slice(0, 10) });
          return;
        } else if (role && role.standbyGen && role.standbyGen.root === gen.root && gen.epoch < (role.standbyGen.epoch | 0)) {
          // FORWARD ONLY, as for deliveries (Aster 0cfdd82d TL-B10): a still-fresh
          // grant naming an OLDER epoch of the same root does not roll the
          // appointment back; freshness is not generation currency.
          this._grantsRefused++;
          this._log('info', 'grant-refused', { topic, why: 'obsolete-generation', gen: gen.root.slice(0, 10), epoch: gen.epoch, have: role.standbyGen.epoch | 0 });
          return;
        } else if (role && role.standbyGen && role.standbyGen.root !== gen.root && Number.isFinite(role.standbyIssuedAt) && payload.issuedAt + APPOINTMENT_SKEW_MS < role.standbyIssuedAt) {
          // A DIFFERENT root's grant issued more than S before the current
          // appointment is an old sender's delayed grant, not a new principal.
          // Within S the two senders' clocks cannot order them and the grant
          // re-principals as today (stated in the packet).
          this._grantsRefused++;
          this._log('info', 'grant-refused', { topic, why: 'obsolete-grant', gen: gen.root.slice(0, 10), issuedAt: payload.issuedAt, have: role.standbyIssuedAt });
          return;
        } else if (role && role.backupOf !== null && role.standbyGen && role.standbyGen.root !== gen.root
                   && now - (role.lastReplicaAt || 0) < STANDBY_LEASE_MS
                   && !RootClaim.claimWins(topicBig, { id: gen.root, epoch: gen.epoch }, { id: role.standbyGen.root, epoch: role.standbyGen.epoch }, !!this._regionRoles)) {
          // 4.130.0 (Orion SYNC-STANDBY-CLAIMWINS, 1f81ed10): while the current
          // appointment's lease is live, a DIFFERENT root re-principals this
          // backup only if it outranks the current principal. Two live roots
          // both pass the skew rule above on every tick, and the backup used
          // to flip to whichever sent last (2026-11-04: 7,356 flips on one
          // relay). Once the lease lapses, any surviving root may appoint it.
          this._grantsRefused++;
          this._log('info', 'grant-refused', { topic, why: 'outranked', gen: gen.root.slice(0, 10), epoch: gen.epoch, have: role.standbyGen.root.slice(0, 10), haveEpoch: role.standbyGen.epoch | 0 });
          return;
        }
      }
      if (!role) { role = makeRole(topicBig, false, this._now()); this.axonRoles.set(topicBig, role); }
      this._rootClaim.becomeBackup(topicBig, role, from, gen, this._topicLifetime && Number.isFinite(payload.issuedAt) ? payload.issuedAt : null);   // nature transition (I-10)
      const cut = this._cutCapture(role);
      const ownerGen = this._topicLifetime ? (gen || role.standbyGen || null) : null;
      if (await this._applyDels(role, topicBig, payload.dels, cut, ownerGen ? { root: ownerGen.root, epoch: ownerGen.epoch, duty: 'backup' } : null)) {
        const tally = await this._ingestStampedBatch(role, payload.msgs, cut);
        // 4.174.0 (Orion 2febed42 C, Aster eefe84db): the bodies THIS push carried that
        // ingest VERIFIED and found superseded on a latest-only role, keyed to this
        // payload object, so _replicaRetained can count them and nothing else.
        if (tally?.superseded?.length) (this._replicaSuperseded ??= new WeakMap()).set(payload, new Map(tally.superseded.map((x) => [x.msgId, x.publishTs])));
      }   // the grant's deletions belong to the appointment's generation (X1)
      // SUBSCRIBER-LIST REPLICATION: stash the principal's subscriber list so a
      // promoted backup can re-adopt them into its fanout + replay (rootClaim._set).
      // STORED, not applied — a backup serves nobody until it becomes root.
      if (this._replicateSubs && Array.isArray(payload.subs)) {
        const selfHex = lc(idHex(this.nodeId));
        const inh = new Map();
        for (const e of payload.subs) {
          if (!e || typeof e.id !== 'string' || !isHexId(lc(e.id))) continue;
          const h = lc(e.id);
          if (h === selfHex) continue;                       // never seed self
          inh.set(h, { since: Number.isFinite(e.since) ? e.since : 0, child: !!e.child });
        }
        role._inheritedSubs = inh.size ? inh : null;
      }
      // METRICS-LEASE REPLICATION (#47): re-base the principal's remaining lease onto
      // THIS node's clock and store it for promotion (rootClaim._set). Present ⟺ full
      // push (0 = principal's lease lapsed → CLEAR, so a stale expiry can't outlive
      // demand — Vega/Aster release condition). Clamped to METRICS_LEASE_MS so a bad
      // remaining can never arm a longer-than-legal lease (Aster guard 1). Receiver-now
      // + remaining adds at most handoff transit, bounded by latency not clock offset —
      // soft-state tolerance, not exact expiry preservation. Never acted on as a backup.
      if (this._standingLease && Number.isFinite(payload.standingRemainingMs)) {
        const rs = Math.min(Math.max(0, payload.standingRemainingMs), STANDING_LEASE_MAX_MS);
        role._inheritedStandingUntil = rs > 0 ? (this._now() + rs) : 0;   // 6c: adopted on promotion (rootClaim._set)
      }
      if (this._replicateSubs && Number.isFinite(payload.metricsRemainingMs)) {
        const rem = Math.min(Math.max(0, payload.metricsRemainingMs), METRICS_LEASE_MS);
        role._inheritedMetricsOn = rem > 0 ? (this._now() + rem) : 0;
      }
      return;
    }

    // REPLAY_UP — stamped history I asked for; only meaningful if the role lives.
    const role = this.axonRoles.get(topicBig);
    if (!role) return;
    const cut = this._cutCapture(role);                      // THE CUT: before the first await (dual-root 4(d))
    if (await this._applyDels(role, topicBig, payload.dels, cut)) await this._ingestStampedBatch(role, payload.msgs, cut);
  },
};

export default syncEngineMethods;
