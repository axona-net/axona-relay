// =============================================================================
// healthdump.js — build the `health-dump` payload from peer.health().
//
// WHY THIS IS ITS OWN MODULE. This logic used to live inside the SIGUSR1
// handler in src/index.js, where nothing could reach it: importing the relay's
// entry point starts a relay. So it shipped once emitting `roles:0 seated:[]`
// unconditionally — it read `h.roles` and `r.topicId` when the contract is
// `h.axonRoles` and `r.topic` — and that empty output was then misread as "the
// relay just restarted" rather than as a broken reader. Vega caught it.
//
// A pure function over the health object can be tested against real and
// degraded shapes, which is what fence_health_dump_capacity.mjs does.
//
// THE CONTRACT, verified at AxonaPeer.js:3246-3258 and AxonaManager.js:712-723:
//   health() -> { synaptomeSize, peers[], subscriptions, axonRoles[], admission, … }
//   axonRoles[i] -> { topic, isRoot, nature, holder, subscribers,
//                     children:<count>, cacheSize, lastReplicaAt,
//                     lastReplicaAgeMs, backupOf }   <- widened in kernel 4.100.0
//                     (backupOf from 4.176.0); the
//   four-field shape is what older kernels return and still reads fine.
//   admission    -> { roles, maxRoles, seated, saturated, …, capacity }
//   capacity     -> { servicePressure, helloPressure, tickLagMaxMs, … }
// Nothing here assumes any of it is present. Absence prints null; it never
// throws, because this runs inside a signal handler on a production relay.
// =============================================================================

/**
 * @param {any} h  the object returned by peer.health()
 * @returns {object} the health-dump payload
 */
export function buildHealthDump(h, extra = null) {
  const roles = Array.isArray(h?.axonRoles) ? h.axonRoles : [];
  // THE COUNTERS (0.161.0; David 2026-10-16 "Build relay 0.161.0 with the
  // counters"). The kernel's health() carries the degree report but not the
  // channel ledger's stats or the mesh's attempt counters, which live on the
  // transport. The caller reads them there and hands them in; absent (an
  // older transport, a throw) they print null and nothing else changes.
  //   ledger: channel_ledger stats() — bounds (enforce), pools, byClass
  //           {M,I,none}.{charged,reserved}, reservations, reclassPending,
  //           refusedM/I, wouldRefuseM/I, refusedIn/Out, reclassDeferred/Applied,
  //           allocUnreserved, byState, oldestClosingMs …
  //   meshAttempts: mesh degreeStats().attempts — stale, missing, replaced,
  //           ignoredOnOpen, shed, rejectSent, rejectRecv, rejectStale
  const ledger = (extra && typeof extra.ledger === 'object') ? extra.ledger : null;
  const meshAttempts = (extra && extra.mesh && typeof extra.mesh === 'object' && extra.mesh.attempts && typeof extra.mesh.attempts === 'object') ? extra.mesh.attempts : null;

  // CAPACITY — the reason a starved relay reads as healthy without it.
  //
  // 2026-09-09, diagnosing #36: three prod droplets each run SIX relays on ONE
  // core at load 15-19 (node CPU 91-96% of that core). One relay shed peers
  // 74 -> 19 in 25 minutes on `pc-closed` evictions — 49 in 30 minutes against
  // 1-6 for its siblings on the same box — and was the only node in the fleet
  // emitting replicate-all-failed. Starvation had to be inferred from `ps` and
  // load average, while the kernel had been MEASURING it since 4.47.0 and this
  // dump was discarding the measurement.
  //
  //   helloPressure   = rolling tick lag / HELLO_DEADLINE_MS (5s)
  //                     "fraction of the way to being kicked off the bridge"
  //   servicePressure = worst obligation age / that obligation's OWN deadline
  //                     "fraction of the way to silently rotting a role"
  //
  // At 1.0 the thing has already happened. Both are OBSERVED wall-clock ratios,
  // never functions of the role count — which is precisely why 4.47.0 replaced
  // `axonRoles.size >= MAX_ROLES` with them.
  //
  // Read SEPARATELY from roles: an older kernel exposes no admission.capacity,
  // and a reader that throws there would lose the role data as well.
  const cap = h?.admission?.capacity ?? null;

  // 0.208.0: the bridge return's counters (kernel 4.163.0 bridgeReturnStatus()),
  // handed in by the caller; null on an older kernel or when it is off.
  const br = (extra && extra.bridgeReturn && typeof extra.bridgeReturn === 'object') ? extra.bridgeReturn : null;
  const bridgeReturn = br ? {
    armed: br.armed === true, running: br.running === true, fillCap: br.fillCap ?? null, periodMs: br.periodMs ?? null,
    sessions: br.stats?.sessions ?? null, skippedOverlap: br.stats?.skippedOverlap ?? null,
    outcomes: br.stats?.outcomes ?? null, cooling: Array.isArray(br.plan?.cooling) ? br.plan.cooling.length : null,
    // 0.211.0 (kernel 4.166.0): the standing bridge. null on an older kernel.
    keepOneIn: br.keepOneIn ?? null, standing: br.standing ?? null,
    // 0.216.0 (kernel 4.171.0): the early return after a lost bridge. null on an older kernel or when it is off.
    early: br.early && typeof br.early === 'object' ? {
      pending: br.early.pending === true, lost: br.early.lost ?? 0, scheduled: br.early.scheduled ?? 0, ran: br.early.ran ?? 0,
      coalesced: br.early.coalesced ?? 0, cooledDown: br.early.cooledDown ?? 0, regularSooner: br.early.regularSooner ?? 0,
    } : null,
  } : null;

  return {
    bridgeReturn,
    peers: Array.isArray(h?.peers) ? h.peers.length : (h?.synaptomeSize ?? null),
    synaptome: h?.synaptomeSize ?? null,
    // TWO POOLS (0.159.0): the kernel's degree report — armed, profile, M, I,
    // usable, promotion counters — carried whole; null on a kernel without it.
    degree: h?.degree ?? null,
    ledger,          // 0.161.0: the channel ledger's counters, or null
    meshAttempts,    // 0.161.0: the mesh's attempt/reject counters, or null
    subscriptions: h?.subscriptions ?? null,   // this node's OWN subs — NOT seated downstream
    roles: roles.length,
    // false = the kernel could not READ its roles, which is not the same fact
    // as holding none. null = a kernel too old to say (Aster, 655).
    rolesComplete: typeof h?.axonRolesComplete === 'boolean' ? h.axonRolesComplete : null,
    rooted: roles.filter((r) => r.isRoot).length,
    // Admission verdict, then the two pressures that decide it.
    saturated:       h?.admission?.saturated ?? null,
    helloPressure:   cap?.helloPressure ?? null,
    servicePressure: cap?.servicePressure ?? null,
    tickLagMaxMs:    cap?.tickLagMaxMs ?? null,   // rolling window — what pressure reads
    tickLagPeakMs:   cap?.tickLagPeakMs ?? null,  // all-time; DIAGNOSIS ONLY, drives nothing
    tickDurMs:       cap?.tickDurMs ?? null,
    tickStalls:      cap?.tickStalls ?? null,     // ticks whose lag exceeded the hello deadline
    worstObligation: cap?.worstObligation ?? null,
    overdueFrac:     cap?.overdueFrac ?? null,
    // EMIT-SIDE LOOKAHEAD (kernel 4.81.0). The receive-side census showed
    // lookahead_probe is 83% of all inbound mesh frames; this says whether the
    // fan-out that produces it earns its traffic. It cannot be read from a
    // browser — a browser is a leaf and emits zero probes — so a relay is the
    // only place the answer exists.
    //
    // Emitted as a nested object rather than flattened: the fields are only
    // meaningful together (a rate without its denominator is not a rate), and
    // logctx.js renders a structured ctx whole.
    lookahead:       h?.lookahead ?? null,
    // PER-ROLE ROW. subs/nature/replicaAgeMs arrived with kernel 4.100.0, which
    // stopped health() re-narrowing inspectRoles() to four fields. On an older
    // kernel they are absent and print null — the shape does not change, so a
    // reader never has to branch on kernel version.
    //
    // subs is why this matters: without it a relay could not answer "do I hold
    // a role with no subscribers and no messages", and relays serve no /diag,
    // so that question was answerable on the two bridges and nowhere else.
    //
    // READ THESE THREE TOGETHER OR NOT AT ALL. subs=0 and cache=0 on a BACKUP
    // is the ordinary shape of a healthy standby — the subscribers and the
    // messages live at the principal. replicaAgeMs says when this observer last
    // recorded a replica; it is activity evidence and NOT proof the principal
    // still exists, nor that the topic is non-empty anywhere (Aster, 650).
    // NOTHING HERE ESTABLISHES GLOBAL ABSENCE. Several nodes each reporting
    // "nothing here" is several local facts, never one mesh-wide fact.
    seated: roles.map((r) => ({
      // FULL ID, NOT A 12-HEX PREFIX (Aster, council 655). This used to
      // slice(0,12) for readability, and that was fine while the dump was read
      // by a human looking at one node. It is not fine as inventory: a union of
      // prefixes across nodes is a distinct-PREFIX count, and anyone computing
      // a topic census from it is counting something subtly different from
      // topics. I did exactly that and reported 250 before Aster caught it.
      topic: String(r.topic ?? ''),
      isRoot: !!r.isRoot,
      nature: r.nature ?? null,
      subs: typeof r.subscribers === 'number' ? r.subscribers : null,
      kids: typeof r.children === 'number' ? r.children : null,
      cache: r.cacheSize ?? null,
      replicaAgeMs: r.lastReplicaAgeMs ?? null,
      // kernel 4.176.0: the full id of the node a BACKUP role last took a replica
      // from; null for any other role, and null on an older kernel, which does
      // not report it. It lets an operator name a root that sits on no relay and
      // no bridge from the relays that back it up (2026-12-21, the bridge
      // directory). The dump goes to this host's own log and nowhere else.
      backupOf: typeof r.backupOf === 'string' ? r.backupOf : null,
    })),
  };
}
