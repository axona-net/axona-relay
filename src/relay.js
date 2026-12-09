// relay.js — assemble a full Axona mesh peer that behaves as a relay/supernode.
//
// This is the SAME stack a browser peer runs (webTransport + NeuronNode +
// AxonaDomain + AxonaPeer); the only difference is it runs in Node with the
// node-datachannel RTCPeerConnection polyfill. As a relay it:
//   • forms authenticated WebRTC DataChannels with every other peer,
//   • participates in DHT routing (lookups forward through it),
//   • acts as a pub/sub ROOT AXON for topics it is K-closest to
//     (caches + fans out + replays — no app subscription required), and
//   • relays WebRTC signaling for other peers (meshRelay capability),
//     which is what lets two peers connect with no bridge in the path.
//
// It does NOT run a public WS server, mint TURN, or gate admission — those
// are bridge-only roles.

import { AxonaPeer, AxonaDomain, NeuronNode,
         regionName, resolveRegion, regionCenter, POPULATED_REGIONS }
  from '../vendor/axona-protocol/src/index.js';
import { webTransport }
  from '../vendor/axona-protocol/src/transport/web/index.js';
import { KERNEL_VERSION }
  from '../vendor/axona-protocol/src/transport/handshake.js';
import { WebSocketImpl } from './polyfill.js';

export { KERNEL_VERSION, regionName, resolveRegion, regionCenter, POPULATED_REGIONS };

/**
 * Resolve a region token (name like "eagle" or code like "0x89") to the
 * structured-topic region descriptor used by the v0.3 pub/sub API.
 *
 * v0.3 replaces the old "synthetic publisher = <s2-prefix>‖0^256" anchor with
 * a region NAME carried in the topic descriptor ({ region, name }). The topic
 * id's region byte is derived from this name, so a relay/CLI that opens
 * { region: 'eagle', name: 'foo' } lands in the SAME keyspace as any app that
 * does the same — preserving the old region→keyspace mapping with no synthetic
 * publisher.
 *
 * @param {string} token  region name or code
 * @returns {{ code:number, name:string, center:{lat,lng} } | null}  null if unknown
 */
export function regionDescriptor(token = 'eagle') {
  const code = resolveRegion(token);
  if (code == null) return null;
  return { code, name: regionName(code), center: regionCenter(code) };
}

/**
 * Build (but do not start) the relay peer.
 *
 * @param {object}   opts
 * @param {string}   opts.bridgeUrl   wss:// bridge for bootstrap + signaling
 * @param {object}   opts.identity    ephemeral transport Identity, minted fresh
 *                                    every process start and never persisted (I-ID)
 * @param {{lat:number,lng:number}} opts.region
 * @param {(level:string, event:string, ctx?:object)=>void} [opts.onLog]
 * @param {boolean} [opts.frameRegistry] REF-1.1 M1 canary: arm the four
 *   per-boundary frame-contract registries in SHADOW (observe-only). DEFAULT
 *   OFF. When unset here it falls back to env AXONA_FRAME_REGISTRY==='1', so the
 *   fleet stays inert unless a canary slot opts in. This is CONSTRUCTION-side
 *   arming only; traces still emit only when the runtime gate AXONA_REGISTRY_SHADOW
 *   is also on (kernel shadowEnabled()). Both default-off ⇒ two-part arming.
 */
// ── armed-canary arming (proposal: axona-docs Axona-Armed-Canary-Proposal;
//    hardened per Vega b8a1164d + Aster f9b7bd31) ─────────────────────────
// Three exported, PURE, unit-testable pieces (Aster condition 3: an automated
// test must prove the env flags reach the peer):
//   armingFromEnv(env)        env → the exact constructor options (the
//                             proposal's constants table, verbatim)
//   assertArmingSupported()   vendored-kernel floor: ANY arming env below
//                             4.67 throws — a pre-4.65 kernel already
//                             understands synaptomeMaintain, so that flag
//                             alone against an old vendor is the 2026-06-29
//                             storm with no guard (fail closed, at launch)
//   assertArmingCoherent()    Hold-and-Fill row 12: RELAY_SYNAPTOME_MAINTAIN
//                             without RELAY_ATTEMPT_GUARD and
//                             RELAY_ADMISSION_GATE throws (maintenance is
//                             armed only with the guard and the gate)
//   assertArmedModules()      post-construction, PRE-JOIN proof that every
//                             requested module actually LANDED on the peer
//                             (a version string is a claim; the peer's own
//                             state is the fact) — returns the effective
//                             constants for the armed-modules log line
export const ARM_ENVS = ['RELAY_SYNAPTOME_MAINTAIN', 'RELAY_ADMISSION_GATE', 'RELAY_ATTEMPT_GUARD', 'RELAY_PRESENCE'];

export function armingFromEnv(env = process.env) {
  const armedEnvs = ARM_ENVS.filter((e) => env[e] === '1');
  // kNear (the XOR-nearest successor quota for last-mile descent) is env-tunable
  // for the density sweep (David 2026-08-30). Default 5 = byte-identical to before.
  // Clamped to [1,64] so a typo cannot request an unbounded successor set.
  const kNearOf = (raw, dflt) => { const n = Number.parseInt(raw, 10); return Number.isInteger(n) ? Math.min(64, Math.max(1, n)) : dflt; };
  const maintainKNear = kNearOf(env.RELAY_SYNAPTOME_KNEAR, 5);
  return {
    armedEnvs,
    armMaintain: env.RELAY_SYNAPTOME_MAINTAIN === '1'
      ? { kNear: maintainKNear, intervalMs: 15000, maxPerTick: 3 } : null,
    // Perimeter v0.3 §2 (relay 0.156.0): ONE K. The gate's kNear is the same
    // RELAY_SYNAPTOME_KNEAR the maintenance and the fill read; until 0.155.0
    // the gate was hard-coded at 5 while the env could set the fill to 10, and
    // the kernel (4.112.0) now refuses that pair at construction.
    armGate: env.RELAY_ADMISSION_GATE === '1'
      ? { kNear: maintainKNear, sparseFloor: 2, kJoin: 2, laneCooldownMs: 5000, laneWindowMs: 300000 } : null,
    armGuard: env.RELAY_ATTEMPT_GUARD === '1'
      ? { maxAttempts: 4, baseMs: 30000, factor: 2, refillWindowMs: 60000,
          deficitBaseMs: 30000, deficitFactor: 2 } : null,
    armPresence: env.RELAY_PRESENCE === '1'
      ? { announceOnStart: true, relayRateMs: 30000 } : null,
  };
}

/**
 * TWO POOLS (relay 0.159.0; kernel 4.114.0 pool_profile.js; David 2026-10-15
 * "Let's arm the full mesh"). RELAY_MESH_POOLS carries the profile the relay
 * hands the kernel as `meshPools`, written as `M=50,I=50,H=100` with optional
 * `pPending=`, `cInbound=`, `serveFloor=`, `promoteMs=`, `hostBudget=`,
 * `doorSockets=`. Absent or empty → null: NOT ARMED, byte-identical to a relay
 * without the variable. Malformed → refused at start (a relay that cannot
 * read its own profile must not join the network guessing one). Feasibility
 * (M + I ≤ H and the rest) is the kernel's makePoolProfile, which throws
 * inside webTransport. Enforcement is NOT here: the ledger's `enforce` stays
 * false, so an armed relay counts would-be refusals by class and refuses nothing.
 */
export function poolsFromEnv(env = process.env) {
  const raw = env.RELAY_MESH_POOLS;
  if (raw === undefined || raw === null || String(raw).trim() === '') return null;
  const out = {};
  for (const part of String(raw).split(',')) {
    const m = /^\s*([A-Za-z]+)\s*=\s*(-?\d+)\s*$/.exec(part);
    if (!m) throw new Error(`arming refused: RELAY_MESH_POOLS ${JSON.stringify(raw)} is not a comma list of NAME=integer (got ${JSON.stringify(part)})`);
    const key = m[1];
    if (!['M', 'I', 'H', 'pPending', 'cInbound', 'serveFloor', 'promoteMs', 'hostBudget', 'doorSockets'].includes(key)) {
      throw new Error(`arming refused: RELAY_MESH_POOLS names ${JSON.stringify(key)}, which the profile does not have`);
    }
    out[key] = Number.parseInt(m[2], 10);
  }
  if (out.M === undefined || out.I === undefined) throw new Error(`arming refused: RELAY_MESH_POOLS ${JSON.stringify(raw)} must name M and I`);
  return out;
}

/**
 * ENFORCEMENT (relay 0.160.0; David 2026-10-15 "Release and turn on
 * enforcement"). RELAY_LEDGER_ENFORCE=1 hands the kernel `meshLedger:
 * { enforce: true }`: the channel ledger's bounds — with the pools armed,
 * M / I / H and the pPending / cInbound rows — REFUSE instead of counting.
 * Anything else → null: the kernel's default, enforce false. Independent of
 * RELAY_MESH_POOLS by design: enforcement without a profile enforces the
 * ledger's legacy direction rows (cPhys 66 / cInbound 4 / pPending 8).
 */
/** Mesh events a host must be able to read without a debug log: refusals, rejects, sheds, deferred transfers. */
export const MESH_INFO_EVENTS = new Set([
  'offer-refused', 'initiate-refused', 'offer-shed', 'offer-rejected', 'retry-refused',
  'reserve-refused', 'alloc-refused', 'alloc-unreserved-refused', 'attach-unreserved-refused',
  'reclass-refused', 'reclass-deferred', 'reclass-applied', 'reclass-deferred-refused',
  'mesh-degree-retire', 'mesh-make-room-retire',
  // 0.208.0: the bridge return's session, one start and one end per return.
  // None of these names matches the relay's INTERESTING pattern.
  'return-session-start', 'return-session-end', 'return-session-dial', 'return-session-no-reserved-handle',
  'frame-over-ceiling',   // 0.214.0 / kernel 4.169.0: a frame sent over the 64 KiB wire ceiling, by kind, at most once a minute each
  'return-socket-error', 'return-socket-create-failed', 'return-client-hello-failed',
]);

/**
 * THE PERIODIC BRIDGE RETURN (0.208.0, kernel 4.163.0; axona-docs
 * Bridge-Return v0.4). A relay goes back to a bridge every period, whatever
 * its peer count, and tries one name from that bridge's sample. ON BY DEFAULT
 * (David's rule of 2026-12-03): with no setting a relay returns to the bridge
 * it entered through, which is how a restarted bridge is found again.
 *
 *   RELAY_BRIDGE_RETURN=0            off
 *   RELAY_BRIDGE_RETURN_SEEDS=a,b    ws(s) addresses of OTHER bridges the timer
 *                                    may dial. This is what joins two halves
 *                                    that entered through different bridges.
 *                                    Seeds only: no directory entry is dialled
 *                                    (David 2026-12-07, the first run).
 *   RELAY_BRIDGE_RETURN_PERIOD_MS=n  the period (default 20 min; floor 10 s)
 *
 * A seed that is not a ws(s) address REFUSES TO START: a typo must not become
 * a relay that silently never returns. Returns the peer option, or null.
 */
export function bridgeReturnFromEnv(env = process.env, bridgeUrl = null) {
  if (env.RELAY_BRIDGE_RETURN === '0') return null;
  const raw = typeof env.RELAY_BRIDGE_RETURN_SEEDS === 'string' ? env.RELAY_BRIDGE_RETURN_SEEDS : '';
  const seeds = raw.split(',').map((s) => s.trim()).filter((s) => s.length > 0);
  for (const s of seeds) {
    if (!/^wss?:\/\/[^\s]+$/.test(s)) throw new Error(`RELAY_BRIDGE_RETURN_SEEDS: not a ws:// or wss:// address: ${JSON.stringify(s)}`);
  }
  const out = { seeds: [...new Set(seeds)], firstBridgeUrl: (typeof bridgeUrl === 'string' && /^wss?:\/\//.test(bridgeUrl)) ? bridgeUrl : null };
  if (env.RELAY_BRIDGE_RETURN_PERIOD_MS != null && env.RELAY_BRIDGE_RETURN_PERIOD_MS !== '') {
    const p = env.RELAY_BRIDGE_RETURN_PERIOD_MS;
    if (!/^[0-9]+$/.test(p) || Number(p) < 10_000) throw new Error(`RELAY_BRIDGE_RETURN_PERIOD_MS: must be an integer of at least 10000, got ${JSON.stringify(p)}`);
    out.periodMs = Number(p);
  }
  // 0.211.0 (kernel 4.166.0, the standing bridge): about one relay in N keeps
  // the bridge it returned to. Unset = the kernel's default (6). 0 = none.
  if (env.RELAY_BRIDGE_RETURN_KEEP != null && env.RELAY_BRIDGE_RETURN_KEEP !== '') {
    const k = env.RELAY_BRIDGE_RETURN_KEEP;
    if (!/^[0-9]+$/.test(k) || Number(k) > 4096) throw new Error(`RELAY_BRIDGE_RETURN_KEEP: must be an integer from 0 to 4096, got ${JSON.stringify(k)}`);
    out.keepOneIn = Number(k);
  }
  if (out.seeds.length === 0 && out.firstBridgeUrl === null) return null;
  return out;
}

export function ledgerFromEnv(env = process.env) {
  return env.RELAY_LEDGER_ENFORCE === '1' ? { enforce: true } : null;
}

export function assertArmingSupported(kernelVersion, armedEnvs) {
  if (!armedEnvs || armedEnvs.length === 0) return;
  // Floor = the PIN, exactly (Vega 523839be): 4.67.0 predates the _laneSeen
  // restore (5993f79 withdrawn, restored at 7fc3e56 = 4.67.1) — a gate one
  // patch looser than the pin would let a mis-vendored canary start.
  const [maj, min, pat] = String(kernelVersion).split('.').map((n) => Number(n) || 0);
  if (!(maj > 4 || (maj === 4 && (min > 67 || (min === 67 && pat >= 1))))) {
    throw new Error(
      `arming refused: ${armedEnvs.join(',')} set but vendored kernel is ${kernelVersion} (< 4.67.1 — ` +
      `below 4.67 no attempt guard exists (synaptomeMaintain alone is the 2026-06-29 storm); ` +
      `4.67.0 predates the _laneSeen restore. ` +
      `Re-vendor 4.67.1+ (scripts/sync-protocol.sh from 7fc3e56+) or unset the arming envs.`);
  }
}

/**
 * Hold-and-Fill v0.15 (axona-docs e4809d2) Rule 2, row 12: maintenance is
 * armed ONLY with the attempt guard AND the admission gate. The kernel makes
 * the same refusal inside (its fill runs only with both present and falls
 * back to the legacy near refill otherwise), and the launcher makes it here,
 * at launch, in the same shape as the kernel-floor refusal above: a relay
 * configured with RELAY_SYNAPTOME_MAINTAIN=1 and either companion missing
 * never comes up. Maintenance without the guard is the 2026-06-29 storm; the
 * fill without the gate has no cap to stop at. Every fleet harness already
 * sets all four envs; this makes the other configurations impossible.
 */
export function assertArmingCoherent(armedEnvs) {
  if (!armedEnvs || !armedEnvs.includes('RELAY_SYNAPTOME_MAINTAIN')) return;
  const missing = ['RELAY_ATTEMPT_GUARD', 'RELAY_ADMISSION_GATE'].filter((e) => !armedEnvs.includes(e));
  if (missing.length === 0) return;
  throw new Error(
    `arming refused: RELAY_SYNAPTOME_MAINTAIN=1 set without ${missing.join(' and ')} — ` +
    `maintenance is armed only with the attempt guard and the admission gate (Hold-and-Fill Rule 2; ` +
    `maintenance alone is the 2026-06-29 storm). Set ${missing.map((e) => e + '=1').join(' and ')}, or unset RELAY_SYNAPTOME_MAINTAIN.`);
}

export function assertArmedModules(peer, armedEnvs) {
  const missing = [];
  const effective = {};
  if (armedEnvs.includes('RELAY_SYNAPTOME_MAINTAIN')) {
    if (!peer._maintainCfg) missing.push('synaptomeMaintain');
    else effective.synaptomeMaintain = { ...peer._maintainCfg };
  }
  if (armedEnvs.includes('RELAY_ADMISSION_GATE')) {
    if (!peer._gateCfg) missing.push('admissionGate');
    else effective.admissionGate = { ...peer._gateCfg };
  }
  if (armedEnvs.includes('RELAY_ATTEMPT_GUARD')) {
    if (!peer._attemptGuard) missing.push('attemptGuard');
    else effective.attemptGuard = {
      maxAttempts: peer._attemptGuard.maxAttempts, baseMs: peer._attemptGuard.baseMs,
      factor: peer._attemptGuard.factor, refillWindowMs: peer._attemptGuard.refillWindowMs,
    };
  }
  if (armedEnvs.includes('RELAY_PRESENCE')) {
    if (!peer._presenceCfg) missing.push('presence');
    else effective.presence = { ...peer._presenceCfg };
  }
  if (missing.length > 0) {
    throw new Error(
      `arming refused: requested module(s) did not land on the peer: ${missing.join(', ')}. ` +
      `The vendored kernel accepted the option name(s) without building the machinery — ` +
      `do not join the network in this state.`);
  }
  return effective;
}

export function createRelay({ bridgeUrl, identity, region, onLog = () => {},
  frameRegistry = process.env.AXONA_FRAME_REGISTRY === '1' }) {
  const transport = webTransport({
    bridgeUrl,
    identity:    { ...identity, id: identity.id },  // kernel id is already 66-char hex
    // NOTE: peerVersion is left unset on purpose ⇒ webTransport sends
    // KERNEL_VERSION in the client-hello (now 3.0.0 with the v0.3 kernel).
    // The bridge classifies the hello `version` by major: ≥3 → peer-app floor,
    // else kernel floor. Sending the relay's own 0.x version here would be
    // classified kernel-namespace and REJECTED, so we never override it.
    // TODO(deploy): KERNEL_VERSION crossed 2.x→3.0.0 — confirm the live bridge's
    // peer-app floor admits 3.0.0 (a 3.x hello is now classified peer-app, not
    // kernel). Verify against bridge.axona.net / testnet before rollout.
    // MESH_RELAY=0 pins the relay to BRIDGE-ONLY for a closed-fleet arm (Part A,
    // level-isolation spec v2): it disables peer-relayed signaling and the autonomous
    // bridgeless dial (connectViaRelay), so no alternate discovery path can admit a
    // node outside the run's allowlist. Default (unset/anything else) stays true —
    // byte-identical to normal operation.
    meshRelay:     !(process.env.MESH_RELAY === '0'),
    reconnect:     true,           // a relay should self-heal the bridge link
    // TWO POOLS (0.159.0): the profile from RELAY_MESH_POOLS, or null (not
    // armed). The kernel validates it (makePoolProfile) and refuses an
    // infeasible one here, before any socket exists.
    meshPools:     poolsFromEnv(process.env),
    // ENFORCEMENT (0.160.0): RELAY_LEDGER_ENFORCE=1 → the ledger refuses.
    meshLedger:    ledgerFromEnv(process.env),
    WebSocketImpl,
    // THE REFUSAL EVENTS ARE INFO (0.161.0). Every mesh event used to log at
    // debug, which the relay's info log drops, so on 2026-10-16 a refusal in
    // region 128 could not be read from any relay host while the suite missed
    // the same eleven topics run after run. The events that say "this node
    // refused or was refused" now reach the info log; everything else stays
    // debug.
    log: (event, ctx) => onLog(MESH_INFO_EVENTS.has(event) ? 'info' : 'debug', event, ctx),
  });
  {
    const p = (typeof transport.poolProfile === 'function') ? transport.poolProfile() : null;
    let enforce = false;
    try { enforce = transport.channelLedgerStats?.()?.bounds?.enforce === true; } catch { enforce = false; }
    onLog('info', 'pools', p ? { armed: true, M: p.M, I: p.I, H: p.H, pPending: p.pPending, cInbound: p.cInbound, serveFloor: p.serveFloor, enforce } : { armed: false, enforce });
  }

  const node = new NeuronNode({
    id:  BigInt('0x' + identity.id),
    lat: region.lat,
    lng: region.lng,
  });
  node.transport = transport;

  const domain = new AxonaDomain({ k: 20 });
  // v0.3: the AxonaPeer takes the NODE identity as `nodeIdentity:` (the
  // transport/connection key). There is NO `publishIdentity:` — publishes name
  // their author per-call via pub(..., { signWith }). The transport factory
  // above keeps `identity:` (it's the same node key, used for the auth hello).
  // Synaptome maintenance: REVERTED to off (2026-06-29) — enabling it on the
  // backbone regressed Howard's suite (0/9/6 failures across 3 runs; connection-count
  // storm + convergence wedge). The fix now exists: the 6522f2f storm was root-caused
  // (never-binding candidates re-probed from churn-reopened deficits) and the kernel
  // 4.67.1 attempt guard bounds it — proven in the live canary correlation
  // (axona-relay 85d6baa, council-closed unanimous 2026-08-24).
  //
  // ARMED-CANARY PLUMBING (proposal: axona-docs Axona-Armed-Canary-Proposal-v0.1;
  // hardened per Vega b8a1164d): env-driven, DEFAULT OFF, and VERSION-GATED.
  // The earlier "inert against an old vendor" claim was FALSE for the one flag
  // that historically mattered: a pre-4.65 kernel already understands
  // synaptomeMaintain, so RELAY_SYNAPTOME_MAINTAIN=1 against the 4.62.2 vendor
  // would run the June storm with no guard. So: ANY arming env against a
  // vendored kernel below 4.67 REFUSES TO START — fail closed, loud, at launch.
  // A canary misconfigured against an old vendor must never come up.
  // Constants per the proposal's table; arming anything is David's explicit
  // call, never a default.
  const { armedEnvs, armMaintain, armGate, armGuard, armPresence } = armingFromEnv(process.env);
  const bridgeReturn = bridgeReturnFromEnv(process.env, bridgeUrl);   // throws on a malformed seed, before any socket
  assertArmingSupported(KERNEL_VERSION, armedEnvs);
  assertArmingCoherent(armedEnvs);   // row 12: maintenance only with the guard AND the gate
  const peer   = new AxonaPeer({ domain, node, nodeIdentity: identity, transport,
    ...(frameRegistry === true ? { frameRegistry: true } : {}),
    ...(armMaintain ? { synaptomeMaintain: armMaintain } : {}),
    ...(armGate ? { admissionGate: armGate } : {}),
    ...(armGuard ? { attemptGuard: armGuard } : {}),
    ...(armPresence ? { presence: armPresence } : {}),
    // 0.213.0 (kernel 4.168.0): the kernel now arms the return by itself when
    // it is given no option, so OFF must be said: RELAY_BRIDGE_RETURN=0 passes false.
    bridgeReturn: bridgeReturn ?? false });
  onLog('info', 'bridge-return-config', bridgeReturn
    ? { armed: peer._bridgeReturnArmed?.() === true, seeds: bridgeReturn.seeds.length, first: bridgeReturn.firstBridgeUrl !== null, periodMs: peer.bridgeReturnStatus?.()?.periodMs ?? null, fillCap: peer.bridgeReturnStatus?.()?.fillCap ?? null }
    : { armed: false });

  // JOIN-BLOCKING module assertion (Aster f9b7bd31 condition 2): prove every
  // requested module LANDED on the peer — createRelay runs before any
  // network join (startRelay owns transport.start), so a throw here is a
  // canary that never comes up. On success, log the exact effective
  // constants: the soak's record of what actually ran.
  if (armedEnvs.length > 0) {
    const effective = assertArmedModules(peer, armedEnvs);
    onLog('info', 'armed-modules', { armed: armedEnvs.join(','), effective });
  }

  // Armed-canary ledger (Vega b8a1164d, observation condition (1)): a soak's
  // "quiet" must be tellable apart from "idle". When any arming env is set,
  // log a once-per-minute ledger line: guard counters (refills/coalesced +
  // active/expired candidate entries), presence watermark count, and the
  // count of maintenance refill passes that actually ATTEMPTED something
  // (the 'synaptome-refill' log event = a near-quota deficit REOPENED and was
  // acted on). A 48h soak whose deficitReopens stays 0 has not exercised the
  // guard and discharges nothing — the ledger is what makes that visible.
  if (armedEnvs.length > 0) {
    let deficitReopens = 0;
    // Running max of per-candidate attempts (Vega 523839be, ledger gap): the
    // runbook's "any candidate > 4 aborts" row must be evidenced FROM THE
    // LEDGER JSONL. Guard entries survive expiry until their refill window
    // (= the ledger cadence), so the 60s sample holds the max; a guard
    // defect that keeps counting is sustained and cannot hide between ticks.
    let guardMaxAttempts = 0;
    const prevEmit = peer._emitLog?.bind(peer);
    if (prevEmit) {
      peer._emitLog = (level, event, ctx) => {
        if (event === 'synaptome-refill' && (ctx?.attempted ?? 0) > 0) deficitReopens++;
        return prevEmit(level, event, ctx);
      };
    }
    const ledger = setInterval(() => {
      const g = peer._attemptGuard;
      const states = g ? [...g._state.values()] : [];
      for (const s of states) if (s.attempts > guardMaxAttempts) guardMaxAttempts = s.attempts;
      onLog('info', 'armed-ledger', {
        armed: armedEnvs.join(','),
        guardRefills: g?.refills ?? 0,
        guardCoalesced: g?.coalesced ?? 0,
        guardActive: states.filter((s) => !s.expired).length,
        guardExpired: states.filter((s) => s.expired).length,
        guardMaxAttempts,
        presenceWatermarks: peer._presenceWatermarks?.size ?? 0,
        deficitReopens,
        synaptome: node.synaptome?.size ?? 0,
      });
    }, 60000);
    if (typeof ledger.unref === 'function') ledger.unref();
  }

  return { peer, transport, node, domain };
}

/**
 * Bring the relay up: wire, then peer, then WAIT FOR THE MESH, then integrate.
 *
 * This mirrors kernel `connect()`'s lifecycle EXACTLY and on purpose — it is the
 * one bootstrap site for this repo (src/index.js, src/cli.js and src/ops.js all
 * come through here), so getting the order right here fixes every relay, every
 * CLI call, and every mcp-post/mcp-bot-post publisher at once.
 *
 * THE ORDER IS THE WHOLE POINT (fixed 2026-07-25). This function used to do:
 *
 *     await transport.start(); await peer.start();
 *     peer.integrate().catch(() => {});        // ← fire-and-forget
 *
 * with no `peer.ready()` in between. `integrate()` is `findKClosest(self)` plus
 * authenticated channel opens, so running it before the bridge welcome has
 * seeded ANY peers means it queries a near-empty routing table and does
 * essentially nothing — and because it was never awaited, a pub() could be
 * issued while the node was still unknown to its neighbours. Kernel connect.js
 * states the consequence outright: without effective self-integration a node
 * "sits at the passive-adoption churn floor and self-roots its topics as
 * SINGLETON roots in a sparse region — the cross-region pub/sub loss (fresh
 * subscribers read 0, publishers strand on leave)". That matches the live
 * #axona.bot symptom: K-closest populated, publishes vanish, reads empty.
 *
 * So: ready() FIRST (the welcome seeds peers to query), integrate() SECOND, and
 * AWAIT it, so a caller that got a resolved startRelay() is genuinely woven in.
 *
 * `peer.ready()` never throws — on timeout it returns { ready, peers, ms,
 * reason:'timeout' } — so awaiting it cannot wedge start-up. Pass `ready:false`
 * to skip the warm-up (integration then heals in the background, connect()'s
 * own semantics); pass an object to tune { minPeers, timeoutMs, stableMs }.
 *
 * Returns the readiness status plus what integration did, so a caller can log or
 * refuse to publish instead of guessing. Integration failure is non-fatal but no
 * longer INVISIBLE — the old `.catch(() => {})` swallowed it completely.
 */
export async function startRelay({ peer, transport, ready = {} }) {
  await transport.start();
  await peer.start();
  const status = (ready === false) ? null : await peer.ready(ready);

  let integrated = null;
  let integrateError = null;
  if (typeof peer.integrate === 'function') {
    const integrating = Promise.resolve(peer.integrate())
      .then((r) => { integrated = r ?? true; })
      .catch((e) => { integrateError = e; });
    if (ready !== false) await integrating;
  }
  return { ...(status ?? {}), integrated, integrateError };
}

/** Best-effort graceful shutdown. */
export async function stopRelay({ peer, transport }) {
  try { await peer.leave?.(); } catch { /* ignore */ }
  try { await peer.stop?.(); }  catch { /* ignore */ }
  try { await transport.stop?.(); } catch { /* ignore */ }
}
