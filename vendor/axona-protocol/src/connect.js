// =====================================================================
// connect.js — the one-call bootstrap.
//
//   import { connect } from '@axona/protocol/connect.js';
//   const { peer, author } = await connect({
//     bridge:   'wss://testnet.axona.net',
//     location: { lat: 38.0, lng: -77.0 },
//   });
//   await peer.sub(topic, handler);
//   await peer.pub(topic, msg, { signWith: author });
//
// Everything an application previously assembled by hand — two identity
// factories, the web transport, a NeuronNode (with the hex→BigInt id
// conversion), an AxonaDomain, the AxonaPeer, transport.start, peer.start,
// and the peer.ready() mesh warm-up — collapses into one awaited call.
// The primitives all remain public and unchanged; connect() is sugar,
// not a new layer. Apps that need custom wiring (an explicit transport,
// a persistence adapter, several peers on one page) keep using the
// constructors directly.
//
// This module lives OUTSIDE the main barrel on purpose: the default
// transport is the browser/web stack, and importing that from the
// environment-neutral barrel would drag WebRTC-specific code into sim
// and server contexts. The web transport is loaded lazily, only when no
// `transport` is injected.
// =====================================================================

import { createNodeIdentity, createAuthorIdentity } from './identity/index.js';
import { NeuronNode }  from './dht/NeuronNode.js';
import { AxonaDomain } from './dht/AxonaDomain.js';
import { AxonaPeer }   from './dht/AxonaPeer.js';
import { MeshUnreachableError, ErrorCodes } from './errors.js';

// Live-mesh admission wait (GH #48, council 2026-08-07). Resolves with the
// live-channel count the moment it goes positive, or 0 when the shared
// deadline expires. Event-driven off transport.onPeerBound with a bounded
// fallback poll; meshBoundCount() is re-read on every wake, never cached.
// All listeners and timers are released on exit regardless of outcome — a
// bind that fires after the deadline finds no listener and does nothing.
async function waitForLiveBind(transport, deadline, pollMs = 250, signal = undefined) {
  let unsub = null, poller = null, timer = null, onAbort = null;
  try {
    return await new Promise((resolve) => {
      let done = false;
      const check = () => {
        if (done) return;
        if (signal?.aborted)        { done = true; resolve(0); return; }
        const n = transport.meshBoundCount() ?? 0;
        if (n > 0)                  { done = true; resolve(n); }
        else if (Date.now() >= deadline) { done = true; resolve(0); }
      };
      check();
      if (done) return;
      // A cancelled connect ends this wait AT ONCE. Resolving runs the finally
      // below in the same turn: the interval, the timer and the bind listener
      // are gone before the caller's rejection is observed (Orion 3dbd1d7a).
      if (signal) { onAbort = () => check(); signal.addEventListener('abort', onAbort, { once: true }); }
      if (typeof transport.onPeerBound === 'function') {
        unsub = transport.onPeerBound(() => check());
      }
      poller = setInterval(check, pollMs);
      timer  = setTimeout(check, Math.max(0, deadline - Date.now()) + 5);
    });
  } finally {
    if (signal && onAbort) { try { signal.removeEventListener('abort', onAbort); } catch { /* best-effort */ } }
    try { unsub?.(); } catch { /* best-effort */ }
    if (poller) clearInterval(poller);
    if (timer)  clearTimeout(timer);
  }
}

/**
 * Bring up a ready-to-use Axona peer in one call.
 *
 * @param {object}  opts
 * @param {string}  [opts.bridge]        wss:// bridge URL. Required unless
 *                                       `transport` is injected.
 * @param {{lat:number, lng:number}} [opts.location]
 *                                       The node's real location (sets its
 *                                       region byte). Required unless
 *                                       `nodeIdentity` is injected.
 * @param {boolean|string|object} [opts.author=true]
 *                                       Authorship key handling:
 *                                       `true` → mint a fresh (ephemeral)
 *                                       author identity; a `string` → mint a
 *                                       DURABLE author persisted under that
 *                                       key (`createAuthorIdentity({ persistAs })`);
 *                                       an author-identity object → use it
 *                                       as-is; `false` → no author (you must
 *                                       pass your own `signWith` on publish).
 * @param {number}  [opts.k=20]          Routing closest-set size (AxonaDomain).
 * @param {object|false} [opts.ready]    Options forwarded to `peer.ready()`
 *                                       (minPeers, timeoutMs, …), or `false`
 *                                       to skip the mesh warm-up wait.
 *                                       CONTRACT (GH #48): `minPeers` is a
 *                                       SYNAPTOME target; mesh admission is an
 *                                       independent "at least one live WebRTC
 *                                       bind" condition judged against ONE
 *                                       monotonic deadline (`timeoutMs`, default
 *                                       10s) shared by both waits. ready()
 *                                       resolving early leaves the remainder for
 *                                       channels to bind; exhausting it leaves
 *                                       none. No grace period beyond the
 *                                       caller's own timeout.
 * @param {boolean} [opts.allowBridgeOnly=false]
 *                                       Mesh-reachability contract (GH #46). By
 *                                       DEFAULT connect() throws MeshUnreachableError
 *                                       if the ready() window closes with ZERO
 *                                       WebRTC peers — a node that reached the
 *                                       bridge and nothing else. Failing loud is
 *                                       honest: a silent bridge-only success tells
 *                                       an app it will work when for its user it
 *                                       won't. Set `true` to permit bridge-only
 *                                       operation (WebRTC-blocked / locked-down
 *                                       networks); the returned status then carries
 *                                       `initialBridgeOnly: true` and the node runs
 *                                       with reduced resilience. Ignored when
 *                                       `ready: false`.
 *
 *                                       NOTE the threshold is exactly ZERO and is
 *                                       NOT conditional on the bridge having offered
 *                                       peers (Aster, council 2026-08-06: "the
 *                                       bridge knew someone" is an ambiguous,
 *                                       implementation-dependent proxy — the
 *                                       observed outcome is what matters). An
 *                                       intentional first-node / singleton says so
 *                                       explicitly via allowBridgeOnly or ready:false.
 *
 *                                       `status.initialBridgeOnly` is a CONNECT-TIME
 *                                       SNAPSHOT, not live state: it never updates,
 *                                       so it reads stale once a healthy node loses
 *                                       its mesh or a bridge-only node later joins.
 *                                       Runtime disconnect monitoring must consume a
 *                                       LIVE mesh signal, not this field (GH #438).
 *
 *                                       `ready: false` bypasses BOTH the measurement
 *                                       and this honesty signal — a caller taking
 *                                       that path owns its own runtime monitoring.
 * @param {object}  [opts.transport]     Inject a pre-built Transport (tests,
 *                                       sim, custom stacks). Skips webTransport.
 * @param {object}  [opts.nodeIdentity]  Inject a pre-minted node identity.
 * @param {AbortSignal} [opts.signal]   Cancels this connect. Aborted before or
 *                                       during it, connect() rejects with an
 *                                       AbortError at once and closes the peer
 *                                       and transport it had built. After it
 *                                       has resolved the signal does nothing.
 * @param {object}  [opts.web]           Extra options forwarded to the
 *                                       webTransport factory (log, reconnect…).
 *
 * @returns {Promise<{
 *   peer: AxonaPeer,
 *   author: object|null,
 *   nodeIdentity: object,
 *   transport: object,
 *   status: {ready:boolean, peers:number, ms:number, reason:string}|null,
 *   disconnect: () => Promise<void>,
 * }>}
 */
async function connectBuilt({
  bridge,
  location,
  author = true,
  k = 20,
  ready = {},
  allowBridgeOnly = false,
  transport,
  nodeIdentity,
  web = {},
  frameRegistry = false,
  signal,
} = {}, built = { allocated: false }) {
  // Cancellation (Environment-Gated Disconnect: a session whose environment
  // changes mid-connect must not be left holding a half-built node). An
  // aborted `signal` rejects connect() with an AbortError AT ONCE, and what
  // was built is closed: the peer by closeUrgent() (it was never adopted, so
  // there is nothing to hand off), then the transport. The two waits below
  // take the signal and release their timers and listeners in the same turn
  // as the abort; the peer's own machinery is stopped by closeUrgent(), which
  // this function awaits before it rejects. integrate() is fenced by the
  // closed peer: it starts no lookup and opens no connection after the close.
  const abortError = () => { const e = new Error('connect: aborted'); e.name = 'AbortError'; e.code = 'ABORT_ERR'; return e; };
  if (signal?.aborted) throw abortError();
  // 1. Identities — connection (place-anchored) + authorship (place-free).
  if (!nodeIdentity) {
    if (!location || typeof location.lat !== 'number' || typeof location.lng !== 'number') {
      throw new TypeError("connect: pass { location: { lat, lng } } (or inject a nodeIdentity)");
    }
    nodeIdentity = await createNodeIdentity(location);
  }
  let authorIdentity = null;
  if (author === true)               authorIdentity = await createAuthorIdentity();
  else if (typeof author === 'string') authorIdentity = await createAuthorIdentity({ persistAs: author });
  else if (author && typeof author === 'object') authorIdentity = author;   // pre-minted, pass through

  // 2. Transport — the browser/Node web stack by default, loaded lazily so
  //    this module stays importable in sim/server contexts.
  if (!transport) {
    if (!bridge) throw new TypeError("connect: pass { bridge: 'wss://…' } (or inject a transport)");
    // Node has no WebRTC globals; the mesh reads globalThis.RTCPeerConnection
    // at CONNECTION time, so without this the failure surfaced as a
    // ReferenceError thrown inside the bridge's first relayed signal — which
    // callers experienced as connect() "hanging at transport.start" (field
    // incident, 2026-07-16). Polyfill up front from node-datachannel (the
    // same stack the relay fleet runs), or fail HERE with instructions.
    if (typeof globalThis.RTCPeerConnection === 'undefined' &&
        typeof process !== 'undefined' && process.versions?.node) {
      try {
        const ndc = await import('node-datachannel/polyfill');
        globalThis.RTCPeerConnection    ??= ndc.RTCPeerConnection;
        globalThis.RTCSessionDescription ??= ndc.RTCSessionDescription;
        globalThis.RTCIceCandidate       ??= ndc.RTCIceCandidate;
      } catch {
        throw new TypeError(
          "connect: Node needs a WebRTC implementation for the peer mesh — " +
          "run `npm install node-datachannel`, or set " +
          "globalThis.RTCPeerConnection yourself before calling connect()");
      }
    }
    const { webTransport } = await import('./transport/web/index.js');
    transport = webTransport({ bridgeUrl: bridge, identity: nodeIdentity, ...web });
  }

  // 3. Assemble the peer. NeuronNode's id gate (asId) accepts the identity's
  //    hex id directly — BigInt internally, hex only on the wire.
  const node = new NeuronNode({
    id: nodeIdentity.id,
    lat: nodeIdentity.lat ?? location?.lat ?? 0,
    lng: nodeIdentity.lng ?? location?.lng ?? 0,
  });
  node.transport = transport;
  const peer = new AxonaPeer({
    domain: new AxonaDomain({ k }),
    node,
    nodeIdentity,
    transport,
    // REF-1.1 M1b: DEFAULT-OFF. Threads the Boundary-1 frame-contract registry
    // (shadow, observe-only) into the default AxonaManager so a relay/standalone
    // node bootstrapping via connect() can arm the canary — not just a peer
    // built by hand. Arming still needs BOTH this flag AND the runtime
    // AXONA_REGISTRY_SHADOW env; neither is set by default.
    ...(frameRegistry === true ? { frameRegistry: true } : {}),
  });

  // 4. Lifecycle: start the wire, start the peer, wait for the mesh.
  //    ONE monotonic deadline (GH #48, council 2026-08-07) covers BOTH the
  //    synaptome warm-up (peer.ready) and the live-mesh admission below. The
  //    deadline derives from the caller's own ready timeout — ready() resolving
  //    early (e.g. minPeers satisfied instantly by bridge announcements) leaves
  //    the remainder for channels to bind; ready() exhausting it leaves none.
  //    No grace period, no silent extension of caller timeouts.
  built.allocated = true;                                   // from here a failure has something to close
  let onAbort = null;
  const aborting = signal ? new Promise((_, reject) => { onAbort = () => reject(abortError()); signal.addEventListener('abort', onAbort, { once: true }); }) : null;
  aborting?.catch(() => {});
  // Each wait below races the abort. The step that loses keeps no rejection
  // unhandled: the teardown is what ends it.
  const live = (step) => { if (!aborting) return step; const run = Promise.resolve(step); run.catch(() => {}); return Promise.race([run, aborting]); };
  const releaseAbort = () => { if (signal && onAbort) { try { signal.removeEventListener('abort', onAbort); } catch { /* */ } onAbort = null; } };
  // CLEANUP OWNERSHIP (r6; Aster 6405114c). connect() built the transport and
  // the peer, so until it returns them it owns closing them, and it TELLS its
  // caller whether they closed. A connect() that throws after building carries
  // `closed` on the error. When the transport did not confirm its stop the
  // error also carries `closeError` and `cleanup`, a function that asks again.
  // Before r6 both failures were swallowed here: a cancelled connect whose
  // transport would not stop rejected with a bare AbortError, and its caller
  // dialled a replacement beside it.
  let builtClosed = false;                                  // once the close is confirmed it is never asked again
  const closeBuilt = async () => {
    if (builtClosed) return { closed: true };
    let closed = true, closeError = null;
    try {
      if (typeof peer.closeUrgent === 'function') {
        const report = await peer.closeUrgent();
        if (report && report.closed === false) { closed = false; closeError = report.closeError ?? 'the transport did not confirm its stop'; }
      } else { await peer.stop?.(); await transport.stop?.(); }
    } catch (err) { closed = false; closeError = String(err?.message || err); }
    if (closed) builtClosed = true;
    return closed ? { closed: true } : { closed: false, closeError };
  };
  const withClosure = (err, report) => annotate(err, report.closed
    ? { allocated: true, closed: true }
    : { allocated: true, closed: false, closeError: report.closeError, cleanup: closeBuilt });
  try {
  if (signal?.aborted) throw abortError();                 // aborted while the identities and the transport were being built
  await live(transport.start(nodeIdentity.id));
  await live(peer.start());
  const meshWaitStart = Date.now();
  const deadline = meshWaitStart + ((ready === false) ? 0 : (ready.timeoutMs ?? 10_000));
  const status = (ready === false) ? null : await live(peer.ready({ ...ready, signal }));

  // 4a. Mesh-reachability gate (GH #46). If we waited for the mesh and formed
  //     ZERO WebRTC peers, the node reached the bridge and nothing else — it can
  //     bootstrap but cannot participate in the peer mesh. Fail LOUD by default:
  //     a peer returned in this state looks connected (it has a live bridge
  //     socket) but silently won't work for its user, and the only prior tell
  //     was status.peers === 1 on some surfaces. A caller who knows the node can
  //     only ever reach the bridge (WebRTC blocked, carrier NAT) opts in with
  //     allowBridgeOnly:true and gets a degraded-but-honest peer instead.
  //     Skipped entirely when ready===false — the caller declined to measure,
  //     so there is nothing to gate on.
  //
  //     SIGNAL SEMANTICS (Aster + Orion, council 2026-08-06): gate on the count
  //     of LIVE authenticated WebRTC channels, NOT node.synaptome.size. The
  //     routing table can hold un-evicted stale entries during rapid churn, so a
  //     dead mesh could read as size>0 and mask itself. transport.meshBoundCount()
  //     is the live-channel count (bridge WebSocket excluded); we prefer it and
  //     fall back to status.peers only for transports that don't expose it (e.g.
  //     the sim transport in tests). status.peers (synaptome.size) is still
  //     reported for observability.
  //     ADMISSION vs READINESS (GH #48, the 2026-08-07 prod outage): ready()'s
  //     minPeers is a SYNAPTOME target, which bridge announcements can satisfy
  //     at 0ms — long before any WebRTC channel binds. The 4.61.0 gate judged
  //     live channels at that instant and threw MESH_UNREACHABLE on every load
  //     for every minPeers caller. The contract is now atomic: when mesh is
  //     required, connect() does not resolve on synaptome count alone — it
  //     waits (event-driven on channel bind, bounded fallback poll) until a
  //     live channel exists OR the single shared deadline expires. minPeers
  //     remains a synaptome target; live-mesh admission is the independent
  //     "at least one live bind" condition on top of it.
  const canCountLive = (typeof transport.meshBoundCount === 'function');
  let liveMesh = canCountLive
    ? (transport.meshBoundCount() ?? 0)
    : (status ? status.peers : 0);
  if (status && liveMesh === 0 && canCountLive && !allowBridgeOnly) {
    liveMesh = await live(waitForLiveBind(transport, deadline, 250, signal));
  }
  if (status && liveMesh === 0) {
    if (!allowBridgeOnly) {
      const waitedMs = Date.now() - meshWaitStart;
      // What was built is torn down by the ONE catch below, like every other
      // failure after allocation, and the error says whether it closed.
      throw (new MeshUnreachableError(
        ErrorCodes.MESH_UNREACHABLE,
        `connect: no live WebRTC peers after ${waitedMs}ms — reached the bridge ` +
        `but formed no peer mesh (your network may block WebRTC). Pass ` +
        `{ allowBridgeOnly: true } to run bridge-only with reduced resilience.`,
        { context: { peers: liveMesh, synapses: status.peers, ms: waitedMs, reason: status.reason, bridge: bridge ?? null } },
      ));
    }
    // Opted in: mark the status so the app can see the node came up bridge-only,
    // and log it so it is never silent (GH #46: "nothing is logged"). The peer is
    // usable but has no mesh redundancy and no bridgeless resilience until a
    // WebRTC peer forms. `initialBridgeOnly` is a CONNECT-TIME SNAPSHOT — it does
    // not track later mesh changes; runtime disconnect monitoring must read a live
    // mesh signal, not this (GH #438).
    status.initialBridgeOnly = true;
    peer._emitLog?.('warn', 'bridge-only', {
      reason: status.reason, ms: status.ms,
      note: 'no WebRTC peers formed; running bridge-only (allowBridgeOnly)',
    });
  } else if (status) {
    status.initialBridgeOnly = false;
  }

  // 4b. Proactively self-integrate into our keyspace neighbourhood
  //     (findKClosest(self) + open authenticated channels) so we are
  //     discoverable and our topic-closest peers are reachable. WITHOUT this a
  //     connect()-bootstrapped node sits at the passive-adoption churn floor and
  //     self-roots its topics as SINGLETON roots in a sparse region — the
  //     cross-region pub/sub loss (fresh subscribers read 0, publishers strand on
  //     leave). Runs AFTER ready() so the bridge welcome has seeded peers to query.
  //     Best-effort, never throws; awaited only when we already waited for the
  //     mesh (ready !== false), otherwise it heals in the background.
  if (typeof peer.integrate === 'function') {
    const integrating = Promise.resolve(peer.integrate()).catch(() => {});
    if (ready !== false) await live(integrating);
  }
  if (signal?.aborted) throw abortError();                 // an abort that landed between the last wait and here still wins
  releaseAbort();

  // 5. One-call teardown, mirror of the one-call bring-up.
  const disconnect = async () => {
    try { await peer.leave(); } catch { /* best-effort */ }
    try { await peer.stop?.(); } catch { /* best-effort */ }
    try { await transport.stop?.(); } catch { /* best-effort */ }
  };

  return { peer, author: authorIdentity, nodeIdentity, transport, status, disconnect };
  } catch (e) {
    releaseAbort();
    // EVERY exception after allocation comes through here: an abort, no mesh,
    // a transport.start() that registered and then threw, a peer.start() that
    // threw. Until r7 only an abort (and the no-mesh throw, by its own call)
    // closed what was built; any other exception was rethrown bare and left a
    // registered transport behind (Aster 647542e2). The ORIGINAL error is
    // rethrown, carrying the closure report and, on failure, the retry handle.
    let original = signal?.aborted ? (e?.name === 'AbortError' ? e : abortError()) : e;
    if (original === null || (typeof original !== 'object' && typeof original !== 'function')) original = new Error(String(original));
    const closure = await closeBuilt();
    throw withClosure(original, closure);
  }
}

/**
 * Put the closure facts ON the error a caller will catch. r8 (Aster 4de0b849):
 * until r8 the facts were assigned inside a try, and an error that cannot take
 * a property (frozen, sealed, non-extensible, or not an object at all) was
 * rethrown BARE. Its caller read a bare error as "nothing left", and dialled a
 * second transport beside one that had not stopped. When the facts do not
 * stick, a FRESH error is thrown that carries them, with the original as its
 * `cause` and its name and message kept.
 */
function annotate(err, facts) {
  const keys = Object.keys(facts);
  if (err !== null && (typeof err === 'object' || typeof err === 'function')) {
    try { for (const k of keys) err[k] = facts[k]; } catch { /* frozen: read back below */ }
    let stuck = true;
    try { for (const k of keys) if (err[k] !== facts[k]) { stuck = false; break; } } catch { stuck = false; }
    if (stuck) return err;
  }
  let message = 'connect failed', name = 'Error';
  try { if (err && typeof err.message === 'string') message = err.message; else if (err !== null && typeof err !== 'object') message = String(err); } catch { /* */ }
  try { if (err && typeof err.name === 'string') name = err.name; } catch { /* */ }
  const fresh = new Error(message, { cause: err });
  if (name !== 'Error') { try { Object.defineProperty(fresh, 'name', { value: name, configurable: true, writable: true }); } catch { /* */ } }
  for (const k of keys) fresh[k] = facts[k];
  return fresh;
}

/**
 * connect(): see connectBuilt above for the options and the result. This
 * wrapper adds one thing. An error thrown BEFORE anything was allocated (a bad
 * option, an identity that could not be minted, a signal already aborted)
 * carries `allocated: false` and `closed: true`: explicit word that there is
 * nothing to close. An error thrown after allocation carries `allocated: true`
 * and the closure report (`closed`, and on failure `closeError` and `cleanup`).
 */
export async function connect(options = {}) {
  const built = { allocated: false };
  try { return await connectBuilt(options, built); }
  catch (e) {
    if (!built.allocated) throw annotate(e, { allocated: false, closed: true });
    throw e;
  }
}

