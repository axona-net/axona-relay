// =====================================================================
// transport/web/index.js — browser-side Transport implementations.
//
// Three classes ship out of this directory:
//
//   MeshManager        — RTCPeerConnection + RTCDataChannel + ICE,
//                        driven by signaling relayed through a bridge.
//                        Internal peer IDs are string `meshId`s.
//
//   WebRTCTransport    — Transport contract wrapping MeshManager; the
//                        per-channel Axona protocol layer rides on
//                        these.  nodeId↔meshId binding is internal.
//
//   BridgeTransport    — Transport contract that carries Axona wire
//                        frames over the browser ↔ bridge WebSocket.
//                        Used as the route for peers we haven't yet
//                        opened a WebRTC channel to (most importantly,
//                        the bridge's own embedded peer).
//
//   CompositeTransport — fans Transport-contract calls between the
//                        WebRTC and Bridge sub-transports based on
//                        which one owns each nodeId.
//
// The webTransport({...}) factory below ties them together for the
// common case (browser peer connecting to bridge.axona.net + opening
// WebRTC channels to other browsers it meets through that bridge).
//
// nodeIds at every Transport-contract surface are 264-bit BigInts.
// Hex strings (66-char) appear on the JSON wire (hello/hello-ack
// body.nodeId fields) and at user-facing display surfaces — converted
// at the dispatcher boundary inside this factory.
// =====================================================================

import { makeProtectionResolver } from './mesh_degree.js';
import { MeshManager }       from './mesh.js';
import { makePoolProfile, PoolProfileError } from './pool_profile.js';
import { sanitizeGraduatedSample } from './graduated_sample.js';
import { MeshAuth }          from './mesh-auth.js';
import { WebRTCTransport }   from './webrtc.js';
import { BridgeTransport, BRIDGE_CONN_ID_EXPORT as BRIDGE_CONN_ID } from './bridge.js';
import { CompositeTransport } from './composite.js';
import { isHexId, toHex, fromHex } from '../../utils/hexid.js';
import { bigintReplacer, bigintReviver } from '../wire.js';
import { TransportError, ErrorCodes, UpgradeRequiredError } from '../../errors.js';
import { KERNEL_VERSION, WIRE_VERSION } from '../handshake.js';
// REF-1.1 S4a: Boundary-2 (transport hello/auth/session + CAP_ATTEST) frame-contract
// registry, SHADOW MODE, DEFAULT-OFF. Built only under the `frameRegistry` flag;
// observe() is a pure side-channel that never touches the notification handlers.
import { makeBoundary2Observers, buildBoundary2Registry } from '../boundary2Registry.js';
// REF-1.1 E2.2: the canonical registration DOOR + the runtime shadow flag. The 3
// Boundary-2 auth sites (hello, hello-ack, cap-attest) register through registerFrame
// instead of the raw X.onNotification primitive; observation stays default-off.
import { registerFrame, shadowEnabled } from '../../registry/index.js';
// REF-1.1 S4b: Boundary-3 (WebRTC signalling + mesh-auth) frame-contract registry,
// SHADOW MODE, DEFAULT-OFF — same flag and no-op-when-off discipline as Boundary-2.
import { makeBoundary3Observers, buildBoundary3Registry } from '../boundary3Registry.js';
import { makeBoundary4Observers } from '../boundary4Registry.js';
import {
  buildAuthHello, verifyAuthHello, cbvFromNonces, AUTH_PROTO,
} from '../handshake-auth.js';

export { MeshManager, WebRTCTransport, BridgeTransport, CompositeTransport };

/**
 * @typedef {object} WebTransportConfig
 * @property {string} bridgeUrl    e.g. 'wss://bridge.axona.net'
 * @property {object} identity     Identity envelope from `deriveIdentity`
 *                                 (or any object with `id` = 66-char hex).
 * @property {(event:string, data?:object) => void} [log]
 * @property {WebSocket}           [WebSocketImpl]
 *           Constructor for the WebSocket class.  Defaults to
 *           globalThis.WebSocket (browser).  Tests inject a fake.
 * @property {boolean}             [autoHandshake=true]
 *           When true (default), the transport drives the full bridge
 *           admission sequence as part of `start()`:
 *             (a) sends `{type:'client-hello', version}` as the first
 *                 raw frame on the socket (satisfies the bridge's
 *                 WebSocket-level version gate);
 *             (b) registers a notification handler for the bridge's
 *                 `hello`, calls `bridge.bindPeer(bridgeNodeIdBig, 'bridge')`
 *                 on receipt, replies with our own `hello-ack`;
 *             (c) `transport.start()` resolves only after the bridge
 *                 has been bound, OR rejects on timeout / WS close.
 *           Set to `false` for advanced consumers (axona-peer,
 *           dht-sim, smoke tests) that drive the handshake themselves.
 * @property {string}              [peerVersion]
 *           Semver string sent in `client-hello`.  Defaults to the
 *           kernel's KERNEL_VERSION.
 * @property {number}              [handshakeTimeoutMs=15000]
 *           How long to wait for the bridge's `hello` before rejecting
 *           start().  Ignored when autoHandshake is false.
 */

/**
 * Build a CompositeTransport whose two sub-transports are:
 *   - a WebRTCTransport over a MeshManager wired to the bridge's
 *     signaling channel
 *   - a BridgeTransport that talks Axona wire frames directly to the
 *     bridge over the same WebSocket
 *
 * With `autoHandshake: true` (default), `await transport.start()`
 * also completes the bridge's WebSocket-level version gate AND the
 * application-level hello / hello-ack admission.  After start, the
 * bridge is bound in `transport.bridge` and reachable as a peer.
 *
 * - `transport.bridgeNodeId`   — bridge's 66-char hex nodeId (display surface)
 * - `transport.bridgeNodeIdBig`— bridge's BigInt nodeId (kernel form)
 * - `transport.bridgeReady`    — Promise resolving to the BigInt bridge nodeId
 *
 * @param {WebTransportConfig} config
 * @returns {CompositeTransport & { mesh: MeshManager, webrtc: WebRTCTransport, bridge: BridgeTransport, socket: WebSocket | null, bridgeReady: Promise<bigint|null>, bridgeNodeId: string | null, bridgeNodeIdBig: bigint | null }}
 */
/** Bridge ping cadence — matches axona-peer's BRIDGE_PING_INTERVAL_MS. */
const BRIDGE_PING_INTERVAL_MS = 1000;
/** No pong within this window ⇒ bridge state goes 'stale'. */
const BRIDGE_STALE_PONG_MS    = 3000;
/** Reconnect backoff bounds (exponential, doubling per attempt). */
const RECONNECT_BACKOFF_INITIAL_MS = 1000;
const RECONNECT_BACKOFF_MAX_MS     = 16000;
/** WebSocket close code the bridge uses for version-gate rejection. */
const UPGRADE_CLOSE_CODE = 4426;
/** Close code the bridge uses to GRADUATE an established peer off the bridge:
 *  the peer is meshed and no longer needs a scarce bridge slot (bootstrap-
 *  nursery eviction). Unlike 4426 this is NOT terminal — the client keeps its
 *  WebRTC mesh and simply stops reconnecting *while its mesh stays healthy*;
 *  a watchdog re-dials the bridge if bound-peer count later falls below
 *  graduationMeshFloor (re-bootstrap). A client that wasn't actually meshed
 *  when graduated reconnects immediately, so the bridge can graduate
 *  optimistically and the client self-corrects. */
const GRADUATED_CLOSE_CODE = 4200;
// Socket-is-bootstrap v0.5: the form of a bridge's RESERVED connection id in
// its peer-list (`c-self-<doorEpoch>`); the door's counter yields `c<n>` and
// never produces it. A client dials it like any peer-list entry and requires
// attempt ids on that session.
export const RESERVED_BRIDGE_ID_PREFIX = 'c-self-';
/** Window of recent RTT samples kept for the average. */
const RTT_WINDOW = 10;
// Ceiling on concurrent in-flight relay negotiations a node will START. The
// autonomous bridgeless-connect path (connectViaRelay, fired from peer
// discovery) is otherwise unbounded: a peer that sprays gossip introductions
// (triadic_introduce / hop_cache / lateral_spread) with distinct fabricated
// nodeIds could drive an arbitrary number of concurrent RTCPeerConnection
// negotiations. We throttle on the mesh's never-opened count, which the
// negotiation watchdog reaps on its own — so the cap frees up without any
// completion bookkeeping. Generous: normal nodes open channels in seconds and
// sit far below this; legitimate relay connects past the cap simply retry on
// the next discovery tick.
const MAX_PENDING_RELAY_NEGOTIATIONS = 64;

export function webTransport({
  bridgeUrl,
  identity,
  log = () => {},
  WebSocketImpl,
  autoHandshake = true,
  peerVersion,
  handshakeTimeoutMs = 15000,
  pingIntervalMs = BRIDGE_PING_INTERVAL_MS,
  // v2.1 — auto-reconnect with exponential backoff.  Only active when
  // autoHandshake is true (reconnect re-runs the version-gate +
  // hello/hello-ack the factory owns; an autoHandshake:false consumer
  // drives its own socket lifecycle).  Triggers on socket *close*
  // other than a 4426 version-gate rejection, so the first-attempt
  // handshake-timeout contract (start() rejects) is unchanged.
  reconnect = true,
  reconnectInitialMs = RECONNECT_BACKOFF_INITIAL_MS,
  reconnectMaxMs     = RECONNECT_BACKOFF_MAX_MS,
  // Bridge bootstrap-nursery: minimum authenticated mesh peers a node must hold
  // to honour a GRADUATED_CLOSE_CODE (4200) without reconnecting. Below this we
  // treat graduation as a misjudgement and reconnect normally. A graduated node
  // re-dials the bridge if its bound-peer count later falls below this floor.
  graduationMeshFloor = 3,
  // 4.140.0: how long the last peer-list is kept for a kernel handler that
  // registers after it arrived (see composite.onPeerList below).
  peerListReplayMs = 60_000,
  // R4 serve floor (4.172.0, David 2026-12-11: "keep the gate only for nodes with less than two
  // mesh links"). Two bound mesh peers is redundancy: a node can pass a message on by a way other
  // than the one it came in. Decoupled from graduationMeshFloor (3), which still governs when a
  // node lets its bridge socket go. Issue 78: at 3, a host in a three-host region held only two
  // peers, declined every walk, and walks bounced past the one capable host to the bridge.
  serveMeshFloor = 2,
  graduationRecheckMs = 5000,
  // BOUNDED MESH DEGREE (4.95.0). Null/absent ⇒ the mesh keeps a channel to
  // every peer it hears about, which is what every browser and relay wants and
  // what this transport has always done. A BRIDGE passes { maxPeers: N } to be
  // a mediocre node on its WebRTC side too: measured 2026-09-24, the west
  // production bridge held ONE inbound WebSocket and SEVEN WebRTC peers, and
  // BRIDGE_MAX_PEERS governed only the first number. See mesh_degree.js.
  meshDegree = null,
  // 4.107.2: bind deadline for EVERY mesh channel (ms). Default 30 s; 0 = off.
  meshBindDeadlineMs = undefined,
  // CHANNEL LEDGER (Hold-and-Fill v0.5 row 3, axona-docs 4334504). One record
  // per RTCPeerConnection and one per bound identity, with the counts the
  // design bounds (C_phys, C_inbound, P_pending). Bookkeeping and a predicate:
  // it dials nothing, closes nothing, and with the default `enforce: false`
  // refuses nothing — a would-be refusal is counted so the fleet can be
  // measured before any bound is believed. `null` (default) = on with the
  // design's first values; an object overrides them (`enforce: true` turns
  // the predicate into a refusal); `false` = off. See channel_ledger.js.
  meshLedger = null,
  // TWO POOLS (G4 of the two-pool packet, axona-docs ca52384). `null`
  // (default) = NOT ARMED: one admitted table, the ledger's direction-only
  // predicate, no class on any channel — byte-identical to 4.113.0. An
  // object is validated by makePoolProfile (it throws on an infeasible
  // profile, nothing is trimmed) and arms the class bounds M / I / H on the
  // ledger, the M cap in the kernel, and the class surfaces the kernel reads
  // (classOf, reclass, poolProfile). See pool_profile.js.
  meshPools = null,
  // Peer-relayed signaling (bridgeless connect).  When true (the default as of
  // kernel v2.19.0, after the end-to-end verification in Peer-Relayed-Signaling
  // §8d), sendSignal prefers routing SDP/ICE through the mesh (via an AxonaPeer
  // relay registered with setSignalRelay) over the bridge, and connectViaRelay()
  // forms a new WebRTC edge to a nodeId without the bridge — driven autonomously
  // by AxonaPeer._considerCandidate on peer discovery.  Pass `false` to pin the
  // legacy bridge-only behaviour (the bridge bootstrap path is unaffected either
  // way: it signals by 3-char connId, which is not a hex nodeId, so the relay
  // sink never intercepts it).  Design:
  // axona-docs/implementation/Peer-Relayed-Signaling-v0.1.md.
  meshRelay = true,
  // TURN credential refresh timings (kernel 4.60.x). Literal defaults; the
  // refresh code aliases these below. Overridable for tests and ops tuning.
  turnRefreshSafetyMs         = 5 * 60 * 1000,   // fire this long before the credential's expiry
  turnRefreshReplyMs          = 20 * 1000,       // per-attempt wait for the bridge's `turn` reply
  turnRefreshMaxTries         = 3,               // in-band attempts before graceful deferral
  turnRefreshSendErrBackoffMs = 5 * 1000,        // re-arm this long after a send error
  // REF-1.1 S4a — Boundary-2 frame-contract registry, SHADOW MODE, DEFAULT-OFF.
  // When true, the transport builds a Boundary-2 registry and OBSERVES a certified
  // snapshot beside the bridge auth (hello/hello-ack), session (welcome), and
  // CAP_ATTEST notification handlers — never mutating, suppressing, or reordering
  // them. With the runtime shadow flag off (the default) observe() is a no-op, so
  // flag-off is byte-identical. Dispatch is NOT migrated.
  frameRegistry = false,
  // Socket-is-bootstrap v0.5 (axona-docs 7a27d24, § Mixed versions): a MESH
  // WITHOUT AN UPSTREAM SOCKET, for a seed bridge that has no bridge above it
  // (B1) and whose only signalling domain is its own door. No socket is
  // opened, start() waits on no handshake, and signalling for a non-hex
  // peer id goes to the door sink (setDoorSignalSink) or is dropped. Every
  // other consumer leaves this false and is byte-identical.
  meshOnly = false,
} = {}) {
  if (meshOnly && bridgeUrl == null) bridgeUrl = 'ws://mesh-only.invalid';   // never dialled; see openSocket
  if (typeof bridgeUrl !== 'string' || !/^wss?:\/\//.test(bridgeUrl)) {
    throw new TransportError(ErrorCodes.TRANSPORT_NOT_STARTED,
      'webTransport: bridgeUrl must be a ws:// or wss:// URL',
      { context: { bridgeUrl } });
  }
  if (!identity || !isHexId(identity.id)) {
    throw new TransportError(ErrorCodes.TRANSPORT_NOT_STARTED,
      'webTransport: identity must have a 66-char hex id',
      { context: { hasId: !!identity?.id } });
  }
  // axona/4 — the authenticated handshake signs with the identity's
  // key, so when autoHandshake is on we need a usable signer + pubkey.
  // Fail fast and clearly rather than silently producing unauthenticable
  // hellos that the network will reject.
  if (autoHandshake) {
    if (typeof identity.sign !== 'function' || typeof identity.pubkeyHex !== 'string'
        || identity.pubkeyHex.length !== 64) {
      throw new TransportError(ErrorCodes.TRANSPORT_NOT_STARTED,
        'webTransport: identity must expose sign() + pubkeyHex (64-hex) for the ' +
        'authenticated handshake (axona/4); pass the full deriveIdentity() result',
        { context: { hasSign: typeof identity?.sign, pubkeyLen: identity?.pubkeyHex?.length } });
    }
  }
  const WSImpl = WebSocketImpl ?? globalThis.WebSocket;
  if (typeof WSImpl !== 'function') {
    throw new TransportError(ErrorCodes.TRANSPORT_NOT_STARTED,
      'webTransport: no WebSocket implementation available',
      { context: {} });
  }

  // Internal canonical form is BigInt; identity.id stays hex (user-facing
  // display + wire form).  `localNodeIdHex` is used only for hello/hello-ack
  // wire payloads and for the bridge's setMyId signaling-channel id.
  const localNodeIdHex = identity.id;
  const localNodeIdBig = fromHex(identity.id);

  // ── 1. Bridge WebSocket connection ───────────────────────────────
  //
  // The WebSocket carries:
  //   (a) signaling frames (peer-list, peer-joined, peer-left,
  //       opaque `signal` payloads relaying SDP / ICE between
  //       browser peers) — consumed by MeshManager
  //   (b) Axona wire frames addressed to the bridge's own embedded
  //       peer — consumed by BridgeTransport
  //
  // We construct the socket here and route inbound messages to the
  // appropriate sub-transport based on the frame's `type` field.

  let socket = null;
  let socketOpen = false;
  const socketEvents = {
    open:  new Set(),
    close: new Set(),
  };

  function openSocket() {
    if (socket) return;
    if (meshOnly) return;   // socket-is-bootstrap v0.5: no upstream socket on a mesh-only transport
    try {
      socket = new WSImpl(bridgeUrl);
    } catch (err) {
      // Synchronous construction failure (bad state, resource exhaustion):
      // treat like a failed attempt and keep the backoff chain alive.
      socket = null;
      log('bridge-socket-create-failed', { err: String(err?.message || err).slice(0, 120) });
      setBridgeState('disconnected');
      scheduleReconnect();
      return;
    }
    const sock = socket;
    // A failed HTTP upgrade — e.g. a proxy answering 502 while the bridge
    // container is still booting — surfaces as an 'error' EVENT, not a close.
    // In Node's `ws` an unlistened 'error' THROWS out of the emitter; that
    // escaped here as an uncaughtException, aborted before 'close' could fire,
    // and left `socket` non-null — so scheduleReconnect never ran and every
    // prod relay wedged in state=connecting after a bridge-only restart
    // (2026-07-09). Listening is the fix: ws then proceeds to its normal
    // 'close', which drives the backoff chain. The delayed fallback below
    // covers any implementation that fires 'error' without a 'close' for a
    // never-opened socket (guards make it a no-op when close did arrive).
    socket.addEventListener('error', (ev) => {
      const msg = ev?.message || ev?.error?.message || 'socket error';
      log('bridge-socket-error', { err: String(msg).slice(0, 120) });
      if (!socketOpen) {
        const fb = setTimeout(() => {
          if (socket === sock && !socketOpen && !stopped) {
            socket = null;
            setBridgeState('disconnected');
            scheduleReconnect();
          }
        }, 1000);
        if (typeof fb?.unref === 'function') fb.unref();   // never hold the process open
      }
    });
    socket.addEventListener('open', () => {
      socketOpen = true;
      graduated = false;
      releasedBridgeId = null;
      stopGraduationWatch();
      log('bridge-socket-open', { bridgeUrl });
      setBridgeState('connecting');
      if (autoHandshake) {
        // (a) WebSocket-level version gate: the bridge requires
        // {type:'client-hello', version} as the FIRST raw frame, before
        // any axona payloads.  Sent here on every (re)open so reconnect
        // re-clears the gate without bespoke caller logic.
        try {
          socket.send(JSON.stringify({
            type:          'client-hello',
            version:       peerVersion || KERNEL_VERSION,
            wireVersion:   WIRE_VERSION,   // major-compat axis; the bridge gate
                                           // rejects a mismatched major (4426)
            kernelVersion: KERNEL_VERSION, // exact kernel build; lets a bridge
                                           // enforce a MIN_KERNEL_VERSION floor
                                           // (STRICT_VERSION island) independent
                                           // of the app's own `version`
            // Row 2b (Hold-and-Fill v0.5, axona-docs 4334504): the hex nodeId
            // this peer will AUTHENTICATE AS on hello-ack. The bridge sends
            // its peer-list on admission, before hello-ack binds the nodeId,
            // so its same-region anchor affinity can only see the region
            // through this field. It is a CLAIM, unauthenticated: the bridge
            // (2.145.0+row 2) reads it as an anchor-selection / list-order
            // hint and for nothing else; binding, graduation region and
            // custody read the bound identity. A bridge without row 2
            // ignores an unknown field.
            nodeId:        localNodeIdHex,
            ...(meshRelay ? { capabilities: ['mesh-relay'] } : {}),
            // 4.108.0: a graduate back for a credential only. A bridge that
            // understands it (2.155.0) sends welcome with the credential, no
            // peer-list, no announce, and releases the socket with 4200.
            ...(turnOnlyRedial ? { intent: 'turn-refresh' } : {}),
          }));
        } catch (err) {
          log('auto-handshake-client-hello-failed', { err: err.message });
        }
        // (c) Bridge ping/pong heartbeat + stale detection.
        startBridgePingLoop();
        startStaleChecker();
      }
      for (const h of socketEvents.open) try { h(); } catch (e) { log('open-handler-threw', { err: e.message }); }
    });
    socket.addEventListener('close', (ev) => {
      // 4.161.0 (Connection-Headroom v0.6, Aster 30837d12 point 3): a door
      // retry lives only while THIS bootstrap socket does. Its close (a
      // release, a reconnect, a new door epoch) cancels every pending retry.
      try { mesh.cancelBootRetries?.(); } catch { /* mesh not yet built */ }
      socketOpen = false;
      stopBridgePingLoop();
      const code = ev && typeof ev.code === 'number' ? ev.code : null;
      log('bridge-socket-close', { code });
      bridge.handleConnClosed();
      // Close a Retired Socket (4.136.0): the identity this socket was bound
      // to, read before it is cleared, so the 4200 branch below can ask
      // whether the WebRTC channel to THIS bridge is bound.
      const bridgeIdAtClose = bridgeNodeIdBig;
      // Allow the persistent hello handler to re-bind on the next open.
      bridgeNodeIdBig   = null;
      bridgeServerNonce = null;   // fresh nonce per (re)connection
      if (code === UPGRADE_CLOSE_CODE) {
        // Version-gate rejection — reconnecting would just fail again.
        stopped = true;
        stopStaleChecker();
        setBridgeState('upgrade-required', (ev && ev.reason) || 'client out of date');
      } else if (code === GRADUATED_CLOSE_CODE && (meshBoundCount() >= graduationMeshFloor || bridgeChannelBound(bridgeIdAtClose))) {
        // Bootstrap-nursery graduation: we're meshed, so keep the WebRTC mesh
        // and DON'T reconnect — freeing the bridge slot for a newcomer. A
        // watchdog re-dials if the mesh thins. (If we weren't actually meshed,
        // this branch is skipped and we reconnect below — self-correcting.)
        //
        // Close a Retired Socket (4.136.0, David 2026-11-12): a bridge closes
        // the socket as soon as the WebRTC channel to it has replaced it. The
        // channel then IS the relation, whatever the size of the mesh, so a
        // 4200 with that channel bound is a release too. The watch below
        // re-dials only when that channel is gone AND the mesh is thin: the
        // socket exists only while there is no channel to carry the relation.
        stopStaleChecker();
        graduated = true;
        releasedBridgeId = bridgeChannelBound(bridgeIdAtClose) ? bridgeIdAtClose : null;
        setBridgeState('graduated', (ev && ev.reason) || 'meshed — released by bridge');
        log('bridge-graduated', { meshPeers: meshBoundCount() });
        armGraduationWatch();
      } else if (!stopped && reconnect && autoHandshake) {
        setBridgeState('disconnected');
        scheduleReconnect();
      } else {
        stopStaleChecker();
        setBridgeState('disconnected');
      }
      // Drop the dead socket reference so openSocket() (called by the
      // reconnect path) can create a fresh one — its `if (socket) return`
      // guard would otherwise block reconnection.
      socket = null;
      turnOnlyRedial = false;   // 4.108.0: the credential-only re-dial ends with its socket
      for (const h of socketEvents.close) try { h(ev); } catch (e) { log('close-handler-threw', { err: e.message }); }
    });
    socket.addEventListener('message', (ev) => {
      let frame;
      // The bridge socket carries the same Axona wire codec as the WebRTC data
      // channels (mesh.js) and the bridge itself (server.js): BigInt as "<digits>n",
      // Set as array. Until 4.87.0 this path used vanilla JSON, so every BigInt the
      // bridge sent (route_msg, find_closest_set, lookahead_probe ids and distances)
      // reached its handler as a string and was rejected, and no BigInt body could be
      // sent to a bridge at all. Invisible while no client routed to or through a
      // bridge; 4.86.0 made the bridge a routing peer (GH #69 follow-up).
      try { frame = JSON.parse(ev.data, bigintReviver); }
      catch (err) {
        log('bridge-frame-parse-failed', { err: err.message });
        return;
      }
      // Two upstream consumers:
      if (frame && frame.type === 'axona') {
        bridge.handleIncoming(frame.payload);
      } else {
        // Everything else (peer-list, peer-joined, signal, welcome, …)
        // is signaling — feed MeshManager.  The MeshManager's existing
        // surface uses callbacks rather than a single ingest entrypoint,
        // so the orchestrator below installs the relevant handlers.
        signaling.dispatch(frame);
      }
    });
  }

  function sendToBridge(msg) {
    if (!socket || !socketOpen) {
      throw new TransportError(ErrorCodes.TRANSPORT_CHANNEL_CLOSED,
        'webTransport: bridge socket not open');
    }
    socket.send(JSON.stringify(msg, bigintReplacer));
    return true;
  }

  // ── 2. MeshManager (handles WebRTC + signaling) ──────────────────

  // MeshManager calls sendSignal(toPeerId, payload) with two args when
  // it has SDP offers, answers, or ICE candidates for a remote peer.
  // Wrap them in the bridge's `signal` envelope so the bridge can
  // route the payload to the destination peer.  Pattern matches
  // axona-peer/src/client.js's MeshManager setup verbatim.
  // Peer-relayed signaling: an AxonaPeer registers its routed-delivery sink
  // here via composite.setSignalRelay().  When meshRelay is enabled and the
  // destination is a nodeId (hex meshId — the bridgeless connectViaRelay
  // path uses nodeIds as meshIds, whereas the bridge path uses 3-char
  // connIds), we offer the frame to the relay first; it returns true if it
  // took ownership (will route through the mesh), else we fall back to the
  // bridge.  Pure bridge behaviour is preserved when meshRelay is off.
  let signalRelay = null;
  // Socket-is-bootstrap v0.5 (§ Signalling domains, the SINK): a bridge's own
  // door is a signalling domain of its own. Frames for a peer id that is not
  // a hex nodeId (so not the relayed path) are offered to this sink first;
  // it returns true when it owns the key (a door key `d<epoch>:<connId>`),
  // false to fall through to the upstream socket as before. Null = no door.
  let doorSignalSink = null;
  // Signaling-path telemetry (W1): how often WebRTC signaling rides the mesh
  // (peer-relayed, bridge untouched) vs falls back to the bridge. Message-level
  // counts show load split; the distinct-peer sets approximate how many *links*
  // were established each way (a healthy dense mesh should signal almost every
  // post-bootstrap edge peer-to-peer, leaving the bridge only genuinely new
  // joiners + NAT/ICE failures). Pure measurement — no behaviour change.
  const signalStats = { meshMsgs: 0, bridgeMsgs: 0, dropMsgs: 0, meshPeers: new Set(), bridgePeers: new Set() };
  // The obligation reader AxonaPeer installs through setObligedPeers(). Null
  // until then, and null is "cannot say" — never "no obligations". See the
  // isProtected resolver below for why that distinction decides a live channel.
  let obligedPeersFn = null;

  // Filled in right after the WebRTCTransport is constructed; the mesh degree
  // resolver closes over it. See the note on `degree` below.
  let webrtcRef = null;
  /** Row 12: kernel handlers for the bridge `peer-list` sample (composite.onPeerList). */
  const peerListHandlers = new Set();
  // 4.140.0: the most recent list handed to the handlers, and when. THE ORDER
  // connect() RUNS IN makes this necessary: `await transport.start()` and then
  // `await peer.start()`. The bridge sends its ONE peer-list on admission,
  // during transport.start; the peer registers its handler in peer.start. So
  // the kernel never saw the list, and the bootstrap-sample dial (4.135.0)
  // never ran. Measured on testnet 2026-11-13: an observer registered before
  // start saw a list with 1 graduated id, the peer counted 0 offers, and the
  // same list replayed to the peer bound that node within 6 s.
  let lastPeerList = null;   // { list: string[], at: number }
  // G4: the profile is built (and refused) HERE, before the mesh or any cap
  // consumer exists; a ledger turned off cannot carry pools.
  const poolProfile = meshPools ? makePoolProfile(meshPools) : null;
  if (poolProfile && meshLedger === false) throw new PoolProfileError('meshLedger', 'the pools need the channel ledger; meshLedger: false cannot carry them');
  const ledgerOpt = (meshLedger === false) ? false
    : { ...(meshLedger && typeof meshLedger === 'object' ? meshLedger : {}), ...(poolProfile ? { pools: poolProfile } : {}) };
  const mesh = new MeshManager({
    // THE KEYSPACE REGION COMES FROM THE AUTHENTICATED nodeId, NOT THE
    // SIGNALLING ID (4.96.0 — this was wrong in 4.95.0 and the cap could never
    // fire because of it).
    //
    // A mesh peerId is the BRIDGE'S CONNECTION HANDLE: server.js mints it as
    // `c${(++connSeq).toString(36)}` and puts those handles in peer-list. So
    // `c17` is a peerId, and 4.95.0 read its region as
    // `isHexId(id) ? id.slice(0,2) : null` — null for every peer, for ever.
    // selectMeshRetire filters on a non-null region, so the eligible set was
    // always empty, it always returned null, and nothing was ever retired. The
    // west production bridge sat at 40 open channels against a trigger of 18.
    // I had generalised the bridge's note that the v1.1 cutover carries 66-char
    // hex nodeIds "in every hello/hello-ack/peer-list envelope" to the IDS
    // INSIDE peer-list, which are connection handles, and wrote the claim into
    // a comment instead of reading the line that builds the array.
    //
    // The binding we actually want already exists: bindPeer(nodeId, meshId)
    // records it at authentication and `nodeIdFor(meshId)` reads it back. That
    // also makes "never retire an unauthenticated peer" REAL rather than
    // accidental — before this, every peer looked unauthenticated.
    //
    // Late-bound on purpose: the WebRTCTransport is constructed AFTER this
    // manager (it takes the manager as an argument), so the resolver closes
    // over a reference filled in below.
    ledger: ledgerOpt,
    bindDeadlineMs: meshBindDeadlineMs,
    degree: meshDegree
      ? {
          regionOf: (meshId) => {
            try {
              const n = webrtcRef?.nodeIdFor?.(meshId);
              return (typeof n === 'bigint') ? toHex(n).slice(0, 2).toLowerCase() : null;
            } catch { return null; }
          },
          // WHICH CHANNELS CARRY A DUTY (4.97.0). Both council reviewers
          // required this before the cap runs again: a `protected` set that
          // nothing populates is not protection, and retirement was choosing
          // blind to topic roots, upstream links and standby election peers.
          //
          // The chain is channel → authenticated node → obligation:
          //   meshId --nodeIdFor--> nodeId --obligedPeers--> duty?
          // Both halves matter. The first is the binding that 4.95.0 got wrong
          // by reading the signalling id; the second is the kernel's answer.
          //
          // FAIL CLOSED, DELIBERATELY. If the provider is absent, throws, or
          // returns a non-Set, this reports PROTECTED — "cannot say" is not
          // "no duty", and the cost of the safe answer is a channel we keep.
          // The cost of the unsafe one is a dropped obligation on a live
          // bridge. Same for a peer whose binding is missing: an unresolvable
          // channel cannot be shown to be spare.
          //
          // REBINDING IS HANDLED BY CONSTRUCTION: protection follows the
          // nodeId, not the channel, so a peer that re-opens under a new
          // meshId is protected on its next enforcement pass without any
          // bookkeeping here.
          isProtected: makeProtectionResolver({
            transport: () => webrtcRef,
            provider:  () => obligedPeersFn,
          }),
          ...meshDegree,
        }
      : null,
    sendSignal: (toPeerId, payload) => {
      // Signal trace (4.120.0): which path each offer and answer took — the
      // mesh relay, the door, the bridge, or nowhere. Candidates are not
      // traced (one line per candidate would swamp the log).
      const traced = payload && (payload.kind === 'sdp-offer' || payload.kind === 'sdp-answer');
      const trace = (path) => { if (traced) log('signal-path', { to: toPeerId, kind: payload.kind, attempt: payload.attempt ?? null, path }); };
      if (meshRelay && typeof signalRelay === 'function' && isHexId(toPeerId)) {
        let took = false;
        try { took = signalRelay(toPeerId, payload) === true; }
        catch (err) { log('signal-relay-threw', { to: toPeerId, err: err.message }); }
        if (took) { signalStats.meshMsgs++; signalStats.meshPeers.add(toPeerId); trace('mesh-relay'); return; }
      }
      // 4.163.0 (Bridge-Return v0.4 5.2): a key minted by a return session
      // leaves through THAT session's socket and no other. With the session
      // over the signal is not sent: it never falls through to the primary
      // socket, whose bridge issued a different set of handles.
      if (isReturnKey(toPeerId)) {
        const sent = returnSignalOut(toPeerId, payload);
        if (sent) { signalStats.returnMsgs = (signalStats.returnMsgs ?? 0) + 1; trace('return'); return; }
        signalStats.dropMsgs++; trace('dropped');
        return false;
      }
      if (typeof doorSignalSink === 'function' && !isHexId(toPeerId)) {
        let took = false;
        try { took = doorSignalSink(toPeerId, payload) === true; }
        catch (err) { log('door-signal-sink-threw', { to: toPeerId, err: err.message }); }
        if (took) { signalStats.doorMsgs = (signalStats.doorMsgs ?? 0) + 1; trace('door'); return; }
      }
      if (!socketOpen) {
        signalStats.dropMsgs++;
        log('signal-drop-no-bridge', { to: toPeerId });
        trace('dropped');
        // 4.162.0: say so. The mesh ends an OFFER that never left as
        // 'not-sent' at once; before, it waited 30 s and the kernel counted a
        // negotiation timeout against a node that was never asked.
        return false;
      }
      try {
        sendToBridge({ type: 'signal', to: toPeerId, payload });
        signalStats.bridgeMsgs++; signalStats.bridgePeers.add(toPeerId);
        trace('bridge');
      } catch (err) {
        log('signal-send-failed', { to: toPeerId, err: err.message });
        trace('send-failed');
        // 4.162.0 (Aster a14617db): a send that threw did not leave either.
        // Answer false, as for the no-path drop above, so the mesh ends the
        // offer as 'not-sent' instead of holding it to its deadline and
        // charging the far node for a local failure.
        signalStats.dropMsgs++;
        return false;
      }
    },
    log,
  });

  // Socket-is-bootstrap v0.5 (axona-docs 7a27d24): a bridge that offers its
  // own reserved connection id (`c-self-<epoch>`) in the peer-list speaks
  // attempt-id signalling on that session, and so must we: a frame on that
  // key without an attempt id is dropped, never accepted as legacy.
  mesh.setAttemptPolicy?.({ requireFor: (id) => typeof id === 'string' && (id.startsWith(RESERVED_BRIDGE_ID_PREFIX) || (isReturnKey(id) && returnHandleOf(id).startsWith(RESERVED_BRIDGE_ID_PREFIX))) });

  // REF-1.1 S4a — Boundary-2 observers (SHADOW, DEFAULT-OFF). Built once, only
  // under the `frameRegistry` flag. `b2observe(wire, connId, body)` is a pure
  // side-channel called BEFORE each unchanged notification handler: with the
  // runtime shadow flag off it returns immediately (byte-identical), and it never
  // receives or alters the handler. `connId` is the ACTUAL channel/session scope
  // at each site (the bridge connId / mesh id); observation is stateless, so the
  // fixed BRIDGE_CONN_ID sentinel reused across reconnects carries no state.
  // F2: bounded trace ring (Boundary-1 parity) — drop-oldest at 1024, never grows
  // unbounded across reconnect/session traffic for the transport lifetime.
  const B2_TRACE_CAP = 1024;
  const b2traces = [];
  const b2 = frameRegistry ? makeBoundary2Observers({ sink: (r) => { if (b2traces.length >= B2_TRACE_CAP) b2traces.shift(); b2traces.push(r); } }) : null;
  const b2observe = b2 ? (wire, connId, body) => b2.observe(wire, connId, body) : () => {};

  // REF-1.1 S4b increment 2 — Boundary-3 observers (SHADOW, DEFAULT-OFF), same
  // discipline as Boundary-2: a pure side-channel called BEFORE each unchanged
  // signalling / mesh-auth handler, never receiving or altering it. Flag-off it is a
  // no-op (byte-identical). `scope` is the ACTUAL channel identity the observation
  // ran under — the signalling peer `from` for a signal, the meshId for mesh auth —
  // stamped onto each trace and, where the row projects it, certified under its
  // declared meta key. Bounded trace ring (drop-oldest 1024, Boundary-2 parity).
  const B3_TRACE_CAP = 1024;
  const b3traces = [];
  const b3 = frameRegistry ? makeBoundary3Observers({ sink: (r) => { if (b3traces.length >= B3_TRACE_CAP) b3traces.shift(); b3traces.push(r); } }) : null;
  const b3observe = b3 ? (wire, scope, body) => b3.observe(wire, scope, body) : () => {};
  // S4c increment 2: Boundary-4 (bridge administration). Only the THREE kernel-ingested
  // frames are wired — version-gate / pong / turn in signaling.dispatch below (the four
  // peer-SENT frames are ingested by the bridge server, out of kernel scope). B4 rows
  // carry no meta leg, so scope is null (session-wide admin, no per-frame subject).
  const B4_TRACE_CAP = 1024;
  const b4traces = [];
  const b4 = frameRegistry ? makeBoundary4Observers({ sink: (r) => { if (b4traces.length >= B4_TRACE_CAP) b4traces.shift(); b4traces.push(r); } }) : null;
  const b4observe = b4 ? (wire, scope, body) => b4.observe(wire, scope, body) : () => {};

  // Signaling-frame dispatcher.  Bridge frames carry payloads addressed
  // to the local node's MeshManager so it can drive the WebRTC layer
  // (peer discovery + SDP/ICE relay).  The mapping from bridge frame
  // type → MeshManager method mirrors axona-peer/src/client.js's
  // onBridgeMessage switch — keep these in sync or peers will never
  // negotiate a data channel.
  const signaling = {
    dispatch(frame) {
      if (!frame || typeof frame !== 'object') return;
      const t = frame.type;
      switch (t) {
        case 'welcome':
          b2observe('welcome', frame.connId, frame);   // S4a shadow (no-op unless flag on)
          // Bridge greeting (myConnId, server version, optional TURN
          // credentials).  composite.start has already called
          // mesh.setMyId(localNodeIdHex); here we just thread the TURN
          // config through to the mesh BEFORE peer-list arrives so the
          // RTCPeerConnections built by _initiateTo can relay through
          // it.  Mirrors axona-peer/src/client.js's `case 'welcome'`.
          if (typeof mesh.setTurnConfig === 'function') {
            try { mesh.setTurnConfig(frame.turn ?? null); }
            catch (err) { log('turn-config-failed', { err: err.message }); }
          }
          // Re-dial before this credential's TTL lapses so a long-lived or
          // graduated node never strands itself with an expired TURN credential
          // (2026-08-06 prod: expired creds → relay allocations refused →
          // replicate-all-failed). No-op if the welcome carried no TURN config.
          scheduleTurnRefresh(frame.turn ?? null);
          // Capture welcome for observability (consumers read it via
          // transport.bridgeInfo + onWelcome) — connId, the bridge's
          // package version, and its kernel version for the UI's
          // version row.
          socketRtt = null;
          try { bridge.resetRtt(); } catch { /* measurement only */ }   // a new socket is a new channel instance: it starts cold (4.148.0)
          bridgeInfo = {
            connId:        frame.connId ?? null,
            version:       frame.version ?? null,
            kernelVersion: frame.kernelVersion ?? null,
            turn:          !!frame.turn,
          };
          // axona/4 — the bridge mints a fresh per-connection nonce in
          // welcome; it (with the connId) is the bridge-link channel
          // binding value both sides fold into their signed hello.
          bridgeServerNonce = (typeof frame.serverNonce === 'string') ? frame.serverNonce : null;
          for (const h of welcomeHandlers) {
            try { h(bridgeInfo); } catch (e) { log('welcome-handler-threw', { err: e.message }); }
          }
          log('bridge-welcome', {
            connId:  frame.connId,
            version: frame.version,
            turn:    !!frame.turn,
          });
          // 4.108.0: the credential-only re-dial has what it came for. Release
          // the socket ourselves with the graduation code so the close handler
          // takes the graduated branch; a 2.155.0 bridge closes it the same
          // way a moment later and the second close is a no-op. The close is
          // deferred one macrotask so the welcome handlers above finish first.
          if (turnOnlyRedial) {
            log('turn-refresh-redial-complete', { turn: !!frame.turn, meshPeers: meshBoundCount() });
            const s = socket;
            setTimeout(() => { if (s && s === socket && socketOpen) { try { s.close(GRADUATED_CLOSE_CODE, 'turn credential refreshed; returning to graduated'); } catch { /* close handler runs either way */ } } }, 0);
          }
          return;
        case 'turn':
          b4observe('turn', null, frame);   // S4c shadow (no-op unless flag on)
          // In-band credential refresh: the bridge's reply to a turn-refresh
          // request (see requestTurnRefreshInBand). Install the fresh credential
          // and reschedule — no socket or mesh change. Distinct from `welcome`
          // so it never re-runs welcome's connId/nonce/handshake bookkeeping.
          applyTurnFrame(frame.turn ?? null);
          return;
        case 'peer-list': {
          b3observe('peer-list', null, frame);   // S4b shadow (no-op unless flag on)
          // 4.108.0: a credential-only re-dial dials nobody. A bridge without
          // the intent still sends its list; the mesh never sees it, so no
          // duplicate channel to a peer this node already holds is opened.
          if (turnOnlyRedial) {
            log('peer-list-ignored-turn-refresh', { peers: Array.isArray(frame.peers) ? frame.peers.length : 0 });
            return;
          }
          const peers = Array.isArray(frame.peers) ? frame.peers : [];
          // P1.a (axona-docs c7b0230): a bridge may add `graduated`, a sample of
          // 66-hex ids it graduated off its door. The ids reach the row-12
          // handlers, which nominate them as source `directory`; they NEVER
          // reach mesh.onPeerList, because an id is not a connection handle
          // (Orion, MPSH-3) and the fill dials nominations under its budget.
          const graduated = sanitizeGraduatedSample(frame.graduated);
          if (graduated.length) log('peer-list-graduated', { offered: Array.isArray(frame.graduated) ? frame.graduated.length : 0, kept: graduated.length });
          const forHandlers = graduated.length ? peers.concat(graduated) : peers;
          lastPeerList = { list: forHandlers.slice(), at: Date.now() };
          for (const h of peerListHandlers) { try { h(forHandlers.slice()); } catch { /* a kernel handler that throws does not stop the bootstrap */ } }   // row 12: the directory sample
          if (typeof mesh.onPeerList === 'function') {
            return mesh.onPeerList(peers);
          }
          break;
        }
        case 'peer-joined':
          b3observe('peer-joined', frame.peerId, frame);   // S4b shadow
          if (typeof mesh.onPeerJoined === 'function' && typeof frame.peerId === 'string') {
            return mesh.onPeerJoined(frame.peerId);
          }
          break;
        case 'peer-left': {
          b3observe('peer-left', frame.peerId, frame);   // S4b shadow
          // Departure hint (#364-B): a bridge that knows the departed
          // connection's authenticated nodeId includes it — purge the node's
          // pub/sub ghosts via the standard peer-died path. Guarded inside
          // reportPeerDeparted: ignored whenever we hold a live channel to
          // the subject (see the method's comment for why that keeps the
          // hint safe once large-network nodes drop bridge sockets while
          // staying valid mesh members). Additive + optional: old bridges
          // send no nodeId and this clause is a no-op.
          if (typeof frame.nodeId === 'string' && /^[0-9a-f]{6,}$/i.test(frame.nodeId)) {
            try { webrtc.reportPeerDeparted(BigInt('0x' + frame.nodeId)); } catch { /* malformed hint */ }
          }
          if (typeof mesh.onPeerLeft === 'function' && typeof frame.peerId === 'string') {
            return mesh.onPeerLeft(frame.peerId);
          }
          break;
        }
        case 'signal':
          b3observe('signal', frame.from, frame.payload);   // S4b shadow — body is frame.payload (kind/sdp|candidate); scope = signalling peer `from`
          if (typeof mesh.onSignal === 'function' && typeof frame.from === 'string') {
            return mesh.onSignal(frame.from, frame.payload);
          }
          break;
        case 'pong':
          b4observe('pong', null, frame);   // S4c shadow
          bridge._emitPingTraffic('recv');
          // RTT + liveness: the bridge echoes the ping's `t` timestamp.
          recordPong(frame.t);
          return;
        case 'version-gate':
          b4observe('version-gate', null, frame);   // S4c shadow
          // Version-gate announcement — no action needed.
          return;
      }
      log('bridge-frame-unhandled', { type: t });
    },
  };

  // ── 3. WebRTCTransport over the mesh ─────────────────────────────

  const webrtc = new WebRTCTransport({
    mesh,
    localNodeId: localNodeIdBig,
    log,
  });
  webrtcRef = webrtc;   // completes the late binding the degree resolver closes over

  // ── 4. BridgeTransport over the WebSocket ────────────────────────

  const bridge = new BridgeTransport({
    localNodeId: localNodeIdBig,
    sendToBridge: (msg) => sendToBridge(msg),
    isBridgeOpen: () => socketOpen,
    log,
  });

  // ── 5. CompositeTransport — public surface ───────────────────────

  const composite = new CompositeTransport({ localNodeId: localNodeIdBig, log });
  composite.addSubtransport(bridge);   // bridge is the single-peer fast-path
  composite.addSubtransport(webrtc);   // WebRTC for everyone else

  // REF-1.1 E2.2 — the Boundary-2 registration DOOR (transport hello / hello-ack /
  // cap-attest). Built UNCONDITIONALLY (mirrors AxonaManager._frameDoor) so
  // registerFrame always has its registry on the default path — gating it on the
  // observe flag would make registerFrame throw on construct. Registration + dispatch
  // only: OBSERVATION stays with the b2observe side-channel below (the B2 handler arg
  // order is (connId, body), which the wrap's payload model does not fit — S4a chose
  // observeShape for exactly that reason), and the registry carries no mintLive, so the
  // wrap is an unbranded no-op flag-on and byte-identical dispatch flag-off.
  composite._b2door = buildBoundary2Registry({ enabled: shadowEnabled });
  // REF-1.1 E2.3: the Boundary-3 door for the two webrtc mesh-base-auth notifications
  // (hello, hello-sig). Built unconditionally, same discipline as _b2door — the b3observe
  // side-channel keeps the (wire, fromConnId) scoping the wrap can't see; flag-off the
  // wrap is byte-identical. (mesh:signal, the routed B3 site, holds its own door on AxonaPeer.)
  composite._b3door = buildBoundary3Registry({ enabled: shadowEnabled });

  // ── Bridge handshake state (auto-handshake path) ─────────────────
  //
  // The kernel's webTransport optionally drives the full bridge
  // admission sequence so consumers don't have to re-discover it.
  // Two layers:
  //
  //   (a) WebSocket-level version gate.  The bridge requires
  //       `{type:'client-hello', version}` as the FIRST raw frame on
  //       the socket — before any axona payloads.  Send it once on
  //       open.
  //
  //   (b) Application-level hello / hello-ack.  After admission the
  //       bridge sends an `axona`-framed `hello` carrying its own
  //       nodeId (hex on the wire).  On receipt: convert to BigInt,
  //       bridge.bindPeer(nodeIdBig, 'bridge') + reply with hello-ack
  //       carrying our own hex nodeId.
  //
  // composite.start() awaits both layers when autoHandshake is true.
  /** @type {bigint|null} */
  let bridgeNodeIdBig = null;
  let bridgeReadyResolve = null;
  let bridgeReadyReject  = null;
  const bridgeReady = new Promise((resolve, reject) => {
    bridgeReadyResolve = resolve;
    bridgeReadyReject  = reject;
  });
  // Suppress unhandled-rejection warnings for the no-op case
  // (autoHandshake === false → we resolve immediately below).
  bridgeReady.catch(() => {});

  // ── Connection state machine (v2.1 — reconnect + observability) ──
  //
  // bridgeState transitions, surfaced via onBridgeState(cb):
  //   'connecting'       socket opening / handshake in flight
  //   'open'             handshake complete + pongs flowing
  //   'stale'            open but no pong within BRIDGE_STALE_PONG_MS
  //   'disconnected'     socket closed, reconnect pending
  //   'upgrade-required' bridge rejected us with 4426 (no reconnect)
  let bridgeState      = 'disconnected';
  let bridgeInfo       = null;   // last welcome: { connId, version, kernelVersion, turn }
  let bridgeServerNonce = null;  // axona/4 — per-connection nonce from welcome
  let upgradeReason    = null;   // set when state === 'upgrade-required'
  let lastPongAt       = 0;
  let lastRtt          = null;
  let socketRtt        = null;   // the newest round trip measured on THIS socket; null on a new one (4.148.0)
  const rttBuffer      = [];
  let staleTimer       = null;
  let reconnectTimer   = null;
  let reconnectAttempt = 0;
  let stopped          = false;  // composite.stop() sets this — suppresses reconnect
  let graduated        = false;  // released by the bridge while meshed — no reconnect
  // Close a Retired Socket (4.136.0): the bridge whose channel was bound when
  // it released this socket, or null for a plain graduation. Read by the watch.
  let releasedBridgeId = null;
  // 4.108.0: a graduated node re-dialling ONLY for a fresh TURN credential. The
  // client-hello says so (`intent: 'turn-refresh'`), the peer-list — if a bridge
  // without the intent still sends one — is ignored, and the node returns to
  // graduated as soon as the welcome's credential is installed. Before this a
  // graduate re-dialled as a newcomer every TTL − safety (1 h 55 min), dialled
  // anchors it already held, and deduplicated the duplicates; two Windows
  // relays froze inside that dedup (2026-10-09).
  let turnOnlyRedial   = false;
  let graduationTimer  = null;   // watchdog: re-dial if the mesh thins post-graduation
  let turnRefreshTimer = null;   // fires before the TURN credential's TTL lapses
  let turnRefreshReplyTimer = null;  // awaits the bridge's in-band `turn` reply
  const stateHandlers   = new Set();
  const welcomeHandlers = new Set();

  function setBridgeState(next, detail) {
    if (next === 'upgrade-required') {
      upgradeReason = detail ?? upgradeReason;
      logUpgradeRequired(upgradeReason);
    }
    if (bridgeState === next) return;
    bridgeState = next;
    for (const h of stateHandlers) {
      try { h(next, detail); } catch (e) { log('bridge-state-handler-threw', { err: e.message }); }
    }
  }

  // axona/4 — surface "you must upgrade" loudly to the DEVELOPER CONSOLE
  // by default, not only through an app-wired onBridgeState handler.
  // The whole point of the gate is to help developers of apps we don't
  // control: when their build speaks an older protocol than the network
  // requires, the kernel itself prints an actionable, branded line so
  // it's obvious in DevTools without any app cooperation.  Fires once
  // per distinct reason.
  let _lastUpgradeLogged = null;
  function logUpgradeRequired(reason) {
    if (reason && reason === _lastUpgradeLogged) return;
    _lastUpgradeLogged = reason;
    const msg =
      `[axona] UPGRADE REQUIRED — this client could not join the network. ` +
      `It speaks protocol ${AUTH_PROTO} / kernel ${KERNEL_VERSION}, but the ` +
      `bridge rejected it${reason ? ` (${reason})` : ''}. ` +
      `Update @axona/protocol to the current release and reload.`;
    try {
      if (typeof console !== 'undefined' && console.error) console.error(msg);
    } catch { /* no console — ignore */ }
  }

  function recordPong(t) {
    lastPongAt = Date.now();
    if (typeof t === 'number') {
      lastRtt = Math.max(0, Date.now() - t);
      rttBuffer.push(lastRtt);
      if (rttBuffer.length > RTT_WINDOW) rttBuffer.shift();
      socketRtt = lastRtt;
      try { bridge.recordRtt(lastRtt); } catch { /* measurement only */ }
    }
    if (bridgeState === 'stale') setBridgeState('open');
  }

  function startStaleChecker() {
    if (staleTimer != null) return;
    staleTimer = setInterval(() => {
      if (bridgeState !== 'open' && bridgeState !== 'stale') return;
      if (lastPongAt === 0) return;
      const since = Date.now() - lastPongAt;
      if (since > BRIDGE_STALE_PONG_MS && bridgeState === 'open') {
        setBridgeState('stale');
      }
    }, 500);
    if (typeof staleTimer?.unref === 'function') staleTimer.unref();
  }
  function stopStaleChecker() {
    if (staleTimer != null) { clearInterval(staleTimer); staleTimer = null; }
  }

  /** Authenticated WebRTC mesh peer count — the graduation health signal. */
  function meshBoundCount() {
    try { return webrtc.boundPeers().length; } catch { return 0; }
  }
  /** Is the authenticated WebRTC channel to `id` (a bridge) bound right now? */
  function bridgeChannelBound(id) {
    if (typeof id !== 'bigint') return false;
    try { return webrtc.boundPeers().some((p) => p === id); } catch { return false; }
  }
  /** After graduation, watch the mesh; re-dial the bridge if it thins below the
   *  floor so a node never strands itself off the network. A node released
   *  with its channel to the bridge bound is not re-dialled while that channel
   *  lives: the channel carries the relation. */
  function armGraduationWatch() {
    if (graduationTimer != null) return;
    graduationTimer = setInterval(() => {
      if (stopped) { stopGraduationWatch(); return; }
      if (meshBoundCount() < graduationMeshFloor && !bridgeChannelBound(releasedBridgeId)) {
        stopGraduationWatch();
        graduated = false;
        releasedBridgeId = null;
        log('bridge-graduation-redial', { meshPeers: meshBoundCount(), floor: graduationMeshFloor });
        if (reconnect && autoHandshake) { setBridgeState('connecting'); openSocket(); }
      }
    }, graduationRecheckMs);
    if (typeof graduationTimer?.unref === 'function') graduationTimer.unref();
  }
  function stopGraduationWatch() {
    if (graduationTimer != null) { clearInterval(graduationTimer); graduationTimer = null; }
  }

  // ── TURN credential refresh ─────────────────────────────────────────
  //
  // The bridge mints TURN credentials with a fixed TTL (2h today) and hands
  // them over ONLY in the welcome frame; the sole refresh path is a fresh
  // welcome, which only follows a (re)connect. A meshed node that graduates off
  // the bridge, or holds one socket longer than the TTL, therefore ends up
  // carrying an EXPIRED credential: every new relay allocation it attempts —
  // cohort replication, a fresh relayed edge — is refused by the TURN server,
  // and nothing re-dials the bridge to refresh it, because the reconnect trigger
  // is meshed-peer-count, not credential age. Prod 2026-08-06: coturn's log was
  // ~100% `check_stun_auth: Cannot find credentials`, the usernames' expiry
  // prefixes hours in the past, and roots logged pubsub:replicate-all-failed.
  // So drive a refresh from the credential's OWN expiry, independent of mesh
  // health.
  //
  // Expiry is read from the REST username's leading `<expiry-unix-seconds>:`
  // field — what coturn actually validates against. Parsing is STRICT: the
  // leading field must be all digits (a partial-numeric prefix like `12ab` is
  // rejected, not silently truncated — council review, Aster). A credential
  // with no parseable expiry is left alone (no worse than before this fix).
  // Timings come from the constructor opts (literal defaults there); aliased to
  // the names the refresh code below uses. Overridable for tests / ops tuning.
  // The refresh fires SAFETY_MS before the credential lapses, so several short
  // reply windows still have runway.
  const TURN_REFRESH_SAFETY_MS          = turnRefreshSafetyMs;
  const TURN_REFRESH_REPLY_MS           = turnRefreshReplyMs;
  const TURN_REFRESH_MAX_TRIES          = turnRefreshMaxTries;
  const TURN_REFRESH_SENDERR_BACKOFF_MS = turnRefreshSendErrBackoffMs;
  function turnExpiryMs(turn) {
    const user = turn && typeof turn.username === 'string' ? turn.username : null;
    if (!user) return 0;
    const head = user.split(':')[0];
    if (!/^\d+$/.test(head)) return 0;              // strict: leading field must be all digits
    const secs = Number(head);
    return Number.isSafeInteger(secs) && secs > 0 ? secs * 1000 : 0;
  }
  function scheduleTurnRefresh(turn) {
    stopTurnRefresh();
    const expiryMs = turnExpiryMs(turn);
    if (!expiryMs) return;                          // no parseable expiry — leave as-is
    const fireIn = Math.max(1000, expiryMs - Date.now() - TURN_REFRESH_SAFETY_MS);
    turnRefreshTimer = setTimeout(() => {
      turnRefreshTimer = null;
      if (stopped) return;
      log('turn-cred-refresh', { graduated, socketOpen });
      if (socketOpen) {
        // Held open: refresh IN-BAND over the live socket. A bare close would
        // reject in-flight bridge requests (bridge.handleConnClosed) and drop
        // bootstrap connectivity before a new credential is secured — the
        // single-point-of-failure the council flagged (Orion, Aster). Instead
        // ask the bridge to re-mint; it answers with a `turn` frame that the
        // dispatch handler applies, touching neither the socket nor the mesh.
        requestTurnRefreshInBand();
      } else if (reconnect && autoHandshake) {
        // Graduated / disconnected: no live socket to preserve and no in-flight
        // bridge work to lose, so a re-dial is the safe path (same one a
        // mesh-thin graduation re-dial takes). This is the case that heals the
        // backbone relays behind the prod flood.
        // 4.108.0: a graduate whose mesh is still above the floor comes back
        // for the credential ONLY (see turnOnlyRedial). A thin graduate takes
        // the full re-admission as before — it needs anchors, not just a key.
        turnOnlyRedial = graduated && meshBoundCount() >= graduationMeshFloor;
        log(turnOnlyRedial ? 'turn-refresh-redial' : 'turn-refresh-rebootstrap', { meshPeers: meshBoundCount(), floor: graduationMeshFloor });
        graduated = false;
        stopGraduationWatch();
        setBridgeState('connecting');
        openSocket();
      }
    }, fireIn);
    if (typeof turnRefreshTimer?.unref === 'function') turnRefreshTimer.unref();
  }
  // Ask the bridge for a fresh credential without disturbing the connection.
  // The bridge replies `{type:'turn', turn}` → applyTurnFrame(). It NEVER closes
  // the socket: a close drops in-flight bridge RPCs (council review, Aster), so
  // the recovery for a non-answering bridge is a bounded RETRY, then graceful
  // deferral — not a teardown. A bridge that predates this RPC simply isn't
  // refreshed on this path; its next natural reconnect/graduation re-welcome
  // installs a fresh credential. `attempt` is 0-based; the timer is shared with
  // the send-error re-arm (mutually exclusive per attempt) and cleared by
  // applyTurnFrame on success and by stopTurnRefresh on teardown.
  function requestTurnRefreshInBand(attempt = 0) {
    // Send-error re-arm: a transient wedged-socket send must not silently give
    // up (council review, Aster) — schedule another attempt with backoff.
    try {
      sendToBridge({ type: 'turn-refresh' });
    } catch (err) {
      log('turn-refresh-send-failed', { err: err.message, attempt });
      armTurnRefreshTimer(() => requestTurnRefreshInBand(attempt + 1),
        TURN_REFRESH_SENDERR_BACKOFF_MS, attempt);
      return;
    }
    // Await the bridge's `turn` reply; on silence, retry in-band up to the cap,
    // then defer. No socket is ever torn down for a refresh.
    armTurnRefreshTimer(() => {
      if (attempt + 1 < TURN_REFRESH_MAX_TRIES) {
        log('turn-refresh-no-reply-retry', { next: attempt + 1 });
        requestTurnRefreshInBand(attempt + 1);
      } else {
        log('turn-refresh-unanswered-deferred', { tries: attempt + 1 });
      }
    }, TURN_REFRESH_REPLY_MS, attempt);
  }
  // Shared timer arm for the refresh RPC: bounded by MAX_TRIES, cleared on any
  // success/teardown. `cb` runs only if still alive and the socket is open.
  function armTurnRefreshTimer(cb, delayMs, attempt) {
    if (turnRefreshReplyTimer != null) clearTimeout(turnRefreshReplyTimer);
    if (attempt + 1 >= TURN_REFRESH_MAX_TRIES && delayMs === TURN_REFRESH_SENDERR_BACKOFF_MS) {
      log('turn-refresh-send-giveup', { tries: attempt + 1 });   // no more send retries
      return;
    }
    turnRefreshReplyTimer = setTimeout(() => {
      turnRefreshReplyTimer = null;
      if (stopped || !socketOpen) return;
      cb();
    }, delayMs);
    if (typeof turnRefreshReplyTimer?.unref === 'function') turnRefreshReplyTimer.unref();
  }
  // Apply an in-band `turn` frame (the bridge's reply to turn-refresh): install
  // the fresh credential and schedule the next refresh. No socket/mesh change.
  function applyTurnFrame(turn) {
    if (turnRefreshReplyTimer != null) { clearTimeout(turnRefreshReplyTimer); turnRefreshReplyTimer = null; }
    if (turn && typeof mesh.setTurnConfig === 'function') {
      try { mesh.setTurnConfig(turn); }
      catch (err) { log('turn-config-failed', { err: err.message }); }
    }
    scheduleTurnRefresh(turn ?? null);
    log('turn-refreshed-inband', { turn: !!turn });
  }
  function stopTurnRefresh() {
    if (turnRefreshTimer != null) { clearTimeout(turnRefreshTimer); turnRefreshTimer = null; }
    if (turnRefreshReplyTimer != null) { clearTimeout(turnRefreshReplyTimer); turnRefreshReplyTimer = null; }
  }

  function scheduleReconnect() {
    if (stopped || !reconnect || !autoHandshake) return;
    if (reconnectTimer != null) return;
    const delay = Math.min(
      reconnectInitialMs * (2 ** reconnectAttempt),
      reconnectMaxMs,
    );
    reconnectAttempt++;
    log('bridge-reconnect-scheduled', { delay, attempt: reconnectAttempt });
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      if (stopped) return;
      setBridgeState('connecting');
      openSocket();          // re-open; the 'open' handler re-runs client-hello,
                             // the persistent hello handler re-binds the bridge.
    }, delay);
    if (typeof reconnectTimer?.unref === 'function') reconnectTimer.unref();
  }

  if (!autoHandshake) {
    bridgeReadyResolve(null);
  } else {
    // ════════════════════════════════════════════════════════════════
    // axona/4 AUTHENTICATED HANDSHAKE
    //
    // Every bind is now gated on proof: the peer must present its
    // pubkey, that pubkey must hash to the 256-bit suffix of the nodeId
    // it claims, and it must sign a per-connection channel-binding value
    // (CBV).  An unproven nodeId is never bound — closing the root
    // impersonation / eclipse gap.  See transport/handshake-auth.js.
    // ════════════════════════════════════════════════════════════════

    // ── Bridge link ───────────────────────────────────────────────
    // CBV = the bridge's per-connection serverNonce (from welcome) +
    // the connId.  Both are unpredictable per connection, so a hello
    // captured on one connection can't be replayed onto another.  Two
    // messages suffice because welcome pre-seeds the nonce before either
    // side signs.
    function bridgeCbv() {
      if (!bridgeServerNonce) return null;
      return cbvFromNonces(bridgeServerNonce, bridgeInfo?.connId ?? '', 'bridge');
    }

    const onBridgeAuthHello = async (fromConnId, body, label) => {
      if (typeof fromConnId !== 'string') return;     // already bound
      if (label === 'hello-ack' && bridgeNodeIdBig !== null) return;
      const cbv = bridgeCbv();
      if (!cbv) { log('auth-bridge-no-cbv', { label }); return; }
      const res = await verifyAuthHello(body, { cbv });
      // Orion TR-1: the hello-ack is also async. Build it here, BEFORE the
      // liveness check below, so no await sits between that check and binding
      // the peer / reporting 'open'.
      let ack = null;
      if (res.ok && label === 'hello') {
        try { ack = await buildAuthHello({ identity, cbv }); }
        catch (err) { log('auth-bridge-ack-build-failed', { err: err.message }); }
      }
      // The verify awaited; the socket that carried this hello may have closed
      // meanwhile (the close handler clears bridgeServerNonce, so bridgeCbv()
      // no longer matches the cbv captured above, or is null). A late result
      // must not bind the bridge peer on a dead connection, answer with a
      // hello-ack nobody will read, or report 'open' with no socket. Seen on
      // the 4.108.0 credential-only re-dial: the node releases the socket one
      // macrotask after the welcome; a bridge that still sent its hello on
      // that socket had the verify in flight across the close, and the node
      // read 'open' while graduated with socket null (smoke_turn_cred_refresh
      // scenario A passed only on that race).
      if (!socketOpen || bridgeCbv() !== cbv) {
        log('auth-bridge-late-hello-dropped', { label, socketOpen });
        return;
      }
      if (!res.ok) {
        log('auth-bridge-rejected', { label, reason: res.reason });
        // A proto mismatch means the bridge speaks a version this
        // client doesn't — surface the upgrade prompt to the console.
        if (res.reason === 'proto_mismatch') setBridgeState('upgrade-required', 'bridge_proto_newer');
        return;
      }
      const nodeIdBig = fromHex(res.nodeId);
      try { bridge.bindPeer(nodeIdBig, BRIDGE_CONN_ID); }
      catch (err) { log('auth-bridge-bind-failed', { err: err.message }); bridgeReadyReject(err); return; }

      // Reply with OUR authenticated hello-ack over the same CBV (only
      // on the inbound 'hello' — the bridge's reply to our ack would
      // loop).
      if (ack) {
        bridge.notify(BRIDGE_CONN_ID, 'hello-ack', ack)
          .catch(err => log('auth-bridge-ack-send-failed', { err: err.message }));
      }

      bridgeNodeIdBig  = nodeIdBig;
      reconnectAttempt = 0;
      lastPongAt       = Date.now();
      log('auth-bridge-complete', { bridgeNodeId: res.nodeId });
      setBridgeState('open');
      bridgeReadyResolve(nodeIdBig);
    };
    // F3: certify the per-SESSION connId (the welcome's frame.connId, captured on
    // bridgeInfo), NOT the fixed BRIDGE_CONN_ID sentinel that BridgeTransport hands
    // these handlers as `c`. welcome precedes hello per connection, and a reconnect
    // installs a fresh welcome connId, so the two sessions' auth legs never conflate.
    registerFrame(bridge, 'hello',     (c, b) => { b2observe('hello',     bridgeInfo?.connId ?? c, b); return onBridgeAuthHello(c, b, 'hello');     }, { registry: composite._b2door });
    registerFrame(bridge, 'hello-ack', (c, b) => { b2observe('hello-ack', bridgeInfo?.connId ?? c, b); return onBridgeAuthHello(c, b, 'hello-ack'); }, { registry: composite._b2door });

    socketEvents.close.add(() => {
      if (bridgeNodeIdBig === null) {
        bridgeReadyReject(new UpgradeRequiredError(
          'bridge closed socket before handshake completed',
          { context: { reason: 'socket_closed_pre_handshake', bridgeUrl } }));
      }
    });

    // ── Mesh (peer ↔ peer over WebRTC) ────────────────────────────
    // Symmetric 3-message mutual handshake, owned by MeshAuth
    // (mesh-auth.js) so the orchestration is unit-testable without real
    // WebRTC.  The CBV folds a fresh nonce pair (freshness) AND each
    // side's DTLS certificate fingerprint (channel binding, finding A-1):
    // a bridge that terminates DTLS to MITM the mesh must present a
    // different cert on each leg, so the two endpoints derive divergent
    // fingerprints and the mutual signature fails.
    const meshAuth = new MeshAuth({
      identity,
      send:         (meshId, frame)     => mesh.send(meshId, frame),
      bindPeer:     (nodeIdHex, meshId, channelKey) => webrtc.bindPeer(fromHex(nodeIdHex), meshId, channelKey),
      fingerprints: (meshId)            => mesh.fingerprintsFor(meshId),
      // A verified CAP_ATTEST flips the peer write-flight-ack capable;
      // log it so the capable fraction of the mesh is observable.
      onCapable:    (nodeIdHex, meshId) => log('mesh-cap-attested', { nodeId: nodeIdHex, meshId }),
      log,
    });

    if (typeof mesh.onChange === 'function') {
      mesh.onChange((peers) => {
        const list = Array.isArray(peers) ? peers : [];
        for (const p of list) {
          if (!p || p.state !== 'open') continue;
          const meshId = p.peerId ?? p.id;
          if (typeof meshId === 'string') meshAuth.onChannelOpen(meshId);
        }
      });
    }
    if (typeof mesh.onPeerLost === 'function') {
      mesh.onPeerLost((meshId) => meshAuth.onChannelLost(meshId));
    }
    registerFrame(webrtc, 'hello',     (fromConnId, body) => { b3observe('hello',     fromConnId, body); return meshAuth.onHello(fromConnId, body); },    { registry: composite._b3door });
    registerFrame(webrtc, 'hello-sig', (fromConnId, body) => { b3observe('hello-sig', fromConnId, body); return meshAuth.onHelloSig(fromConnId, body); }, { registry: composite._b3door });
    // CAP_ATTEST arrives POST-bind, so webrtc dispatches the sender's
    // BigInt nodeId here — not the pre-bind meshId string the hello
    // handlers get.  Translate back to the meshId MeshAuth keys on.
    registerFrame(webrtc, 'cap-attest', (from, body) => {
      const meshId = (typeof from === 'string') ? from : webrtc.meshIdFor(from);
      b2observe('cap-attest', meshId, body);   // S4a shadow (no-op unless flag on)
      if (meshId) meshAuth.onCapAttest(meshId, body);
    }, { registry: composite._b2door });

    // Surface per-node write-flight-ack capability up to the AxonaPeer dht
    // adapter (dht.isCapable) so D0 delegation can pick a 4.62.2-capable
    // adjacent peer: hex → BigInt → meshId → MeshAuth.isCapable.  An
    // unknown/unmapped peer is fail-closed (never reported capable).
    composite.isCapable = (nodeHex) => {
      const big = fromHex(nodeHex);
      const meshId = (big === null || big === undefined) ? null : webrtc.meshIdFor(big);
      return meshId ? meshAuth.isCapable(meshId) : false;
    };
  }

  // Test hook (4.108.0): thin a graduate without bound peers so a fence can
  // drive the `turn-refresh-rebootstrap` branch. Not a public surface.
  composite._setGraduationMeshFloorForTest = (n) => { graduationMeshFloor = n; };
  // Wire start() so calling composite.start() opens the socket and
  // starts the sub-transports in order.  Stop reverses the chain.
  const origStart = composite.start.bind(composite);
  composite.start = async () => {
    openSocket();
    // Socket-is-bootstrap v0.5: a mesh-only transport has no socket to wait
    // for and no bridge handshake to await; its sub-transports start and the
    // mesh is ready for door-side negotiations at once.
    if (meshOnly) {
      if (typeof mesh.setMyId === 'function') mesh.setMyId(localNodeIdHex);
      await origStart(localNodeIdBig);
      setBridgeState('mesh-only');
      return;
    }
    // Wait for socket open before starting BridgeTransport (so its
    // notify/send don't fail-fast against a not-yet-open socket).
    if (!socketOpen) {
      await new Promise((resolve, reject) => {
        const onOpen  = () => { socketEvents.open.delete(onOpen); socketEvents.close.delete(onClose); resolve(); };
        const onClose = () => { socketEvents.open.delete(onOpen); socketEvents.close.delete(onClose); reject(new TransportError(ErrorCodes.TRANSPORT_CHANNEL_CLOSED, 'bridge socket closed before open')); };
        socketEvents.open.add(onOpen);
        socketEvents.close.add(onClose);
      });
    }
    // mesh.setMyId is the signaling-channel identifier the mesh layer
    // compares against to skip self in peer-list iteration.  The mesh
    // layer uses bridge connIds (3-char strings) as peerIds; passing
    // our hex nodeId here is a no-op skip (it never matches a 3-char
    // connId in the peer-list) — preserved as-is for compatibility
    // with axona-peer's wiring.  Pass hex (the wire-form of our id).
    if (typeof mesh.setMyId === 'function') mesh.setMyId(localNodeIdHex);
    await origStart(localNodeIdBig);

    // The socket 'open' handler already sent the client-hello version
    // gate and armed the ping/pong + stale heartbeat (so reconnect
    // re-runs them on every re-open).  start() just awaits the FIRST
    // application-level hello / hello-ack to land.
    if (autoHandshake) {
      const timer = setTimeout(() => {
        if (bridgeNodeIdBig === null) {
          bridgeReadyReject(new UpgradeRequiredError(
            `bridge handshake timed out after ${handshakeTimeoutMs}ms`,
            { context: { reason: 'handshake_timeout', bridgeUrl } }));
        }
      }, handshakeTimeoutMs);
      try {
        await bridgeReady;
      } finally {
        clearTimeout(timer);
      }
    }
  };
  const origStop = composite.stop.bind(composite);
  composite.stop = async () => {
    try { returnSession?.finish?.('stopped'); } catch { /* ending */ }
    stopped = true;                     // suppress any pending reconnect
    if (reconnectTimer != null) { clearTimeout(reconnectTimer); reconnectTimer = null; }
    stopStaleChecker();
    stopGraduationWatch();
    stopTurnRefresh();
    stopBridgePingLoop();
    await origStop();
    if (socket) {
      try { socket.close(); } catch { /* ignore */ }
      socket = null;
      socketOpen = false;
    }
    setBridgeState('disconnected');
    if (typeof mesh.dispose === 'function') mesh.dispose();
  };

  // ── Bridge ping/pong heartbeat ──────────────────────────────────
  // The live bridge drops idle clients after a short timeout.  Send a
  // raw `{type:'ping', t}` over the WebSocket every pingIntervalMs;
  // the bridge replies with `{type:'pong', t}` which the signaling
  // dispatcher logs as bridge-frame-unhandled (harmless).  Future
  // enhancement: surface RTT to consumers via transport.getLatency.
  let pingTimer = null;
  function startBridgePingLoop() {
    if (pingTimer != null) return;
    pingTimer = setInterval(() => {
      if (!socket || !socketOpen) return;
      try {
        // Piggyback the peer's mesh vitality on the heartbeat: meshBound is the
        // count of authenticated, currently-bound mesh peers — the same value
        // the graduation floor trusts locally. The bridge uses it to graduate
        // the best-meshed peer first (vitality-based graduation, #374), rather
        // than guessing from uptime. Additive field; no wire-version change.
        // Two-sided release (4.137.0; Orion acbffcc6 point 1): also say whether
        // OUR channel to this bridge is bound. The bridge closes a retired socket
        // on its own belief that the channel is up; a client that lost the
        // channel knows first, and a false here withholds that close. Additive
        // field; a bridge that does not read it behaves as before.
        // Round-trip measurement (4.148.0): also carry OUR measured round trip
        // to this bridge, once there is one ON THIS SOCKET (a reconnect does
        // not carry the old socket's figure). The bridge only echoes this ping;
        // it cannot time the socket itself, so this is the one way it learns
        // the figure (bridge 2.191.0 keeps it per socket). Additive field; a
        // bridge that does not read it behaves as before.
        socket.send(JSON.stringify({ type: 'ping', t: Date.now(), meshBound: meshBoundCount(), bridgeBound: bridgeChannelBound(bridgeNodeIdBig), ...(typeof socketRtt === 'number' ? { rtt: socketRtt } : {}) }));
        bridge._emitPingTraffic('sent');
      } catch (err) {
        log('bridge-ping-send-failed', { err: err.message });
      }
    }, pingIntervalMs);
    if (typeof pingTimer?.unref === 'function') pingTimer.unref();
  }
  function stopBridgePingLoop() {
    if (pingTimer != null) {
      clearInterval(pingTimer);
      pingTimer = null;
    }
  }
  // Also stop the ping loop if the socket dies for any reason.
  socketEvents.close.add(() => stopBridgePingLoop());

  // Expose the sub-transports + raw mesh for orchestrators that need
  // direct access (hello/hello-ack wiring before W1 lands, smoke
  // tests, dht-sim integration).
  composite.mesh    = mesh;
  composite.webrtc  = webrtc;
  composite.bridge  = bridge;

  // Probe/observability affordance (graduation_probe.mjs, #374): close ONLY
  // the bridge WebSocket, leaving the WebRTC mesh untouched, to observe
  // whether the mesh survives a bridge departure. This is deliberately NOT a
  // graceful transport.stop() — it severs the bridge link exactly as a
  // graduation 4200 does, so the probe can watch what tears the mesh down.
  // No production code path calls this; it is a no-op if the socket is gone.
  composite.__probeCloseBridgeSocket = (code = 1000, reason = 'probe') => {
    try { socket?.close(code, reason); } catch { /* already gone */ }
  };

  // ── Peer-relayed signaling surface (bridgeless connect) ──────────────
  // Only meaningful when meshRelay is enabled; an AxonaPeer detects these
  // methods on its transport and wires itself up on start().
  //
  // setSignalRelay(fn): register the outbound relay sink.  fn(toHexId,
  //   payload) → boolean ("took ownership").  Consumed by the sendSignal
  //   closure above.
  composite.setSignalRelay = (fn) => {
    if (fn !== null && typeof fn !== 'function') {
      throw new TypeError('setSignalRelay: fn must be a function or null');
    }
    signalRelay = fn;
  };
  // setDoorSignalSink(fn): socket-is-bootstrap v0.5 — the bridge's own-door
  //   signalling domain. fn(toPeerId, payload) → true when the sink owns the
  //   key (wrote the frame to that door socket), false to fall through.
  composite.setDoorSignalSink = (fn) => {
    if (fn !== null && typeof fn !== 'function') {
      throw new TypeError('setDoorSignalSink: fn must be a function or null');
    }
    doorSignalSink = fn;
  };
  composite.isMeshOnly = () => meshOnly === true;
  // deliverMeshSignal(fromHex, payload): terminal ingress — a relayed
  //   `mesh:signal` reached us as its target; feed it into the SAME mesh
  //   signaling state machine the bridge path drives (offerer/responder/ICE).
  composite.deliverMeshSignal = (fromHex, payload) => {
    // S4b increment 2 (Vega): the RELAYED (bridgeless) signalling ingress. This is the
    // SAME mesh:signal wire as the bridge-path signaling.dispatch case, reaching us via
    // a relayed terminal delivery instead of the bridge socket, so it observes too —
    // otherwise the flag-on shadow is blind to bridgeless signalling. scope = the
    // relayed sender's nodeId hex (the bridge path's `from` analogue).
    b3observe('signal', fromHex, payload);   // S4b shadow (no-op unless flag on)
    if (typeof mesh.onSignal !== 'function') return;
    try { return mesh.onSignal(fromHex, payload); }
    catch (err) { log('mesh-signal-deliver-threw', { from: fromHex, err: err.message }); }
  };
  // connectViaRelay(toHex): initiate a new direct WebRTC channel to a nodeId
  //   we hold no binding for, using the nodeId as the meshId.  The offer's
  //   SDP/ICE then rides the relay sink above.  No-op when meshRelay is off,
  //   when we already own a binding/channel to the target, or for self.
  composite.connectViaRelay = (toHex, { cls = null } = {}) => {
    if (!meshRelay) { log('relay-connect-disabled', { to: toHex }); return false; }
    if (typeof toHex !== 'string' || !isHexId(toHex)) return false;
    if (toHex === localNodeIdHex) return false;
    try {
      const toBig = fromHex(toHex);
      // No-op if we already own a binding, an open channel, OR an in-flight
      // negotiation to this peer.  The last guard is essential: peer discovery
      // (triadic_introduce etc.) fires connectViaRelay repeatedly, and without
      // it each call would re-run _initiateTo and overwrite the in-progress
      // RTCPeerConnection, restarting ICE so the channel never opens.
      if (webrtc.ownsPeer(toBig) || mesh.isConnected(toHex) || mesh.hasPeer(toHex)) return false;
    } catch { return false; }
    // Backpressure: cap concurrent in-flight relay negotiations so a flood of
    // gossip-introduced fake peerIds can't drive unbounded RTCPeerConnection
    // setup. The watchdog reaps stuck never-opened negotiations, so the cap
    // self-frees; a throttled connect retries on the next discovery tick.
    // G1: with the pools ARMED the ledger's M reservation (pPending, M, H)
    // is the one bound on in-flight dials; this second counter is not read,
    // so one quantity has one bound (packet §1d item 2).
    if (!poolProfile) {
      const pending = mesh.pendingNegotiations();
      if (pending >= MAX_PENDING_RELAY_NEGOTIATIONS) {
        log('relay-connect-throttled', { to: toHex, pending });
        return null;   // row 12 (R12-2): capacity refused, nothing started — the dialer defers, consuming nothing
      }
    }
    log('relay-connect-initiate', { to: toHex, cls: poolProfile ? (cls ?? 'M') : null });
    mesh._initiateTo(toHex, { cls });
    // Row 8: return the incarnation of the negotiation just started (the
    // state exists synchronously after _initiateTo), so the dialer can
    // correlate the channel's terminal event with its guard token. `true`
    // when the mesh cannot say (a refused allocation returns false below).
    const inc = (typeof mesh.incFor === 'function') ? mesh.incFor(toHex) : null;
    if (inc == null && !mesh.hasPeer(toHex)) {
      // Nothing was started. Row 12 (R12-2): when the LEDGER refused the
      // allocation this is a capacity refusal at the allocation boundary —
      // `null`, so the dialer defers the candidate in place, consumes no
      // attempt and no mark, and reports no dial. Any other reason is `false`.
      return (typeof mesh.allocRefusedFor === 'function' && mesh.allocRefusedFor(toHex)) ? null : false;
    }
    return inc ?? true;
  };
  // connectViaRelay's answer, the contract the kernel's dialers read:
  //   string  — issued; the incarnation of the negotiation just started
  //   true    — issued; the mesh cannot name the incarnation
  //   false   — NOT issued: relay disabled, bad or own id, a channel or
  //             negotiation to this peer already exists (the dialer ends its
  //             token as a cancel)
  //   null    — NOT issued: CAPACITY refused (the relay negotiation throttle,
  //             or the ledger at allocation); nothing started, nothing to
  //             end; the dialer releases its token, consumes nothing and
  //             defers the candidate (row 12, case 45)
  // Advisory capability surface (forward-compat; functional gate is the flag).
  composite.capabilities = () => (meshRelay ? ['mesh-relay'] : []);
  composite.hasCapability = (cap) => composite.capabilities().includes(cap);
  // Signaling-path telemetry (W1): snapshot of mesh-relayed vs bridge-fallback
  // signaling. bridgeMsgFraction near 0 on a healthy mesh = the bridge is only
  // carrying genuine new-joiner + NAT/ICE-failure signaling, as intended.
  composite.signalStats = () => {
    const m = signalStats.meshMsgs, b = signalStats.bridgeMsgs;
    return {
      meshMsgs: m, bridgeMsgs: b, dropMsgs: signalStats.dropMsgs,
      meshPeers: signalStats.meshPeers.size, bridgePeers: signalStats.bridgePeers.size,
      bridgeMsgFraction: (m + b) ? +(b / (m + b)).toFixed(3) : 0,
    };
  };
  // REF-1.1 S4a/S4b — test-only introspection of the Boundary-2 and Boundary-3
  // shadows (null unless frameRegistry:true). Mirrors AxonaManager.frameRegistryShadow();
  // never read on the live path — a consumer inspects `traces` to assert flag-on
  // observation and flag-off zero-trace identity. Boundary-2 keeps the top-level shape;
  // Boundary-3 (S4b increment 2) is nested under `.b3`.
  composite.frameRegistryShadow = () => (b2 ? { registry: b2.reg, traces: b2traces, b3: b3 ? { registry: b3.reg, traces: b3traces } : null, b4: b4 ? { registry: b4.reg, traces: b4traces } : null } : null);
  Object.defineProperty(composite, 'socket',          { get() { return socket; } });
  Object.defineProperty(composite, 'bridgeReady',     { get() { return bridgeReady; } });
  // Display surface: hex (derived from BigInt).  External UI / log
  // consumers read this for human-readable bridge nodeId.
  Object.defineProperty(composite, 'bridgeNodeId',    {
    get() { return bridgeNodeIdBig === null ? null : toHex(bridgeNodeIdBig); },
  });
  // Kernel-internal form: BigInt.
  Object.defineProperty(composite, 'bridgeNodeIdBig', {
    get() { return bridgeNodeIdBig; },
  });

  // ── v2.1 observability surface ───────────────────────────────────
  // Current bridge connection state (see setBridgeState transitions).
  // 4.168.0: the address of this node's first bridge, for the periodic return
  // (AxonaPeer arms it from here when the caller gave no bridgeReturn option).
  // A mesh-only transport has no bridge and says null.
  Object.defineProperty(composite, 'bridgeUrl', { get() { return (typeof bridgeUrl === 'string' && bridgeUrl !== 'ws://mesh-only.invalid') ? bridgeUrl : null; } });
  Object.defineProperty(composite, 'bridgeState', { get() { return bridgeState; } });
  // Last `welcome` frame: { connId, version, kernelVersion, turn } or null.
  Object.defineProperty(composite, 'bridgeInfo',  { get() { return bridgeInfo; } });
  // Reason string when state === 'upgrade-required'.
  Object.defineProperty(composite, 'upgradeReason', { get() { return upgradeReason; } });
  // Most recent bridge ping→pong RTT in ms (null until first pong).
  Object.defineProperty(composite, 'bridgeRtt',   { get() { return lastRtt; } });
  // Mean of the recent RTT window, or null.
  Object.defineProperty(composite, 'bridgeRttAvg', {
    get() {
      return rttBuffer.length
        ? rttBuffer.reduce((a, b) => a + b, 0) / rttBuffer.length
        : null;
    },
  });
  // ═════════════════════════════════════════════════════════════════
  // 4.163.0 — THE RETURN SESSION (axona-docs Bridge-Return v0.4, 5.2).
  //
  // A node that is already meshed goes back to a bridge: it opens a socket,
  // takes that bridge's sample, opens a channel to the bridge's own handle
  // and lets the socket go. The session is its OWN lifecycle:
  //
  //   * its own socket and its own deadline. It reads and writes none of
  //     the primary socket's state: bridgeUrl, socket, graduated,
  //     releasedBridgeId, bridgeNodeIdBig, the reconnect chain, the TURN
  //     credential and the graduation watch are untouched, so a return
  //     cannot change which bridge this node entered through or when it
  //     re-dials it;
  //   * its sample NEVER reaches mesh.onPeerList, which dials every handle
  //     it is given, nor the kernel's peer-list handlers. The caller gets
  //     the sample in the result and decides;
  //   * at most ONE dial, to the bridge's reserved handle. The handle is
  //     kept in the mesh under a key minted here (`ret<n>~<handle>`),
  //     because a mesh key is the bridge's connection handle and two bridges
  //     both issue `c1`, `c2`, …: under its bare handle a return would
  //     collide with a peer the first bridge introduced;
  //   * sessions never overlap, and stop() ends one.
  //
  // The bridge's own hello on the socket is verified and NOT answered: it
  // tells the session which node the bridge is, so a channel this node
  // already holds to it is not dialled a second time.
  // ═════════════════════════════════════════════════════════════════
  let returnSession = null;
  let returnSeq = 0;
  const returnStats = { sessions: 0, overlap: 0, bound: 0, alreadyHeld: 0, hello: 0, noHello: 0, lastOutcome: null };

  function isReturnKey(key) { return typeof key === 'string' && /^ret\d+~/.test(key); }
  function returnHandleOf(key) { return key.slice(key.indexOf('~') + 1); }
  function returnSignalOut(key, payload) {
    const s = returnSession;
    if (!s || s.ended || !s.open || !key.startsWith(s.prefix)) return false;
    try { s.sock.send(JSON.stringify({ type: 'signal', to: returnHandleOf(key), payload }, bigintReplacer)); return true; }
    catch (err) { log('return-signal-send-failed', { err: String(err?.message || err).slice(0, 120) }); return false; }
  }

  /**
   * Run one return session against `url`. Resolves (never rejects) with
   *   { outcome, url, ms, bridgeId, peersOffered, sample }
   * outcome: 'bound'         a channel to the bridge's own handle bound
   *          'already-held'  this node already holds a channel to that bridge
   *          'hello'         the bridge answered; no channel resulted
   *          'no-hello'      the bridge did not answer inside the bound
   *          'overlap'       another return session is running
   *          'stopped' | 'bad-address'
   * `sample` is the bridge's sanitised list of 66-hex ids (its `graduated`
   * field); `bridgeId` is the bridge's node id as a BigInt when known.
   */
  composite.bridgeReturn = ({ url, timeoutMs = 15_000, helloWaitMs = 1_000 } = {}) => new Promise((resolve) => {
    const startedAt = Date.now();
    const done0 = (outcome) => resolve({ outcome, url, ms: Date.now() - startedAt, bridgeId: null, peersOffered: 0, sample: [] });
    if (typeof url !== 'string' || !/^wss?:\/\//.test(url)) return done0('bad-address');
    if (stopped) return done0('stopped');
    if (returnSession) { returnStats.overlap++; return done0('overlap'); }
    if (!(Number.isFinite(timeoutMs) && timeoutMs > 0)) timeoutMs = 15_000;

    const n = ++returnSeq;
    const s = { n, prefix: `ret${n}~`, url, sock: null, open: false, ended: false, connId: null, nonce: null,
                bridgeId: null, peersOffered: 0, sample: [], reserved: null, key: null, welcomed: false,
                timer: null, helloTimer: null, poll: null, offBound: null, resolveOnce: null };
    returnSession = s;
    returnStats.sessions++;
    log('return-session-start', { n, url });

    const finish = (outcome) => {
      if (s.ended) return;
      s.ended = true;
      clearTimeout(s.timer); clearTimeout(s.helloTimer); clearInterval(s.poll);
      try { s.offBound?.(); } catch { /* handler already gone */ }
      // A dial that did not bind is taken down with the session: nothing of
      // it may outlive the socket that carried its signalling.
      if (s.key && outcome !== 'bound' && outcome !== 'already-held') {
        try { mesh.disconnect?.(s.key, 'return-session-ended'); } catch { /* never opened */ }
      }
      if (s.sock) { try { s.sock.close(1000, 'return session over'); } catch { /* already closed */ } }
      s.open = false;
      if (returnSession === s) returnSession = null;
      if (outcome === 'bound') returnStats.bound++;
      else if (outcome === 'already-held') returnStats.alreadyHeld++;
      else if (outcome === 'hello') returnStats.hello++;
      else if (outcome === 'no-hello') returnStats.noHello++;
      returnStats.lastOutcome = outcome;
      const out = { outcome, url, ms: Date.now() - startedAt, bridgeId: s.bridgeId, peersOffered: s.peersOffered, sample: s.sample.slice() };
      log('return-session-end', { n, url, outcome, ms: out.ms, peersOffered: out.peersOffered, sample: out.sample.length, bridge: s.bridgeId != null ? toHex(s.bridgeId).slice(0, 10) : null });
      resolve(out);
    };
    s.finish = finish;

    const held = (idBig) => { try { return webrtc.boundPeers().some((p) => p === idBig); } catch { return false; } };

    const dial = () => {
      if (s.ended || s.key || !s.reserved) return;
      if (s.bridgeId != null && held(s.bridgeId)) return finish('already-held');
      s.key = s.prefix + s.reserved;
      // A bind that is a NEW identity fires onPeerBound; a bind the transport
      // deduplicates against a channel it already held does not, so the
      // identity table is polled as well.
      s.offBound = webrtc.onPeerBound((nodeId, meshId) => { if (meshId === s.key) { s.bridgeId = nodeId; finish('bound'); } });
      s.poll = setInterval(() => {
        if (s.ended) return;
        let nid = null; try { nid = webrtc.nodeIdFor(s.key) ?? null; } catch { nid = null; }
        if (nid != null) { s.bridgeId = nid; finish('bound'); }
        else if (s.bridgeId != null && held(s.bridgeId)) finish('already-held');
      }, 200);
      if (typeof s.poll?.unref === 'function') s.poll.unref();
      log('return-session-dial', { n, handle: s.reserved });
      Promise.resolve().then(() => mesh._initiateTo(s.key)).catch((err) => log('return-session-dial-threw', { err: String(err?.message || err).slice(0, 120) }));
    };

    let sock;
    try { sock = new WSImpl(url); }
    catch (err) { log('return-socket-create-failed', { err: String(err?.message || err).slice(0, 120) }); return finish('no-hello'); }
    s.sock = sock;
    s.timer = setTimeout(() => finish(s.welcomed ? 'hello' : 'no-hello'), timeoutMs);
    if (typeof s.timer?.unref === 'function') s.timer.unref();

    sock.addEventListener('error', (ev) => { log('return-socket-error', { err: String(ev?.message || ev?.error?.message || 'socket error').slice(0, 120) }); });
    sock.addEventListener('open', () => {
      if (s.ended) return;
      s.open = true;
      try {
        sock.send(JSON.stringify({
          type: 'client-hello', version: peerVersion || KERNEL_VERSION, wireVersion: WIRE_VERSION, kernelVersion: KERNEL_VERSION,
          nodeId: localNodeIdHex, ...(meshRelay ? { capabilities: ['mesh-relay'] } : {}),
        }));
      } catch (err) { log('return-client-hello-failed', { err: String(err?.message || err).slice(0, 120) }); finish('no-hello'); }
    });
    sock.addEventListener('close', () => { s.open = false; if (!s.ended) finish(s.welcomed ? 'hello' : 'no-hello'); });
    sock.addEventListener('message', (ev) => {
      if (s.ended) return;
      let frame;
      try { frame = JSON.parse(ev.data, bigintReviver); } catch { return; }
      if (!frame || typeof frame !== 'object') return;
      if (frame.type === 'welcome') {
        s.welcomed = true;
        s.connId = typeof frame.connId === 'string' ? frame.connId : null;
        s.nonce  = typeof frame.serverNonce === 'string' ? frame.serverNonce : null;
        return;
      }
      if (frame.type === 'peer-list') {
        if (s.reserved !== null || s.helloTimer) return;          // one list per session
        const peers = Array.isArray(frame.peers) ? frame.peers : [];
        s.peersOffered = peers.length;
        s.sample = sanitizeGraduatedSample(frame.graduated);
        const r = peers.find((x) => typeof x === 'string' && x.length <= 64 && x.startsWith(RESERVED_BRIDGE_ID_PREFIX));
        if (!r) { log('return-session-no-reserved-handle', { n, peers: peers.length }); return finish('hello'); }
        s.reserved = r;
        // The bridge's hello follows its list. Wait for it briefly so a
        // bridge this node already holds is recognised before any dial.
        if (s.bridgeId != null) dial();
        else { s.helloTimer = setTimeout(dial, helloWaitMs); if (typeof s.helloTimer?.unref === 'function') s.helloTimer.unref(); }
        return;
      }
      if (frame.type === 'signal') {
        if (s.key && typeof frame.from === 'string' && frame.from === s.reserved) {
          try { mesh.onSignal(s.key, frame.payload); } catch (err) { log('return-signal-in-threw', { err: String(err?.message || err).slice(0, 120) }); }
        }
        return;                                                    // a signal from any other handle is not this session's
      }
      if (frame.type === 'axona' && frame.payload && frame.payload.k === 'ntf' && frame.payload.type === 'hello' && s.bridgeId == null && s.nonce) {
        const cbv = cbvFromNonces(s.nonce, s.connId ?? '', 'bridge');
        verifyAuthHello(frame.payload.body, { cbv }).then((res) => {
          if (s.ended || !res?.ok) return;
          try { s.bridgeId = fromHex(res.nodeId); } catch { return; }
          if (s.reserved && !s.key) { clearTimeout(s.helloTimer); dial(); }
        }).catch(() => { /* an unverifiable hello names nobody */ });
      }
    });
  });
  composite.bridgeReturnStats = () => ({ ...returnStats, running: returnSession ? { n: returnSession.n, url: returnSession.url } : null });

  /**
   * Ask the bridge to resend its admitted peer-list (task #332, facet 2).
   * The join-time peer-list is a one-shot; a peer whose WebRTC mesh later
   * dissolved has an empty routing table, so self-integration can't find
   * anyone to dial. On the resent list, mesh.onPeerList re-initiates to
   * every peer it lacks — the same path that formed the mesh at join.
   * Rate-limit at the caller (the kernel's mesh-rewarm cooldown does).
   * Returns true if the request was sent (bridge socket open).
   */
  composite.requestPeerIntroductions = () => {
    try { sendToBridge({ type: 'peer-list-request' }); return true; }
    catch { return false; }
  };
  /**
   * Count of LIVE authenticated WebRTC mesh channels (the bridge WebSocket is
   * NOT counted — it is signaling, not a mesh peer). This is the honest mesh-
   * reachability signal: unlike node.synaptome.size it holds no un-evicted stale
   * entries, so connect()'s zero-mesh gate (GH #46) and runtime liveness checks
   * key on this rather than the routing table's count. 0 ⇒ bridge-only.
   */
  composite.meshBoundCount = () => meshBoundCount();
  /**
   * R4 (Routed-Walk-Terminals v0.6): can this node SERVE — hold a root, answer
   * a lookup, deliver to subscribers? True when the live mesh holds at least
   * the serve floor of bound peers: 2 since 4.172.0 (it was the graduation
   * floor, 3, until issue 78). A door-only node (bridge socket, no mesh) and a
   * node with a single mesh link answer false: the first is the case that rooted
   * axona.chat and stranded it on 2026-10-11, the second has no second way out.
   */
  composite.servingCapable = () => {
    const floor = (Number.isFinite(serveMeshFloor) && serveMeshFloor > 0) ? serveMeshFloor : 2;
    return meshBoundCount() >= floor;
  };
  /**
   * Census of INBOUND mesh frames by kind — what the mesh is actually sending
   * this node, and how fast. `{reset:true}` zeroes the window so a rate can be
   * measured over a chosen interval instead of since the tab opened.
   *
   * Added 2026-09-09 after a Chrome trace of an IDLE axona.chat tab showed the
   * data-channel handler firing 745 times a second with the app doing nothing.
   * A trace records the handler, never the payload, so it could not name the
   * traffic; per-peer ping/pong at 1Hz over ~80 peers accounts for barely a
   * fifth of it. This names the rest.
   */
  composite.meshFrameStats = (opts) => {
    try { return mesh.frameStats(opts || {}); }
    catch { return null; }
  };

  // CONSOLE AFFORDANCE. Reaching the above needs a reference to the transport,
  // and an app is under no obligation to publish one — axona.chat does not,
  // which is exactly the tab this was built to measure. So the accessor is put
  // where a devtools console can find it.
  //
  // It exposes COUNTS ONLY: frame kinds, rates and byte totals. No payloads, no
  // peer ids, no addresses — nothing that could identify a peer or leak content
  // (I-ID: transport ids are never persisted and are not surfaced here either).
  //
  // Never clobbers an existing global: several transports can share one page
  // (the demo runs two), and silently replacing another's accessor would make
  // the reading describe a different mesh than the reader thinks.
  try {
    const g = typeof globalThis !== 'undefined' ? globalThis : null;
    if (g && !g.__axonaFrameStats) {
      g.__axonaFrameStats = (opts) => composite.meshFrameStats(opts);
    }
  } catch { /* frozen global, sealed realm — the accessor is a convenience */ }
  /** Subscribe to bridge-state transitions.  cb(state, detail). Returns unsub. */
  composite.onBridgeState = (cb) => {
    if (typeof cb !== 'function') throw new TypeError('onBridgeState: cb must be a function');
    stateHandlers.add(cb);
    return () => stateHandlers.delete(cb);
  };
  /** Subscribe to bridge welcome frames.  cb({connId,version,kernelVersion,turn}). Returns unsub. */
  composite.onWelcome = (cb) => {
    if (typeof cb !== 'function') throw new TypeError('onWelcome: cb must be a function');
    welcomeHandlers.add(cb);
    // Replay the last welcome so late subscribers aren't left blank.
    if (bridgeInfo) { try { cb(bridgeInfo); } catch { /* ignore */ } }
    return () => welcomeHandlers.delete(cb);
  };
  /** Force an immediate reconnect now (e.g. on tab resume / network online).
   *  No-op if stopped or reconnect disabled.  Closes the live socket so the
   *  close handler's reconnect path runs with a reset backoff. */
  composite.reconnectNow = () => {
    if (stopped || !reconnect || !autoHandshake) return;
    reconnectAttempt = 0;
    if (reconnectTimer != null) { clearTimeout(reconnectTimer); reconnectTimer = null; }
    if (socket && socketOpen) {
      try { socket.close(); } catch { /* close handler schedules reconnect */ }
    } else if (!socket) {
      setBridgeState('connecting');
      openSocket();
    }
  };

  /**
   * Bounded-mesh-degree accounting, or null when no cap is configured (4.96.0).
   *
   * THE REASON THIS EXISTS: degreeStats() was written in 4.95.0 and surfaced
   * NOWHERE, so when the west production bridge sat at 40 open channels against
   * a trigger of 18 there was no way to tell a cap that was working-but-outpaced
   * from a cap that could not fire at all. It was the second — the region
   * resolver read the signalling id instead of the authenticated nodeId — and
   * answering that took a source reading rather than a curl. An operator must
   * be able to ask.
   */
  /**
   * Install the reader that says which peers this node owes something to
   * (4.97.0). AxonaPeer calls this at start with a closure over its manager.
   * Until it does, the degree cap treats EVERY channel as protected, so a
   * transport whose peer has not started cannot retire anything.
   */
  composite.setObligedPeers = (fn) => {
    obligedPeersFn = (typeof fn === 'function') ? fn : null;
  };

  composite.meshDegreeStats = () => {
    try { return mesh.degreeStats ? mesh.degreeStats() : null; }
    catch { return null; }
  };

  /**
   * Channel-ledger snapshot (Hold-and-Fill row 3), or null when the ledger is
   * off. This is the step-2 measurement of the design: channels by state,
   * inbound-unbound and outbound-pending counts, open channels with no
   * binding, bound peers, and the would-refuse counters the bounds would have
   * produced had they been enforced.
   */
  composite.channelLedgerStats = () => {
    try { return mesh.ledgerStats ? mesh.ledgerStats() : null; }
    catch { return null; }
  };

  /**
   * Row 12 (Hold-and-Fill v0.15, Rule 2): the channel-token half of the fill's
   * reservation — may an outbound channel be allocated right now? The ledger's
   * pure predicate (no counting); true when the ledger is off.
   */
  composite.mayDial = () => {
    try { return mesh.canAllocate ? mesh.canAllocate('out') !== false : true; }
    catch { return true; }
  };
  // G1/G6: the pool surfaces the kernel reads (null / absent when unarmed).
  composite.poolProfile = () => poolProfile;
  composite.classOf = (nodeId) => { try { return webrtc.classOf(nodeId); } catch { return null; } };
  composite.reclass = (nodeId, cls, opts) => { try { return webrtc.reclass(nodeId, cls, opts); } catch (err) { return { ok: false, why: `threw:${err?.message}`, prev: null, deferred: false }; } };
  // G5: the reason the far end refused our last offer to `nodeId`, read once.
  // P3 (kernel 4.126.0): the kernel's relay sink learned the offer cannot be
  // delivered; retire that attempt's never-opened negotiation now. Boolean:
  // true when the mesh retired it, false when there was nothing to retire.
  composite.abortNegotiation = (toHex, attempt = null, reason = 'no-path') => {
    try { return mesh.abortNegotiation(toHex, attempt, reason) === true; } catch { return false; }
  };
  composite.lastRejectFor = (nodeId) => {
    try { const hex = (typeof nodeId === 'bigint') ? toHex(nodeId) : String(nodeId); return mesh.lastRejectFor(hex); } catch { return null; }
  };

  /**
   * Perimeter v0.2 §B: is this peer's channel SUSPECT (open, nothing received
   * for heartbeat.staleMs)? Read by AxonaPeer's retention policy to drop the
   * NEAR reason without touching the channel. Takes the nodeId (BigInt);
   * false for an unknown or non-mesh peer.
   */
  composite.isStale = (nodeId) => {
    try {
      if (typeof nodeId !== 'bigint') return false;
      const meshId = webrtc.meshIdFor(nodeId);
      return meshId != null && mesh.isStale(meshId) === true;
    } catch { return false; }
  };

  /**
   * Row 12: the DIRECTORY sample. Every bridge `peer-list` frame is handed to
   * these handlers (hex nodeIds, as the frame carries them) in addition to the
   * mesh's own bootstrap dialing of it, which is unchanged. The kernel
   * nominates the sample into its candidate cache.
   */
  composite.onPeerList = (handler) => {
    if (typeof handler !== 'function') throw new TypeError('onPeerList: handler must be a function');
    peerListHandlers.add(handler);
    // A handler that registers AFTER a list arrived is given that list once,
    // if it is younger than peerListReplayMs. This delivers a fact the
    // handler was not yet there to hear; it asks the bridge for nothing and
    // repeats nothing. A handler removed before the microtask runs is not
    // called, and a handler present when the list arrived is not called twice.
    const held = lastPeerList;
    if (held && peerListReplayMs > 0 && Date.now() - held.at < peerListReplayMs) {
      queueMicrotask(() => {
        if (!peerListHandlers.has(handler) || lastPeerList !== held) return;   // removed, or a newer list has been delivered live
        try { handler(held.list.slice()); } catch { /* a kernel handler that throws does not stop the bootstrap */ }
      });
    }
    return () => { peerListHandlers.delete(handler); };
  };

  return composite;
}
