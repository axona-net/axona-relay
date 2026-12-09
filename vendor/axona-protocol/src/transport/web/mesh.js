// =====================================================================
// Axona Peer — WebRTC mesh manager (Phase 2 / B)
//
// Maintains an RTCPeerConnection + RTCDataChannel to every other peer
// in the mesh.  Driven by signaling messages relayed through the
// bridge: `peer-list`, `peer-joined`, `peer-left`, and the opaque
// `signal` payloads that carry SDP offers / answers and ICE
// candidates.
//
// Once a DataChannel opens ONE end pings the other every 2 s and the other
// pongs (see HEARTBEAT_DEFAULTS for the takeover and liveness rules); the
// bridge is no longer in the data path for that pair.
//
// Initiation rule (matches the bridge's protocol):
//   - Peers in our `peer-list` → we initiate (createOffer)
//   - Peers announced via `peer-joined` → we wait for their offer
//
// State machine per peer:
//
//     new ──peer-joined──► awaiting-offer ──offer──► signaling
//      │                                                 │
//      └──peer-list──► signaling ───setLocal───► signaling ───dc-open───► open
//                                                                          │
//                                          peer-left / pc-failed / pc-closed
//                                                                          ▼
//                                                                      [removed]
// =====================================================================

// ── HEARTBEAT: one pinger per channel (David 2026-10-06) ─────────────────
// Until 4.104.0 BOTH ends of every data channel pinged at 1 Hz and both
// echoed pongs: four small frames a second per channel, two hundred a second
// for a relay at cap 50, and the two loops knew nothing of each other. Now a
// channel has ONE pinger. The offerer pings first, every `pingIntervalMs`;
// the other end pongs at once and sends nothing of its own. A side that has
// received no ping for `takeoverMs` becomes the pinger (the offerer waits a
// further `tiebreakMs`, defence in depth so that two pongers do not take
// the role in the same tick; what a collision does is decided below). A
// side that
// RECEIVES a ping stops pinging: the most recent pinger keeps the role, and
// the one that was silent stays the ponger — if A goes quiet, B takes over,
// A pongs and A does not resume. Each ping carries `hb: 1` (the protocol
// marker), `since` (the silence the pinger observed before sending; logged)
// and the last measured `rtt`. A receiver that is itself pinging asks
// whether it is still ACTIVELY sending: a pinger whose own last ping is
// older than one interval plus a tick has stalled or slept and yields
// whatever its role; a pinger that is actively sending is in a CROSSING,
// resolved by role — the responder yields, the offerer keeps. The decision
// itself needs no clock comparison; how soon the pair settles is the
// contract block's business below, and it is conditional. A ping WITHOUT
// the marker is a
// pre-4.105.0 peer's: in that legacy mode this end never yields and keeps
// its own 2 s pings for its own measurement while still ponging (SP-1). The
// ping's rtt lets the ponger learn the latency.
// Liveness counts ANY receipt (ping or pong): nothing received for `staleMs`
// marks the channel stale (display only), nothing for `deadMs` evicts the
// peer (onPeerLost fires), even when dc.readyState still lies 'open' (Safari
// after sleep). A channel that opens and never hears anything also dies at
// `deadMs`; before this change such a channel lived until a send threw.
// Overridable through the constructor's `heartbeat` option (tests scale it).
//
// THE PER-CHANNEL STATE MACHINE, as a contract (Aster a9150fe4):
//   role ∈ {PINGER, PONGER}; set at open: offerer → PINGER, responder → PONGER.
//   PINGER, each tickMs: if now − lastPingTxAt ≥ pingIntervalMs, send ping.
//   PONGER, each tickMs: if now − max(lastPingRxAt, openedAt) ≥ takeoverMs
//     (+ tiebreakMs when I am the offerer) → PINGER, send ping ("takeover").
//   on ping received (any role): pong at once; lastPingRxAt = now; then
//     · no `hb` marker → legacy peer: PINGER (and stay there), never yield;
//     · PONGER → stay PONGER;
//     · PINGER and my own lastPingTxAt is older than pingIntervalMs + tickMs
//       → PONGER ("stalled": my loop was not running; the far end took over);
//     · PINGER and actively sending → a CROSSING: responder → PONGER,
//       offerer stays PINGER.
//   on pong received: lastRxAt = now; rtt recorded. (A pong never changes
//     the role.)
//   liveness, each reapMs, independent of role: since := now − max(lastRxAt,
//     openedAt); > staleMs → 'stale'; > deadMs → evicted (onPeerLost).
// ENVIRONMENT THIS RELIES ON (assumptions, not things the code implements):
// the data channel is ORDERED (created with ordered: true) and delivers each
// frame once; each end's event loop runs its timers and handlers, late or
// not; the clock the code reads is Date.now(), and the code never compares
// one end's reading with the other's (`t` only round-trips; `since` is the
// sender's own reading and is logged, nothing decides on it) — whether that
// clock moves monotonically is the host's property, not this file's.
// WHAT IS ESTABLISHED, AND HOW:
//  · In steady state exactly one end pings. Observed in the fence (A).
//  · After a disturbance — a stalled loop, a sleep of one or both ends,
//    frames queued across a pause and delivered on resume — the fence
//    OBSERVES the pair back at exactly one pinger within its own window of
//    takeoverMs + tiebreakMs + tickMs + 50 ms, in its scaled schedules (B,
//    C, H, I), and holding there. That is an observation of those
//    schedules. It is NOT a general finite bound: a timer or handler that
//    the host runs late can hold a side in the ponger role past any such
//    window, and nothing here constrains lateness (review, 2026-10-06).
//  · The property the code is WRITTEN TO, stated as a conditional and not
//    proven here: if, once a disturbance has ended, every due tick and
//    every delivered frame's handler is eventually run and frames keep
//    arriving in order, the pair reaches one pinger and holds it while
//    both ends are live. "Eventually" admits arbitrarily long gaps; no
//    deadline is claimed.
//  · Transients the fence observes on the way: ZERO pingers (queued
//    pre-pause pings arriving while both loops still look stalled make both
//    yield) and TWO (both wake and send before either delivery lands). Each
//    such frame is a receipt and advances the liveness clock.
//  · Eviction follows receipt age at the reaper's check: a peer is evicted
//    when, at a reaper tick, nothing has been received for more than
//    deadMs. A pause is survived only if queued receipts are processed
//    before a reaper check finds the age past deadMs; the code orders
//    nothing between the two.
// NOT CLAIMED: convergence under a channel that reorders or drops frames;
// any finite convergence bound.
const HEARTBEAT_DEFAULTS = Object.freeze({
  pingIntervalMs: 2000,   // the pinger's cadence
  takeoverMs:     5000,   // silence before the ponger becomes the pinger
  tiebreakMs:     1000,   // the offerer's extra wait, so a collision converges
  staleMs:        10000,  // no ping or pong received → 'stale'
  deadMs:         20000,  // no ping or pong received → evicted
  tickMs:         1000,   // the heartbeat scheduler's own tick
  reapMs:         500,    // the liveness reaper's tick (see _reapTick)
});
// Consecutive dc.send() throws that mean "this channel is dead now" —
// a throwing send is definitive proof the channel is gone even when
// readyState lies 'open', so we don't wait the full deadMs.
const SEND_FAIL_LIMIT  = 3;
const RTT_WINDOW       = 10;
// ── Bounded mesh degree (4.95.0). Inert unless a cap is configured. ──
// These mirror the bridge's WebSocket graduation pacing, and for the same
// reason: retiring many channels at once thins the mesh, they all re-dial, and
// the re-dials get retired — a storm. Hysteresis, one at a time, and a cooldown
// that this node enforces on ITS OWN door, because a data channel has no
// equivalent of the WebSocket 4200 close code. A retired peer is not told
// "stay away"; it simply finds us unwilling for a while.
const MESH_DEGREE_SLACK        = 2;
const MESH_DEGREE_INTERVAL_MS  = 3000;
const MESH_DEGREE_COOLDOWN_MS  = 60_000;
const MESH_DEGREE_MIN_UPTIME_MS = 30_000;
// BIND DEADLINE, EVERY CHANNEL (4.107.2). An open data channel whose peer never
// completes the mesh handshake is retired after this long. Before 4.107.2 only
// a PROVISIONAL channel (the degree policy's, socket-is-bootstrap v0.5) had a
// deadline; an ordinary channel that opened and never bound was kept as live
// for ever, because the peer's legacy pings kept its vitality up. On
// 2026-10-08 east's door held sixteen such peers (a kernel-4.84.0 application
// that pings but never sends a hello); every newcomer dialled eight of them,
// opened eight channels, bound one, and routed through one peer. A bound
// channel binds within a second (0.3 s observed); 30 s is generous. 0 = off.
const MESH_BIND_DEADLINE_MS    = 30_000;
// A macrotask hop for the native close in _retire (4.108.0): setImmediate in
// Node, a zero timeout in a browser. Never a microtask — a microtask still runs
// before the current callback's native frame returns.
const deferMacrotask = (typeof setImmediate === 'function') ? (fn) => setImmediate(fn) : (fn) => setTimeout(fn, 0);
const DC_LABEL         = 'axona';
const RETRY_AFTER_MS   = 5000;   // single retry after pc-failed (B10)
// Absolute ceiling on how long a peer may stay in negotiation WITHOUT ever
// opening a data channel. A PeerConnection that fails ICE does NOT autonomously
// reach 'closed' (only an explicit close does), and the ping/stale/send-fail
// eviction timers run ONLY on already-open channels — so a never-opened peer
// stuck in 'new'/'signaling'/'failed' (e.g. a responder, which gets no retry)
// would otherwise sit in _peers forever, keeping hasPeer() true and no-op'ing
// connectViaRelay's idempotency guard permanently (it could never reconnect
// bridgeless). This watchdog tears such a peer down, freeing the slot so
// discovery can re-drive, and bounds the offerer retry loop. Generous so it is
// a safety net, not a primary mechanism: healthy channels open in well under it.
const NEGOTIATION_DEADLINE_MS = 30000;
/** Row 13: _retire reasons on a never-opened channel that mean the attempt
 *  FAILED (as opposed to being retried or the mesh going away). */
// Has the PC applied a remote SDP? A browser's RTCPeerConnection returns null
// until one is set; node-datachannel 0.33.4's polyfill returns a NEW, TRUTHY,
// EMPTY RTCSessionDescription (type undefined) every time, so a bare
// `pc.remoteDescription` test passed before any SDP and a candidate that beat
// the offer or answer went to libdatachannel and was lost ("Got a remote
// candidate without remote description"; probed 2026-10-22, 4.120.0). The type
// is set on both runtimes exactly when a description is.
export function hasRemoteDescription(pc) {
  const rd = pc ? pc.remoteDescription : null;
  return !!(rd && rd.type);
}

// 'not-sent' (4.162.0): the transport had NO path for the offer (no mesh route
// taken, no door sink, no bridge socket). Nothing reached the far node.
const NEGOTIATION_FAILED_REASONS = new Set(['negotiation-timeout', 'pc-closed', 'peer-left', 'disconnect', 'rejected', 'retry-refused', 'not-sent']);
// G2 (two-pool packet, axona-docs ca52384): replacements of an UNBOUND
// negotiation on one key are bounded. Past this many within the key's
// negotiation window the key SHEDS further attempts (refused on the wire
// with reason 'shed'), so deterministic replacement cannot be a signalling
// sink (Aster bc4fe433 §3).
const ATTEMPT_REPLACE_MAX = 3;
// One reaper interval drives EVERY per-peer liveness decision (see _reapTick):
// while never-opened it enforces NEGOTIATION_DEADLINE_MS; once open it folds the
// heartbeat death (heartbeat.deadMs), send-fail (SEND_FAIL_LIMIT) and stale-
// display (heartbeat.staleMs) transitions that used to live in three separate
// timers/methods. Its tick is heartbeat.reapMs (500 ms), well below staleMs so
// the stale→open display flip is observed promptly.

/**
 * Pull the DTLS certificate fingerprint out of an SDP blob.  WebRTC SDP
 * carries `a=fingerprint:<hash-alg> <HEX:HEX:…>` (session- or media-level);
 * this is the value the DTLS handshake actually authenticates the channel
 * with.  Returns a normalized `"<alg> <hexnocolons>"` string (alg + bytes,
 * lowercased, colons stripped) so it can be folded into the axona/4 CBV —
 * a bridge that terminates DTLS to MITM the mesh must present a DIFFERENT
 * cert on each leg, so the two endpoints derive divergent fingerprints and
 * the mutual signature fails.  Returns null if no fingerprint is present.
 */
function extractFingerprint(sdp) {
  if (typeof sdp !== 'string') return null;
  const m = sdp.match(/^a=fingerprint:(\S+)\s+([0-9A-Fa-f:]+)\s*$/m);
  if (!m) return null;
  return `${m[1].toLowerCase()} ${m[2].replace(/:/g, '').toLowerCase()}`;
}

// BigInt-aware JSON codec — shared by every channel so the wire
// format stays consistent across WebRTC data channels and the bridge
// WebSocket.
import { bigintReplacer, bigintReviver, utf8Bytes, WIRE_FRAME_CEILING } from '../wire.js';
// Bounded mesh degree (4.95.0) — the pure choice of which channel to release.
import { selectMeshRetire } from './mesh_degree.js';
import { ChannelLedger } from './channel_ledger.js';

// 4.161.0 door reserve. A node id on the mesh's signalling plane is 66
// lowercase hex; a bootstrap handle (c-self-<epoch>) is not.
const HEX_NODE_ID = /^[0-9a-f]{66}$/;
// retryAfterMs is clamped by every receiver so no responder can make it
// hammer or wait for ever (v0.6 item 2a).
const RETRY_AFTER_MIN_MS = 1000;
const RETRY_AFTER_MAX_MS = 30_000;
const BOOT_RETRY_MAX = 15;
function clampRetryAfter(v) {
  const n = Number(v);
  if (!Number.isFinite(n)) return null;
  return Math.min(RETRY_AFTER_MAX_MS, Math.max(RETRY_AFTER_MIN_MS, Math.round(n)));
}
import { RttEstimator } from '../rtt.js';

// ── ICE configuration ───────────────────────────────────────────────
//
// STUN servers let each peer discover its public-facing (post-NAT)
// IP and offer that as a candidate.  Cross-NAT pairs (e.g., a phone
// on cellular talking to a laptop on home Wi-Fi) need STUN — without
// it, peers only see each other's private host IPs and can't reach
// each other.
//
// We use Google's free public STUN servers — stable, ubiquitous for
// WebRTC dev.  For production we'd consider self-hosting to avoid
// the soft dependency.
//
// TURN (relay) entries are NOT hardcoded.  The bridge hands us an
// HMAC-signed short-lived (2h) credential in its `welcome` message;
// we cache it via `setTurnConfig()` and splice it into the iceServers
// list whenever we build a fresh RTCPeerConnection.  This means the
// shipped peer JS contains zero long-term TURN credentials — anyone
// View-Source-ing axona.net learns nothing useful about how to use
// our relay.  If the bridge ever omits TURN config (e.g. its
// TURN_AUTH_SECRET env isn't set), we gracefully degrade to
// STUN-only — direct ICE still works for most pairs.
const STUN_SERVERS = [
  { urls: 'stun:stun.l.google.com:19302'  },
  { urls: 'stun:stun1.l.google.com:19302' },
];

/**
 * @typedef {object} PeerState
 * @property {string} peerId
 * @property {'offerer' | 'responder'} role
 * @property {'new' | 'signaling' | 'datachannel-opening' | 'open' | 'stale' | 'failed' | 'closed'} state
 * @property {RTCPeerConnection | null} pc
 * @property {RTCDataChannel    | null} dc
 * @property {number} since        — epoch ms when state row first created
 * @property {number} openedAt     — epoch ms when DC opened, 0 otherwise
 * @property {number} pings
 * @property {number} pongs
 * @property {number} lastPongAt
 * @property {number[]} rttBuffer
 * @property {RTCIceCandidateInit[]} pendingCandidates  — queued before remote desc
 * @property {number | null} pingTimer
 * @property {number | null} reaperTimer  — single liveness reaper (see _reapTick)
 * @property {number} sendFailures        — consecutive dc.send() throws
 * @property {number | null} retryTimer
 * @property {boolean} retryUsed
 * @property {string | null} localCand   — 'host'|'srflx'|'prflx'|'relay'|null
 * @property {string | null} remoteCand  — same; nominated candidate pair types
 * @property {number | null} pathPollTimer
 */

export class MeshManager {
  /**
   * @param {Object} opts
   * @param {Function} opts.sendSignal
   * @param {Function} [opts.log]
   * @param {Object}  [opts.degree]  BOUNDED MESH DEGREE (4.95.0). Omit it and
   *   this manager behaves exactly as it always has: a channel to every peer.
   *   That default is deliberate — a browser or a relay on a small mesh wants
   *   every channel it can get, and only a BRIDGE has a reason to be a mediocre
   *   node on purpose. See mesh_degree.js for the selection and its limits.
   * @param {number}   [opts.degree.maxPeers=0]     0 or absent ⇒ unbounded
   * @param {number}   [opts.degree.slack=2]        hysteresis above the cap
   * @param {number}   [opts.degree.intervalMs]     ≥1 retirement per this long
   * @param {number}   [opts.degree.cooldownMs]     do not re-dial a retiree for this long
   * @param {number}   [opts.degree.minUptimeMs]    an open channel must be this old
   * @param {(peerId:string)=>string|null} [opts.degree.regionOf]     peerId → keyspace region
   * @param {(peerId:string)=>boolean}     [opts.degree.isProtected]  peerId carries an obligation
   */
  constructor({ sendSignal, log, degree = null, ledger = null, heartbeat = null, bindDeadlineMs = MESH_BIND_DEADLINE_MS }) {
    this._sendSignal = sendSignal;
    this._log = log ?? (() => {});
    // Bind deadline for EVERY channel (see MESH_BIND_DEADLINE_MS). A finite
    // non-negative number sets it; 0 disables; anything else keeps the default.
    this._bindDeadlineMs = (Number.isFinite(bindDeadlineMs) && bindDeadlineMs >= 0) ? bindDeadlineMs : MESH_BIND_DEADLINE_MS;
    // The heartbeat contract (one pinger per channel; see HEARTBEAT_DEFAULTS).
    // An object overrides fields; anything else keeps the defaults.
    this._hb = Object.freeze({ ...HEARTBEAT_DEFAULTS, ...(heartbeat && typeof heartbeat === 'object' ? heartbeat : {}) });
    // CHANNEL LEDGER (Hold-and-Fill row 3): one record per RTCPeerConnection
    // keyed by its incarnation tag, one per bound identity; counts and a
    // predicate, no dial, no close, and with the default `enforce: false` no
    // refusal either — a would-be refusal is counted. `ledger: false` turns
    // it off; an object sets bounds. See channel_ledger.js.
    /** PCs whose close was issued and not yet confirmed, by incarnation tag,
     *  so an escalation can force a second close on the same object. */
    this._closingPcs = new Map();
    this._ledger = (ledger === false) ? null
      : new ChannelLedger({
          ...(ledger && typeof ledger === 'object' ? ledger : {}),
          log: (ev, data) => this._log(ev, data),
          // ESCALATE: a second pc.close() on the unconfirmed PC. The ledger
          // keeps the record CLOSING and charged until 'closed' arrives.
          onEscalate: (t, meshId) => {
            const pc = this._closingPcs.get(t);
            this._log('close-escalate', { peerId: meshId, inc: t, hadPc: !!pc });
            if (pc) { try { pc.close(); } catch (err) { this._log('close-escalate-threw', { inc: t, err: err?.message }); } }
          },
        });
    // CONNECTION INCARNATION (4.101.0, council 6a46f038). A peerId is the
    // bridge's connection handle and a same-process retry reuses it, so it
    // cannot tell one RTCPeerConnection from the next. Every PC gets `inc`:
    // a random per-instance run tag plus a counter. Carried on every
    // per-connection log event and set on the PC as `axonaInc` so a host's
    // own observer (the relay's ice-pair line) can join on it. Never
    // persisted, never sent to a peer, never a node identity.
    this._incRun = (() => {
      try { const b = new Uint8Array(4); globalThis.crypto.getRandomValues(b);
            return Array.from(b, (x) => x.toString(16).padStart(2, '0')).join(''); }
      catch { return Math.floor(Math.random() * 0xffffffff).toString(16).padStart(8, '0'); }
    })();
    this._incSeq = 0;
    // ── Bounded degree (off unless a cap is configured) ────────────────
    const d = degree || {};
    this._degreeMax       = Number.isFinite(d.maxPeers) ? Math.max(0, d.maxPeers) : 0;
    this._degreeSlack     = Number.isFinite(d.slack)      ? d.slack      : MESH_DEGREE_SLACK;
    this._degreeInterval  = Number.isFinite(d.intervalMs) ? d.intervalMs : MESH_DEGREE_INTERVAL_MS;
    this._degreeCooldown  = Number.isFinite(d.cooldownMs) ? d.cooldownMs : MESH_DEGREE_COOLDOWN_MS;
    this._degreeMinUptime = Number.isFinite(d.minUptimeMs) ? d.minUptimeMs : MESH_DEGREE_MIN_UPTIME_MS;
    this._degreeRegionOf  = typeof d.regionOf === 'function' ? d.regionOf : () => null;
    this._degreeProtected = typeof d.isProtected === 'function' ? d.isProtected : () => false;
    /** peerId → epoch ms of the retirement that put it in cooldown. */
    this._retiredRecently = new Map();
    this._lastRetireAt    = 0;
    this._degreeRetired   = 0;
    this._degreeRefused   = 0;
    /** Monotonic enforcement-pass counter; the obligation reader caches on it. */
    this._degreePass      = 0;
    // ── Socket-is-bootstrap v0.5 (axona-docs 7a27d24) ──────────────────
    // ATTEMPT ID (§ Signalling domains, Aster 96992789 A / 156d2e1d 4): the
    // offerer mints one per attempt and carries it in the offer; the
    // responder stores it with the key and echoes it in its answer and every
    // candidate; both ends drop a frame whose attempt is not the key's
    // current one. A frame with NO attempt id is legacy and accepted as the
    // current attempt ONLY where the attempt policy does not require one;
    // on a key the policy names (a bridge's door keys, a client's reserved
    // bridge id) a missing id is dropped, so a negotiated door session never
    // runs with the check off.
    this._attemptSeq    = 0;
    this.attemptStats   = { stale: 0, missing: 0, replaced: 0, ignoredOnOpen: 0,
      // G2/G5: replacements shed past ATTEMPT_REPLACE_MAX; reject frames sent,
      // received and applied, and received but stale (wrong attempt / no state).
      shed: 0, rejectSent: 0, rejectRecv: 0, rejectStale: 0 };
    this._attemptPolicy = null;   // { requireFor(peerId) → boolean } or null
    // G2: replacement count per key within the negotiation window
    // (peerId → { n, at }); read against NEGOTIATION_DEADLINE_MS.
    this._replaceCounts = new Map();
    // G1/G4: the two-pool profile the ledger is armed with, or null.
    this._pools = this._ledger?.pools ?? null;
    // G5: this process's generation on the wire — the per-run tag every
    // incarnation and attempt id already carries.
    this._generation = this._incRun;
    // DEGREE POLICY (§ Make room, § Capacity): a bridge marks door channels
    // PROVISIONAL until their identity binds. The degree pass counts and
    // retires only non-provisional channels; provisional ones are bounded by
    // `maxProvisional` (the newest is retired above it) and by
    // `bindDeadlineMs` (a channel still provisional that long is retired),
    // because the ledger's inbound count covers only pre-open records and the
    // negotiation deadline is cleared at open (Aster 156d2e1d 1–2).
    this._degreePolicy  = null;   // { isProvisional(peerId), maxProvisional, bindDeadlineMs } or null
    this._makeRoomRetired = 0;
    this._provisionalRefused = 0;
    // 4.161.0 DOOR RESERVE (Connection-Headroom v0.6, Orion a20b9e5b, Aster
    // 45f3ba3d). Null until a bridge installs it (setReservePolicy); every
    // other node is unaffected. See setReservePolicy and _retireOne.
    this._reserve = null;
    /** inc → { peerId, caller, at }: channels retired for capacity whose close the ledger has not yet confirmed GONE. */
    this._pendingRetire = new Map();
    this._restoreTimer = null;
    this._reserveStats = { retiredToTarget: 0, retiredByDegree: 0, headroomShort: 0, lastShort: null, restoreStarts: 0, refusedCooldown: 0 };
    /** key → { attempt, tries, timer, gen }: the ONE door-retry timer per bootstrap key (v0.6 item 2a, Aster 30837d12 point 3). */
    this._bootRetry = new Map();
    this._bindTimeouts  = 0;
    /** @type {Map<string, PeerState>} */
    this._peers = new Map();
    /** Absolute negotiation deadline (ms) per peerId, set on the FIRST
     *  not-yet-connected negotiation and preserved across retries, so a peer
     *  that never opens is bounded in total negotiation time — not per-attempt.
     *  @type {Map<string, number>} */
    this._negotiationDeadline = new Map();
    /** @type {Set<(peers: PeerState[]) => void>} */
    this._listeners = new Set();
    /** @type {string | null} */
    this._myId = null;
    /** @type {{urls: string[]|string, username: string, credential: string} | null} */
    this._turn = null;

    // Inbound frame census — see _countFrame() and the note in dc.onmessage.
    /** @type {Map<string, {n:number, bytes:number}>} */
    this._frameCounts = new Map();
    this._frameSince  = Date.now();

    // ── v0.4.0 — Transport-contract hooks ──────────────────────────────
    //
    // These let a WebRTCTransport instance (src/transport.js) ride on
    // top of MeshManager without touching its existing UI-driving
    // state machine.  Two new event channels:
    //
    //   onMessage(cb)  — fired for every non-ping/non-pong frame that
    //                    arrives on a data channel.  The Transport's
    //                    req/res/ntf envelopes flow through here.
    //
    //   onPeerLost(cb) — fired when a peer's data channel goes from
    //                    open to closed/failed.  Used by Transport to
    //                    fire its `onPeerDied` listeners and reject
    //                    outstanding requests to that peer.
    //
    // The existing application-level ping/pong remains the UI's source
    // of liveness signal (drives indicator colors).  WebRTCTransport
    // reads `getLatency(peerId)` for AP scoring and `isConnected(peerId)`
    // for cap-admission checks; both derive from existing per-peer state.
    /** @type {Set<(peerId: string, message: any) => void>} */
    this._messageListeners = new Set();
    /** @type {Set<(peerId: string) => void>} */
    this._peerLostListeners = new Set();
    /** Row 13: never-opened negotiations that failed. @type {Set<(peerId: string, reason: string) => void>} */
    this._negotiationFailedListeners = new Set();
    // v2.0.2 — per-frame ping/pong traffic notifications.  Without
    // this, application UIs that want a "channel is actually moving
    // bytes" indicator have to roll their own (see axona-peer's
    // standalone mesh.js).  Subscribers get callback(peerId, kind)
    // where kind is 'sent' on each ping-out and 'recv' on each
    // pong-in.  Used by the demo's dot strip to drive a per-peer
    // pulse animation that fades out within a second if the channel
    // stops moving bytes.
    /** @type {Set<(peerId: string, kind: 'sent'|'recv') => void>} */
    this._pingTrafficListeners = new Set();
  }

  // ── External lifecycle ────────────────────────────────────────────

  setMyId(id) {
    this._myId = id;
  }

  /** Record one inbound mesh frame. O(1), allocation-free on the hot path. */
  _countFrame(kind, bytes) {
    let row = this._frameCounts.get(kind);
    if (!row) { row = { n: 0, bytes: 0 }; this._frameCounts.set(kind, row); }
    row.n++;
    row.bytes += bytes;
  }

  /**
   * What is arriving on the mesh, and how fast.
   *
   * @param {{reset?: boolean}} [opts] reset:true zeroes the counters and
   *   restarts the window — use it to measure a specific interval rather than
   *   everything since the tab opened, which is what makes a rate meaningful.
   * @returns {{sinceMs:number, total:number, perSec:number, bytesPerSec:number,
   *            byType:Object<string,{n:number,perSec:number,bytes:number}>}}
   */
  frameStats(opts = {}) {
    const sinceMs = Math.max(1, Date.now() - this._frameSince);
    const secs = sinceMs / 1000;
    let total = 0, bytes = 0;
    const byType = {};
    // Sorted loudest-first: the question this answers is always "what is the
    // biggest contributor", and an unsorted dump of 20 frame types buries it.
    const rows = [...this._frameCounts.entries()].sort((a, b) => b[1].n - a[1].n);
    for (const [kind, row] of rows) {
      total += row.n;
      bytes += row.bytes;
      byType[kind] = { n: row.n, perSec: +(row.n / secs).toFixed(1), bytes: row.bytes };
    }
    const out = {
      sinceMs,
      total,
      perSec: +(total / secs).toFixed(1),
      bytesPerSec: Math.round(bytes / secs),
      byType,
    };
    if (opts.reset) { this._frameCounts.clear(); this._frameSince = Date.now(); }
    return out;
  }

  /** Cache the bridge-supplied TURN credential (or null to clear).
   *  Future PCs use this; existing PCs keep their original config. */
  setTurnConfig(turn) {
    this._turn = turn ?? null;
    this._log('turn-config', {
      hasTurn: !!turn,
      username: turn?.username ?? null,
      urlCount: Array.isArray(turn?.urls) ? turn.urls.length : (turn ? 1 : 0),
    });
  }

  /** Build a fresh RTCConfiguration from STUN + the cached TURN. */
  _iceConfig() {
    const iceServers = [...STUN_SERVERS];
    if (this._turn) iceServers.push(this._maybeEncodeTurn(this._turn));
    return { iceServers };
  }

  // TURN REST credentials under Node (#343). The bridge-minted username is
  // `<expiry>:<token>` — a colon BY DESIGN (RFC-style TURN REST). Browsers
  // pass {urls, username, credential} to the native stack intact, but
  // node-datachannel's polyfill flattens them into a URL string
  // `turn:USERNAME:CREDENTIAL@host:port`, and libdatachannel re-parses that
  // by splitting on colons — the embedded colon truncates the username to
  // the timestamp half, the HMAC (computed over the FULL username) can never
  // match, coturn 401s, and no relay candidate is ever gathered. This is why
  // every NAT↔NAT node-process pair was an island (three-way experiment
  // 2026-07-21: native-struct control ✓, raw-colon polyfill ✗, pct-encoded ✓
  // — libdatachannel DOES percent-decode userinfo). Percent-encode the
  // credentials before they reach the flattener — but ONLY under Node: a
  // browser's native stack sends the fields literally, and an encoded
  // username would break its HMAC instead.
  _maybeEncodeTurn(turn) {
    const isBrowser = typeof window !== 'undefined' && typeof window.document !== 'undefined';
    if (isBrowser || !turn || typeof turn.username !== 'string') return turn;
    return {
      ...turn,
      username: encodeURIComponent(turn.username),
      credential: typeof turn.credential === 'string' ? encodeURIComponent(turn.credential) : turn.credential,
    };
  }

  /** Subscribe to mesh-state changes.  Returns an unsubscribe fn. */
  onChange(callback) {
    this._listeners.add(callback);
    return () => this._listeners.delete(callback);
  }

  /**
   * v0.4.0 — Subscribe to incoming Transport-level frames from peers.
   * The callback fires with `(peerId, parsedMessage)` for every JSON
   * message that's NOT an internal ping/pong (those drive the UI's
   * indicator state and stay private to MeshManager).
   * Returns an unsubscribe fn.
   */
  onMessage(callback) {
    this._messageListeners.add(callback);
    return () => this._messageListeners.delete(callback);
  }

  /**
   * v0.4.0 — Subscribe to peer-death events.  Fires once when a peer's
   * data channel transitions from `open` to a teardown state
   * (peer-left, pc-failed, pc-closed, or local dispose/reset).  The
   * Transport contract's `onPeerDied` semantics ride this signal.
   * Returns an unsubscribe fn.
   */
  onPeerLost(callback) {
    this._peerLostListeners.add(callback);
    return () => this._peerLostListeners.delete(callback);
  }

  /**
   * Row 13 (Hold-and-Fill v0.5/v0.7, axona-docs 4334504, 95c2ff4): a
   * negotiation that NEVER OPENED ended. onPeerLost fires only for a channel
   * that had opened (see _retire), so class A — pc-failed / negotiation
   * timeout before dc-open — had no signal and the kernel could not write a
   * loss mark for it (Vega b8bd9ec3). Fires `callback(peerId, reason)` from
   * _retire when the channel never opened, for the reasons that mean the
   * attempt FAILED: 'negotiation-timeout', 'pc-closed', 'peer-left',
   * 'disconnect' (a cancelled attempt). Not for 'retry' (the same attempt
   * continues), 'dispose' or 'reset' (the mesh is going away). Returns an
   * unsubscribe fn.
   * @param {(peerId: string, reason: string) => void} callback
   */
  onNegotiationFailed(callback) {
    this._negotiationFailedListeners.add(callback);
    return () => this._negotiationFailedListeners.delete(callback);
  }

  /** Row 8: the incarnation token of the channel currently serving `peerId`,
   *  or null. A dial site records it beside its guard token so a terminal
   *  event from another incarnation of the same peer is told apart. */
  incFor(peerId) { return this._peers.get(peerId)?.inc ?? null; }

  /** P3 (Mesh Partition Self-Heal v0.2, kernel 4.126.0): the kernel learned,
   *  after handing an offer to the mesh relay, that the offer could NOT be
   *  delivered (the pre-send veto, a terminal-not-target verdict, a pre-send
   *  stop code). Until this existed the never-opened PC, its pending slot and
   *  its ledger charge stood for the full NEGOTIATION_DEADLINE_MS and then
   *  counted as a failure of the identity. This retires the negotiation NOW,
   *  for the attempt the kernel names only (a newer attempt on the same key
   *  is untouched), with a reason that is NOT a negotiation failure: no
   *  onNegotiationFailed listener fires, the kernel keeps its own books.
   *  Refused (false) for an unknown key, an opened channel, or a stale attempt. */
  abortNegotiation(peerId, attempt = null, reason = 'no-path') {
    const state = this._peers.get(peerId);
    if (!state || state.openedAt > 0) return false;
    if (attempt != null && state.attempt !== attempt) return false;
    this._log('negotiation-aborted', { peerId, inc: state.inc ?? null, attempt: state.attempt ?? null, reason, ms: Date.now() - state.since });
    this._retire(peerId, reason);
    return true;
  }

  /**
   * v2.0.2 — Subscribe to per-frame ping/pong traffic on each peer
   * data channel.  Fires `callback(peerId, 'sent')` immediately after
   * each outgoing ping and `callback(peerId, 'recv')` on each incoming
   * pong.  The application-level ping loop runs at 1 Hz, so a healthy
   * peer triggers two callbacks per second.  Use this to drive a
   * "channel is moving bytes" UI indicator that decouples from the
   * state machine — a peer stuck in a half-open state stops blinking
   * within ~1 s of the underlying socket going dark.
   * Returns an unsubscribe fn.
   *
   * @param {(peerId: string, kind: 'sent'|'recv') => void} callback
   */
  onPingTraffic(callback) {
    this._pingTrafficListeners.add(callback);
    return () => this._pingTrafficListeners.delete(callback);
  }

  /** @private — internal fan-out helper for onPingTraffic. */
  _emitPingTraffic(peerId, kind) {
    if (this._pingTrafficListeners.size === 0) return;
    for (const cb of this._pingTrafficListeners) {
      try { cb(peerId, kind); }
      catch (err) {
        this._log('ping-traffic-listener-threw', {
          peerId, kind, err: err.message,
        });
      }
    }
  }

  /**
   * v0.4.0 — Send a JSON-serializable payload to a peer's data channel.
   * Synchronous; throws if the peer isn't currently open.  Used by
   * WebRTCTransport to write req / res / ntf envelopes onto the wire.
   * The existing ping/pong loop continues independently of this.
   */
  send(peerId, payload) {
    const state = this._peers.get(peerId);
    if (!state || state.dc?.readyState !== 'open') {
      throw new Error(`mesh.send: peer ${peerId} not open`);
    }
    // BigInt-aware replacer: the Axona wire protocol carries BigInt
    // node IDs through req/res/ntf bodies; native JSON.stringify
    // throws on BigInts.  Serialise as "<digits>n" suffixed strings;
    // the receiver's dc.onmessage parses with the inverse reviver.
    const text = JSON.stringify(payload, bigintReplacer);
    // 4.164.0 THE DOOR COUNTS. Every frame the kernel builds is meant to be at
    // or under WIRE_FRAME_CEILING. This does NOT refuse one that is over: the
    // merge export and any producer not yet inventoried still send frames that
    // channels carry today, and refusing them would lose what now arrives. It
    // names them, by type, at most once a minute each, so the next change works
    // from a list and not from a guess. (A length under a third of the ceiling
    // cannot be over it in UTF-8, so the common frame costs one comparison.)
    if (text.length * 3 > WIRE_FRAME_CEILING) {
      const bytes = utf8Bytes(text);
      if (bytes > WIRE_FRAME_CEILING) this._noteOverCeiling(payload, bytes);
    }
    state.dc.send(text);
  }

  _noteOverCeiling(payload, bytes) {
    const kind = `${payload?.type ?? payload?.k ?? '?'}/${payload?.body?.type ?? '-'}`;
    const m = (this._overCeiling ??= new Map());
    const now = Date.now();
    const e = m.get(kind) ?? { count: 0, max: 0, loggedAt: 0, total: 0 };
    e.count++; e.total++; if (bytes > e.max) e.max = bytes;
    if (now - e.loggedAt >= 60_000) {
      // WHO BUILT IT (4.164.0, after the first testnet run logged a 66,296-byte
      // REPLAYUP and could not say whose it was). A routed frame leaves its
      // builder with hops 1 and is forwarded with hops above 1, so `built` tells
      // a frame this node made from one it is passing along. The counts and the
      // part and corr marks tell a cut push from an uncut one and a merge frame
      // from a plain pull answer. No body, no id beyond a prefix.
      const b = payload?.body, p = b?.payload;
      const shape = (b && typeof b === 'object') ? {
        built: b.hops === 1,
        hops: Number.isFinite(b.hops) ? b.hops : null,
        origin: typeof b.originId === 'string' ? b.originId.slice(0, 10) : null,
        pathLen: Array.isArray(b.path) ? b.path.length : 0,
        rpathLen: Array.isArray(b.rpath) ? b.rpath.length : 0,
        msgs: Array.isArray(p?.msgs) ? p.msgs.length : null,
        dels: Array.isArray(p?.dels) ? p.dels.length : null,
        part: Number.isInteger(p?.part) ? `${p.part}/${p.of}` : null,
        corr: typeof p?.corr === 'string',
        topic: typeof p?.topicId === 'string' ? p.topicId.slice(0, 12) : null,
      } : {};
      this._log('frame-over-ceiling', { kind, bytes, max: e.max, count: e.count, total: e.total, ceiling: WIRE_FRAME_CEILING, ...shape });
      e.loggedAt = now; e.count = 0;
    }
    m.set(kind, e);
  }

  /** Frames sent over the wire ceiling since start, by kind: { kind: { total, max } }. */
  overCeilingStats() {
    const out = {};
    for (const [k, e] of (this._overCeiling ?? [])) out[k] = { total: e.total, max: e.max };
    return out;
  }

  /**
   * v0.4.0 — Whether a data channel to peer is currently open.
   * Cheap O(1) check used by Transport.isConnected.
   */
  isConnected(peerId) {
    return this._peers.get(peerId)?.dc?.readyState === 'open';
  }

  /**
   * SUSPECT (Perimeter v0.2 §B): the channel is open but nothing has been
   * received for longer than heartbeat.staleMs. Routing confidence only —
   * the channel stays charged in the ledger and is closed only by the
   * heartbeat's own dead eviction (pong-timeout), never by this reading.
   */
  isStale(peerId) {
    return this._peers.get(peerId)?.state === 'stale';
  }

  /**
   * Whether we hold ANY peer state for `peerId` — including an in-progress
   * negotiation (new / signaling / datachannel-opening), not just an open
   * channel.  connectViaRelay uses this so a repeated connect request (peer
   * discovery fires more than once) does NOT call `_initiateTo` again and
   * overwrite the in-flight RTCPeerConnection, which would restart ICE and
   * prevent the negotiation from ever completing.  A failed/timed-out
   * negotiation is torn down (`_retire` deletes the entry), so this frees up
   * for a genuine retry.
   */
  hasPeer(peerId) {
    return this._peers.has(peerId);
  }

  /**
   * Count of peers still NEGOTIATING — a channel is forming but has never
   * opened (`openedAt === 0`).  Each holds a live RTCPeerConnection, so this is
   * the in-flight connection-setup load.  Used to throttle new relay connects
   * (connectViaRelay): an attacker spraying gossip introductions with distinct
   * fabricated peerIds would otherwise drive unbounded concurrent negotiations.
   * Self-healing: the negotiation watchdog reaps a stuck never-opened entry
   * after NEGOTIATION_DEADLINE_MS, so the count falls again on its own — no
   * external completion signal needed (a never-opened teardown fires no
   * onPeerLost, so a counter maintained elsewhere could not be decremented).
   */
  pendingNegotiations() {
    let n = 0;
    for (const st of this._peers.values()) if (!(st.openedAt > 0)) n++;
    return n;
  }

  /**
   * v0.4.0 — Most recent RTT to peer in milliseconds, or -1 if not
   * known yet (no completed ping/pong round-trip).  Equivalent to the
   * Transport contract's `getLatency`.
   */
  getLatency(peerId) {
    const state = this._peers.get(peerId);
    if (!state) return -1;
    const last = state.rttBuffer.at(-1);
    return (typeof last === 'number') ? last : -1;
  }

  /**
   * 4.148.0 — the smoothed round trip of the channel to `peerId`, or null
   * when there is no such channel. A channel with no sample yet answers with
   * `cold: true`. Read-only; nothing in the kernel acts on it.
   */
  getRtt(peerId) {
    const state = this._peers.get(peerId);
    if (!state || !state.rttEst) return null;
    return state.rttEst.snapshot();
  }

  /** Snapshot of all known peers, suitable for rendering. */
  getPeers() {
    return [...this._peers.values()].map(p => ({
      peerId:     p.peerId,
      role:       p.role,
      state:      p.state,
      since:      p.since,
      openedAt:   p.openedAt,
      pings:      p.pings,
      pongs:      p.pongs,
      lastPongAt: p.lastPongAt,
      pinger:     p.pinger,
      lastRxAt:   p.lastRxAt,
      takeovers:  p.takeovers,
      peerLegacy: p.peerLegacy,
      rttLast:    p.rttBuffer.at(-1) ?? null,
      rttAvg:     p.rttBuffer.length
                    ? p.rttBuffer.reduce((a, b) => a + b, 0) / p.rttBuffer.length
                    : null,
      // Nominated candidate-pair types — null until the DC opens and
      // we've had a chance to inspect getStats().  Either end being
      // 'relay' means this specific connection is going through TURN.
      localCand:  p.localCand,
      remoteCand: p.remoteCand,
    }));
  }

  /**
   * DTLS fingerprints for the link to `peerId`, parsed from the local
   * and remote session descriptions.  Returns `{ local, remote }`
   * (normalized `"<alg> <hex>"` strings) once both descriptions are in
   * place — which, by the time any data-channel frame can arrive, they
   * always are (the DTLS handshake that opened the channel consumed
   * them).  Returns null before then, or if a fingerprint line is
   * missing.  The mesh axona/4 handshake folds these into its CBV so the
   * signed transcript is bound to the actual DTLS channel (finding A-1).
   */
  fingerprintsFor(peerId) {
    const st = this._peers.get(peerId);
    if (!st || !st.pc) return null;
    const local  = extractFingerprint(st.pc.localDescription?.sdp);
    const remote = extractFingerprint(st.pc.remoteDescription?.sdp);
    if (!local || !remote) return null;
    return { local, remote };
  }

  /** Disconnect from everyone and stop all timers. */
  dispose() {
    if (this._restoreTimer) { clearInterval(this._restoreTimer); this._restoreTimer = null; }
    for (const r of this._bootRetry.values()) if (r.timer) clearTimeout(r.timer);
    this._bootRetry.clear();
    this._pendingRetire.clear();
    for (const id of [...this._peers.keys()]) {
      this._retire(id, 'dispose', { immediateClose: true });
    }
    this._negotiationDeadline.clear();
    this._listeners.clear();
    // Row 3: a disposed mesh has no transport left to confirm a close, so
    // the ledger's escalation timers are cleared with everything else. The
    // records are not released; nothing will read them again.
    this._ledger?.dispose();
    this._closingPcs.clear();
  }

  /**
   * Tear down every WebRTC peer but keep listeners + myId intact.
   * Used by the page-resume handler: when the device wakes from sleep
   * or the tab returns from background, every PC and DataChannel is
   * likely zombie — the remote side has long since seen us go away.
   * Easier to nuke and let the bridge's peer-list rebuild than to try
   * to detect-and-renegotiate per peer.
   */
  reset() {
    for (const id of [...this._peers.keys()]) {
      this._retire(id, 'reset');
    }
    this._negotiationDeadline.clear();
    this._notify();
  }

  /**
   * Public: tear down a single channel by meshId.  Used to close a
   * REDUNDANT channel to a peer we're already connected to under a
   * different meshId (duplicate-identity dedup after glare / reconnect
   * churn — see WebRTCTransport.bindPeer).  Fires the normal onPeerLost
   * path for that meshId and re-renders.  No-op if the meshId is unknown.
   *
   * @param {string} meshId
   * @param {string} [reason]
   */
  disconnect(meshId, reason = 'disconnect') {
    if (!this._peers.has(meshId)) return;
    this._retire(meshId, reason);
    this._notify();
  }

  _notify() {
    const snap = this.getPeers();
    for (const cb of this._listeners) {
      try { cb(snap); } catch (err) { console.error('mesh listener threw', err); }
    }
  }

  // ── Inbound events from the bridge layer ──────────────────────────

  onPeerList(peerIds) {
    for (const id of peerIds) {
      if (id === this._myId)   continue;
      if (this._peers.has(id)) continue;
      if (this._inRetireCooldown(id)) continue;   // we just let this one go
      this._initiateTo(id);
    }
    this._notify();
  }

  onPeerJoined(peerId) {
    if (peerId === this._myId)   return;
    if (this._peers.has(peerId)) return;
    if (this._inRetireCooldown(peerId)) return;   // we just let this one go
    this._acceptFrom(peerId);
    this._notify();
  }

  /**
   * Did we retire this peer recently enough that re-opening would just undo it?
   *
   * THIS IS THE ANTI-THRASH GUARD AND IT IS NOT OPTIONAL. The WebSocket side
   * graduates with close code 4200, which the remote kernel reads as "you are
   * meshed, do not reconnect". A DataChannel close carries no such word: the
   * remote sees an ordinary teardown and its next peer-list refresh initiates
   * again. So the cap has to hold OUR door, not just close the channel —
   * otherwise a bridge at cap retires and re-accepts the same peer for ever,
   * which is the create-and-destroy cycle measured at 2.8/s on the west bridge
   * wearing a different costume.
   *
   * Inert when no cap is configured: nothing is ever retired, so nothing is
   * ever in cooldown.
   */
  /** 4.162.0 (Orion DRB-2): is `peerId` inside its retire cooldown NOW? A
   *  read that expires: an entry past the cooldown is deleted, so a channel
   *  retired once is not exempt from retirement for the life of the node.
   *  Counts nothing (unlike `_inRetireCooldown`, which counts a refusal). */
  _cooldownActive(peerId, now = Date.now()) {
    const at = this._retiredRecently.get(peerId);
    if (at == null) return false;
    if ((now - at) < this._degreeCooldown) return true;
    this._retiredRecently.delete(peerId);
    return false;
  }
  _cooldownLeftMs(peerId, now = Date.now()) {
    const at = this._retiredRecently.get(peerId);
    return at == null ? 0 : Math.max(0, this._degreeCooldown - (now - at));
  }
  _inRetireCooldown(peerId) {
    const at = this._retiredRecently.get(peerId);
    if (at == null) return false;
    if ((Date.now() - at) < this._degreeCooldown) { this._degreeRefused++; return true; }
    this._retiredRecently.delete(peerId);
    return false;
  }

  /**
   * Hold the mesh at its configured degree by retiring one open channel.
   *
   * Called after a channel opens. Off unless `degree.maxPeers` was configured,
   * which is why every existing caller (browser, relay, test) is unaffected.
   * Hysteresis, one per interval and the cooldown above are the same three
   * anti-storm rules the bridge's WebSocket graduation uses.
   */
  _enforceDegree() {
    if (this._degreeMax <= 0) return;
    const now = Date.now();
    if (now - this._lastRetireAt < this._degreeInterval) return;

    const open = [];
    // Socket-is-bootstrap v0.5: provisional channels (open, identity not yet
    // bound, under a degree policy) are neither counted nor candidates here;
    // their bound is the policy's, and an incumbent is retired for one only
    // at its bind (retireForNewcomer).
    for (const st of this._peers.values()) if (st.openedAt > 0 && !this._isProvisional(st.peerId)) open.push(st);
    if (open.length <= this._degreeMax + this._degreeSlack) return;   // hysteresis

    // ONE OBLIGATION READ PER PASS, and the pass id is how that is enforced
    // (4.98.0). Aster's source read of 4.97.0: this map calls _degreeProtected
    // for EVERY open candidate, the resolver calls its provider each time, and
    // AxonaManager.obligedPeers() rebuilds its Set by walking every upstream
    // and every role on each call. So a single above-band pass repeated the
    // whole obligation walk once per resolved channel — 40 channels meant 40
    // walks, every 3 seconds. The code said "read once per enforcement pass"
    // in three separate comments and did not do it.
    //
    // The pass id lets the resolver cache within a pass and refresh on the
    // next, which is the contract that was claimed. It is deliberately NOT a
    // time-based cache: a stale duty set is the failure this protection exists
    // to prevent, and a pass boundary is the only honest place to refresh.
    const passId = ++this._degreePass;
    // 4.161.0: with a door reserve installed, the degree path retires ONLY
    // through the common step (v0.6 item 3a), which applies the trial and the
    // path rule and records the close as pending. Its need is the cap test
    // above, unchanged: `_retire` deletes the `_peers` entry at once, so the
    // open count already excludes closes the ledger still charges (Aster
    // 45f3ba3d). Without a reserve this pass is exactly as before.
    if (this._reserve) { this._retireOne('degree', { passId, open: open.length }); return; }
    const pick = selectMeshRetire(open.map((st) => ({
      id:          st.peerId,
      region:      this._degreeRegionOf(st.peerId),
      openedAt:    st.openedAt,
      rttMs:       this.getLatency(st.peerId),
      inCooldown:  this._cooldownActive(st.peerId, now),
      isProtected: !!this._degreeProtected(st.peerId, passId),
      cls:         this.classOf(st.peerId),   // G6: I before M (ingress fairness before coverage)
    })), { now, minUptimeMs: this._degreeMinUptime });
    if (!pick) return;

    this._retiredRecently.set(pick.id, now);
    this._lastRetireAt = now;
    this._degreeRetired++;
    this._log('mesh-degree-retire', {
      peerId: pick.id, region: pick.region, ageMs: pick.ageMs, rttMs: pick.rttMs,
      basis: pick.basis, open: open.length, cap: this._degreeMax,
    });
    this._retire(pick.id, 'degree-cap');

    // Bound the cooldown map: a long-lived bridge would otherwise accumulate an
    // entry per peer it has ever retired.
    if (this._retiredRecently.size > 1000) {
      for (const [k, t] of this._retiredRecently) {
        if (now - t > this._degreeCooldown) this._retiredRecently.delete(k);
      }
    }
  }

  // ── 4.161.0 DOOR RESERVE (Connection-Headroom v0.6) ─────────────────

  /**
   * Install the door-reserve policy. A BRIDGE calls this; nothing else does.
   *   isDoorKey(key)          true for a key this bridge's door minted (its own epoch)
   *   retryAfterMs(why, door) the hint for an sdp-reject, or null
   *   minPaths                other usable peers a door client must report (3)
   *   freshMs                 how old a paths report may be (default 2×ping + 2×tick)
   * null removes it. The ledger's profile carries the target (iTarget).
   */
  setReservePolicy(policy) {
    if (!policy) { this._reserve = null; if (this._restoreTimer) { clearInterval(this._restoreTimer); this._restoreTimer = null; } return; }
    const minPaths = Number.isInteger(policy.minPaths) && policy.minPaths >= 1 ? policy.minPaths : 3;
    const dfltFresh = 2 * this._hb.pingIntervalMs + 2 * this._hb.tickMs;
    const freshMs = Number.isFinite(policy.freshMs) && policy.freshMs > 0 ? policy.freshMs : dfltFresh;
    this._reserve = Object.freeze({
      isDoorKey: typeof policy.isDoorKey === 'function' ? policy.isDoorKey : () => false,
      retryAfterMs: typeof policy.retryAfterMs === 'function' ? policy.retryAfterMs : () => null,
      onRetire: typeof policy.onRetire === 'function' ? policy.onRetire : null,   // DRB-2: (peerId, boundNodeIdHex|null)
      minPaths, freshMs,
    });
    this._kickRestore();
  }

  _isDoorKey(key) { try { return !!this._reserve?.isDoorKey(key); } catch { return false; } }
  _retryAfterFor(why, door) {
    if (!this._reserve) return null;
    try { const v = this._reserve.retryAfterMs(why, door); return Number.isFinite(v) && v > 0 ? v : null; } catch { return null; }
  }

  /**
   * paths (v0.6 item 3a): DISTINCT peers other than `state`'s own, each with
   * an OPEN channel, an identity bound on it, a frame received inside the
   * heartbeat stale bound, and a node id outside the 0xFF (bridge) region.
   * Counted here because the transport's boundPeers() returns binding keys
   * only (Aster 30837d12). A hint for the far end's retirement choice; it is
   * no topology, root or custody claim.
   */
  _pathsFor(state, now = Date.now()) {
    // 4.162.0 (Orion DRB-1): judged by the identity the handshake BOUND on
    // the channel, never by its signalling key. A channel signalled through
    // the socket is keyed by a handle ('c2'), and counted as 0 before this.
    // DISTINCT identities; the data channel itself must be open.
    const own = state?.boundNodeId ?? null;
    const seen = new Set();
    for (const s of this._peers.values()) {
      if (s === state) continue;
      if (!(s.openedAt > 0) || !(s.boundAt > 0)) continue;
      if (s.state !== 'open') continue;
      if (s.dc && s.dc.readyState !== 'open') continue;
      if (!(now - (s.lastRxAt || 0) <= this._hb.staleMs)) continue;
      const nid = s.boundNodeId;
      if (typeof nid !== 'string' || !HEX_NODE_ID.test(nid) || nid.startsWith('ff')) continue;
      if (nid === own) continue;
      seen.add(nid);
    }
    return seen.size;
  }

  /** Keep the latest paths report on THIS channel incarnation's state. */
  _recordPaths(state, msg, now) {
    if (!('paths' in msg)) return;
    state.pathsSeen = true;
    state.pathsRpt = (Number.isInteger(msg.paths) && msg.paths >= 0 && msg.paths <= 10_000)
      ? { n: msg.paths, inc: state.inc, at: now }
      : null;   // invalid clears eligibility
  }

  /** Why a door client may not be retired now, or null when it may. */
  _pathBlock(st, now) {
    const pol = this._reserve;
    if (!pol) return null;
    if (!st.pathsSeen) return 'legacy';
    const r = st.pathsRpt;
    if (!r || r.inc !== st.inc || now - r.at > pol.freshMs) return 'stale';
    if (r.n < pol.minPaths) return 'bridgeOnly';
    return null;
  }

  /** May this door client be chosen? (exposed for the bridge and the fences) */
  pathEligible(key, now = Date.now()) {
    const st = this._peers.get(key);
    return !!st && this._pathBlock(st, now) === null;
  }

  /** Restore need: class-I charged + reserved, minus closes the ledger still charges, above the target. */
  _restoreNeed() {
    const L = this._ledger;
    if (!this._reserve || !L || L.iTarget === null) return 0;
    return L.chargedOf('I') + L.reservedOf('I') - L.closingOf('I') - L.iTarget;
  }

  /** Start the restore timer if the bridge is above its target (v0.6 item 3). */
  _kickRestore() {
    if (!this._reserve || this._restoreTimer) return;
    if (this._restoreNeed() <= 0) return;
    this._reserveStats.restoreStarts++;
    this._retireOne('restore');
    if (this._restoreNeed() <= 0) return;
    this._restoreTimer = setInterval(() => {
      if (this._restoreNeed() <= 0) { clearInterval(this._restoreTimer); this._restoreTimer = null; return; }
      this._retireOne('restore');
    }, this._degreeInterval);
    this._restoreTimer.unref?.();
  }
  /** The bridge calls this at a door bind (admit or switch): it starts the pass, it retires nothing itself. */
  kickRestore() { this._kickRestore(); }

  /**
   * THE common retirement step (v0.6 item 3a). On a node with a door reserve
   * it is the only way a channel is retired for capacity: the degree pass
   * and the restore pass both call it. Clock, need, eligibility, choice,
   * close-and-record, shortfall. Returns the retired key or null.
   */
  _retireOne(caller, { passId = null, open = null } = {}) {
    const now = Date.now();
    if (now - this._lastRetireAt < this._degreeInterval) return null;          // 1. clock, shared by every caller
    if (caller === 'restore' && this._restoreNeed() <= 0) return null;          // 2. need (degree: its own cap test, by the caller)
    const pid = passId ?? ++this._degreePass;
    const pol = this._reserve;
    const promoteMs = this._ledger?.pools?.promoteMs ?? 30_000;
    const short = { trial: 0, legacy: 0, bridgeOnly: 0, stale: 0 };
    // Every open, non-provisional channel goes to the selector, because its
    // region-balance rule counts occupancy over ALL of them (mesh_degree.js:
    // "including the ones that are not eligible"). A channel this step must
    // not take is passed as PROTECTED, never left out.
    const rows = [];
    let cands = 0;
    for (const st of this._peers.values()) {                                    // 3. eligibility
      if (!(st.openedAt > 0) || this._isProvisional(st.peerId)) continue;
      let held = false;
      if (st.inc && this._pendingRetire.has(st.inc)) held = true;
      else if (caller === 'restore' && this._ledger?.armed && this.classOf(st.peerId) !== 'I') held = true;
      else if (pol && this._isDoorKey(st.peerId)) {
        if (st.boundAt > 0 && now - st.boundAt < promoteMs) { short.trial++; held = true; }
        else { const why = this._pathBlock(st, now); if (why) { short[why]++; held = true; } }
      }
      const cooling = this._cooldownActive(st.peerId, now);   // DRB-2: expires; a cooling channel is no candidate
      if (!held && !cooling) cands++;
      rows.push({
        id:          st.peerId,
        region:      this._degreeRegionOf(st.peerId),
        openedAt:    st.openedAt,
        rttMs:       this.getLatency(st.peerId),
        inCooldown:  cooling,
        isProtected: held || !!this._degreeProtected(st.peerId, pid),
        cls:         this.classOf(st.peerId),
      });
    }
    const pick = selectMeshRetire(rows, { now, minUptimeMs: this._degreeMinUptime });   // 4. choice, unchanged order
    if (!pick) {                                                                // 6. shortfall
      this._reserveStats.headroomShort++;
      this._reserveStats.lastShort = { at: now, caller, candidates: cands, ...short };
      this._log('headroom-short', { caller, need: caller === 'restore' ? this._restoreNeed() : open, candidates: cands, ...short });
      return null;
    }
    const st = this._peers.get(pick.id);                                        // 5. record BEFORE the close
    if (st?.inc) this._pendingRetire.set(st.inc, { peerId: pick.id, caller, at: now });
    this._retiredRecently.set(pick.id, now);
    if (this._retiredRecently.size > 1000) for (const [k, t] of this._retiredRecently) { if (now - t > this._degreeCooldown) this._retiredRecently.delete(k); }
    // DRB-2: tell the policy owner WHO was retired (the bound identity), so a
    // bridge can hold that identity out of its door for the cooldown too.
    try { this._reserve?.onRetire?.(pick.id, st?.boundNodeId ?? null); } catch (err) { this._log('reserve-on-retire-threw', { err: err?.message }); }
    this._lastRetireAt = now;
    if (caller === 'restore') this._reserveStats.retiredToTarget++; else { this._reserveStats.retiredByDegree++; this._degreeRetired++; }
    this._log(caller === 'restore' ? 'mesh-reserve-retire' : 'mesh-degree-retire', {
      peerId: pick.id, region: pick.region, ageMs: pick.ageMs, rttMs: pick.rttMs, basis: pick.basis,
      caller, open, need: caller === 'restore' ? this._restoreNeed() : null, cap: this._degreeMax,
    });
    this._retire(pick.id, caller === 'restore' ? 'door-reserve' : 'degree-cap');
    return pick.id;
  }

  /** Door-reserve accounting for /healthz. null when no reserve is installed. */
  reserveStats() {
    if (!this._reserve) return null;
    const L = this._ledger;
    const I = L?.pools?.I ?? null;
    const charged = L ? L.chargedOf('I') : null, reserved = L ? L.reservedOf('I') : null, closing = L ? L.closingOf('I') : null;
    let doorClients = 0; const held = { trial: 0, legacy: 0, bridgeOnly: 0, stale: 0 };
    const now = Date.now(); const promoteMs = L?.pools?.promoteMs ?? 30_000;
    for (const st of this._peers.values()) {
      if (!(st.openedAt > 0) || !this._isDoorKey(st.peerId)) continue;
      doorClients++;
      if (st.boundAt > 0 && now - st.boundAt < promoteMs) { held.trial++; continue; }
      const why = this._pathBlock(st, now); if (why) held[why]++;
    }
    return {
      target: L?.iTarget ?? null, I, charged, reserved, closing,
      reserveFree: (I !== null && charged !== null) ? Math.max(0, I - charged - reserved) : null,
      need: this._restoreNeed(), restoreTimerOn: !!this._restoreTimer, pending: this._pendingRetire.size,
      minPaths: this._reserve.minPaths, freshMs: this._reserve.freshMs,
      doorClients, held, ...this._reserveStats,
    };
  }

  /** Item 2a: ONE retry timer per bootstrap key, armed by a matching rejection. */
  _scheduleBootRetry(key, attempt, ms) {
    const prev = this._bootRetry.get(key);
    if (prev && prev.attempt !== attempt) { if (prev.timer) clearTimeout(prev.timer); }   // superseded: one timer per key
    const tries = (prev?.tries ?? 0) + 1;
    if (tries > BOOT_RETRY_MAX) { this._bootRetry.delete(key); this._log('door-retry-exhausted', { key, tries: tries - 1 }); return; }
    if (prev?.timer) clearTimeout(prev.timer);
    const delay = Math.round(ms * (1 + Math.random() * 0.2));
    const gen = this._generation;
    const rec = { attempt, tries, gen, timer: null };
    rec.timer = setTimeout(() => {
      rec.timer = null;
      if (this._bootRetry.get(key) !== rec || this._generation !== gen) return;
      const cur = this._peers.get(key);
      if (cur && cur.openedAt > 0) { this._bootRetry.delete(key); return; }
      this._log('door-retry', { key, tries, afterMs: delay });
      this._initiateTo(key).catch?.(() => {});
    }, delay);
    rec.timer.unref?.();
    this._bootRetry.set(key, rec);
  }
  _bootRetryDone(key) {
    const r = this._bootRetry.get(key);
    if (!r) return;
    if (r.timer) clearTimeout(r.timer);
    this._bootRetry.delete(key);
  }
  /** The transport calls this when its bootstrap socket generation changes: every door retry is cancelled. */
  cancelBootRetries() {
    for (const r of this._bootRetry.values()) if (r.timer) clearTimeout(r.timer);
    this._bootRetry.clear();
  }

  /** Degree accounting for /diag and the tests. Zeroes when no cap is set. */
  /** Row 3: the channel ledger's snapshot, or null when the ledger is off. */
  ledgerStats() {
    return this._ledger ? this._ledger.stats() : null;
  }
  /** Row 12: may an outbound channel be allocated now? The ledger's pure predicate; true without a ledger. */
  canAllocate(dir = 'out') {
    return this._ledger ? this._ledger.canAllocate(dir).ok : true;
  }
  /**
   * Row 12 (R12-2): did the ledger refuse the allocation for `peerId` on the
   * initiation just attempted? Read-once: the answer belongs to the one
   * synchronous caller that asked for the initiation.
   */
  allocRefusedFor(peerId) {
    const r = this._lastAllocRefusal;
    if (!r || r.peerId !== peerId) return false;
    this._lastAllocRefusal = null;
    return true;
  }
  /** Row 3: the handshake bound `nodeIdHex` on the channel serving `meshId`. */
  ledgerBind(meshId, nodeIdHex) {
    this._ledger?.bind(meshId, nodeIdHex);
    // The handshake bound an identity on this channel: it is no longer a
    // candidate for the bind deadline (every-channel or provisional).
    const st = this._peers.get(meshId);
    if (st) {
      st.boundAt = Date.now();
      st.boundNodeId = typeof nodeIdHex === 'string' ? nodeIdHex.toLowerCase() : null;
      if (st.bindTimer) { clearTimeout(st.bindTimer); st.bindTimer = null; }
    }
    this._bootRetryDone(meshId);
    this._kickRestore();
  }
  /** Row 3: the binding for `meshId` was dropped. */
  ledgerUnbind(meshId) {
    this._ledger?.unbind(meshId);
    const st = this._peers.get(meshId);          // DRB-1: an unbound channel is no path
    if (st) { st.boundAt = 0; st.boundNodeId = null; }
  }

  degreeStats() {
    let open = 0;
    for (const st of this._peers.values()) if (st.openedAt > 0) open++;
    return {
      cap: this._degreeMax, slack: this._degreeSlack, open,
      retired: this._degreeRetired, refused: this._degreeRefused,
      inCooldown: this._retiredRecently.size,
      // socket-is-bootstrap v0.5
      provisional: this.provisionalCount(), provisionalRefused: this._provisionalRefused,
      bindTimeouts: this._bindTimeouts, makeRoomRetired: this._makeRoomRetired,
      attempts: { ...this.attemptStats },
      pools: this._pools ? { M: this._pools.M, I: this._pools.I, H: this._pools.H } : null,   // G4
    };
  }

  onPeerLeft(peerId) {
    // A node drops a peer for exactly two reasons in this architecture:
    // the peer authentically announces its OWN departure (the `peer-leaving`
    // fast path — subject is the transport-authenticated origin, so a peer
    // can only retire itself, never a third party), or the direct channel's
    // own vitality reaches zero (the ping/pong reaper + pc-state machine that
    // this transport runs per channel). A `peer-left` from the bridge is
    // NEITHER: it is a third party (the signaling bridge) asserting that
    // SOMEONE ELSE departed — the same third-party force-eviction the
    // `peer-leaving` handler deliberately refuses. It only tells us that peer
    // left the BRIDGE (a bootstrap-nursery graduation 4200, or a transient
    // peer↔bridge blip), which says nothing about our first-party channel to
    // it. So if that channel is live (open), we keep it and let its own
    // vitality govern teardown — a peer that truly vanished is still reaped
    // within seconds by the reaper/ICE machinery, with no bridge involved.
    //
    // Without this, graduation was self-defeating: a graduate kept its own
    // mesh, but every witness took the bridge's word for it, slammed its
    // healthy channel shut, and stranded the graduate (boundPeers → 0),
    // forcing an immediate re-dial — the open→graduate→peers=0→open churn. (#374)
    const st = this._peers.get(peerId);
    if (st && st.state === 'open') {
      this._log('peer-left-ignored-live', { peerId, state: st.state });
      return;
    }
    this._retire(peerId, 'peer-left');
    this._notify();
  }

  async onSignal(from, payload) {
    if (!payload || typeof payload !== 'object') {
      this._log('signal-bad-payload', { from });
      return;
    }
    try {
      if (payload.kind === 'sdp-offer') {
        // We're the responder.  Build (or reuse) the PC and answer.
        let existing = this._peers.get(from);
        // Signal trace (4.120.0): every offer that reaches this node, named by
        // its sender, BEFORE any drop or refusal below — the answering-side
        // half of the failed-dial triage (axona.bot 0662d789).
        this._log('offer-recv', { from, attempt: payload.attempt ?? null, existing: existing ? existing.state : null });
        // Socket-is-bootstrap v0.5, attempt ids on the offer:
        //  · missing where the policy requires one → dropped;
        //  · a NEW attempt for a key holding an OPEN channel → ignored: no
        //    unauthenticated frame closes an authenticated channel; the open
        //    channel's own vitality frees the key;
        //  · a NEW attempt for a key holding an unbound negotiation → that
        //    negotiation is replaced (its frames are stale from here on);
        //  · no id and not required (legacy) → today's path, unchanged.
        let replacing = false;
        if (payload.attempt == null) {
          if (this._attemptPolicy?.requireFor(from)) { this.attemptStats.missing++; this._log('signal-missing-attempt', { from, kind: 'sdp-offer' }); return; }
        } else if (existing && existing.attempt !== payload.attempt) {
          if (existing.openedAt > 0) { this.attemptStats.ignoredOnOpen++; this._log('offer-on-open-ignored', { from, attempt: payload.attempt, current: existing.attempt }); return; }
          replacing = true;
        }
        // G2: the crossed-offer decision runs BEFORE any retire. Until the
        // two-pool packet the old attempt was retired first and the
        // replacement asked the ledger second, so a refusal at cap left the
        // key with neither (a1bc5e0b). Now: bound the replacements, RESERVE
        // the replacement, and only then retire the old attempt; a refused
        // reservation keeps the old attempt and answers the offer with a
        // reject frame (G5). Row 3 is unchanged for a first offer: an
        // inbound offer that needs a NEW PC asks the ledger first; counted
        // with enforce off, refused with enforce on.
        const needsPc = !existing?.pc || replacing;
        let reservation = null;
        if (needsPc) {
          if (replacing) {
            const rc = this._replaceCountFor(from);
            if (rc >= ATTEMPT_REPLACE_MAX) {
              this.attemptStats.shed++;
              this._log('offer-shed', { from, attempt: payload.attempt, current: existing.attempt, replacements: rc });
              this._sendReject(from, payload.attempt, 'shed');
              return;
            }
          }
          if (this._ledger) {
            // 4.161.0: the reserve flag is decided HERE from the local key
            // the signal arrived on, never from the payload (CH-1, CH3-1).
            const door = this._isDoorKey(from);
            // DRB-2 (v0.6 check 8): a channel this node retired for capacity
            // may not take a slot back inside the cooldown. Under a reserve
            // policy only; a door key is the bridge's to judge (its identity
            // cooldown), since a returning client arrives on a new key.
            if (this._reserve && !door && this._cooldownActive(from)) {
              const left = Math.min(30_000, Math.max(1000, this._cooldownLeftMs(from)));
              this._reserveStats.refusedCooldown = (this._reserveStats.refusedCooldown ?? 0) + 1;
              this._log('offer-refused', { from, why: 'cooldown', replacing, door, retryAfterMs: left });
              this._sendReject(from, payload.attempt, 'cooldown', left);
              return;
            }
            const r = this._ledger.reserve({ cls: 'I', dir: 'in', attempt: payload.attempt ?? null, generation: this._generation, reserve: door ? 'door' : null });
            if (!r.ok) {
              const retryAfterMs = this._retryAfterFor(r.why, door);
              this._log('offer-refused', { from, why: r.why, replacing, door, retryAfterMs, ledger: this._ledger.stats() });
              this._sendReject(from, payload.attempt, r.why, retryAfterMs);
              return;   // the key keeps whatever it held
            }
            reservation = r.token;
          }
        }
        if (replacing) {
          this.attemptStats.replaced++;
          this._bumpReplaceCount(from);
          this._log('attempt-replaced', { from, attempt: payload.attempt, previous: existing.attempt });
          this._retire(from, 'attempt-replaced', { notifyLost: false });
          existing = undefined;
        }
        const state = existing ?? this._initResponderState(from);
        if (payload.attempt != null) state.attempt = payload.attempt;
        if (reservation != null) { state.reservation = reservation; state.cls = this._pools ? 'I' : null; }
        await this._handleOffer(state, payload.sdp);
      } else if (payload.kind === 'sdp-answer') {
        const peer = this._peers.get(from);
        if (!peer || !peer.pc) {
          this._log('answer-for-unknown', { from });
          return;
        }
        if (!this._attemptOk(from, peer, payload, 'sdp-answer')) return;
        this._log('answer-recv', { from, inc: peer.inc, attempt: peer.attempt ?? null, ms: Date.now() - peer.since });   // signal trace (4.120.0)
        await peer.pc.setRemoteDescription({ type: 'answer', sdp: payload.sdp });
        if (this._peers.get(from) !== peer) return;   // continuation: the attempt ended while we awaited
        // Signal trace (4.120.0): the answer TOOK (answer-recv only says it arrived).
        this._log('answer-applied', { from, inc: peer.inc, attempt: peer.attempt ?? null, ms: Date.now() - peer.since, queued: peer.pendingCandidates.length });
        await this._flushPendingCandidates(peer);
      } else if (payload.kind === 'sdp-reject') {
        // G5: the responder refused our offer for capacity. Binds to the
        // attempt it names: only the OFFERER's current, never-opened attempt
        // with that id is ended, as a failed negotiation with reason
        // 'rejected' (the guard token ends through onNegotiationFailed, and
        // the kernel treats a capacity reject as a deferral, not a mark).
        // Anything else — unknown key, an open channel, a stale or missing
        // attempt — is dropped and counted. A legacy responder never sends
        // this frame; its silence still ends at the negotiation deadline.
        const peer = this._peers.get(from);
        const stale = !peer || peer.role !== 'offerer' || peer.openedAt > 0
          || payload.attempt == null || payload.attempt !== peer.attempt;
        if (stale) { this.attemptStats.rejectStale++; this._log('reject-stale', { from, attempt: payload.attempt ?? null, current: peer?.attempt ?? null, reason: payload.reason ?? null }); return; }
        this.attemptStats.rejectRecv++;
        const retryAfterMs = clampRetryAfter(payload.retryAfterMs);
        this._lastReject = { peerId: from, reason: payload.reason ?? null, generation: payload.generation ?? null, retryAfterMs };
        this._log('offer-rejected', { peerId: from, inc: peer.inc, attempt: peer.attempt, reason: payload.reason ?? null, generation: payload.generation ?? null, retryAfterMs });
        const rejectedAttempt = peer.attempt;
        this._retire(from, 'rejected');
        // 4.161.0 item 2a: a BOOTSTRAP handle (not a node id) is retried here,
        // because its failure never reaches the kernel's dial guard
        // (negotiation-failed-anonymous, webrtc.js). A node id's hint goes to
        // the dial guard through lastRejectFor; no timer is started for it.
        if (retryAfterMs != null && !HEX_NODE_ID.test(from)) this._scheduleBootRetry(from, rejectedAttempt, retryAfterMs);
      } else if (payload.kind === 'ice') {
        const peer = this._peers.get(from);
        if (!peer) {
          this._log('ice-for-unknown', { from });
          return;
        }
        if (!this._attemptOk(from, peer, payload, 'ice')) return;
        // Signal trace (4.120.0): the first remote candidate per attempt, with
        // its age and whether it beat the SDP — the dialer-side half of the
        // failed-dial triage (axona.bot 0662d789).
        if (!peer.firstRemoteCandAt) {
          peer.firstRemoteCandAt = Date.now();
          this._log('first-remote-candidate', { from, inc: peer.inc, role: peer.role, attempt: peer.attempt ?? null, ms: peer.firstRemoteCandAt - peer.since, beforeSdp: !hasRemoteDescription(peer.pc) });
        }
        if (hasRemoteDescription(peer.pc)) {
          await peer.pc.addIceCandidate(payload.candidate);
        } else {
          // PC not ready (responder hasn't received offer yet) — queue.
          peer.pendingCandidates.push(payload.candidate);
        }
      } else {
        this._log('signal-unknown-kind', { from, kind: payload.kind });
      }
    } catch (err) {
      this._log('signal-handler-failed', {
        from, kind: payload.kind, err: err.message,
      });
    }
    this._notify();
  }

  // ── Peer state construction ──────────────────────────────────────

  _newPeerState(peerId, role) {
    return {
      peerId, role,
      state: 'new',
      pc: null, dc: null,
      since: Date.now(),
      openedAt: 0,
      pings: 0, pongs: 0,
      lastPongAt: 0,
      // Heartbeat (one pinger per channel): am I the pinger; when I last
      // received a ping; when I last sent one; when I last received anything
      // (ping or pong — the liveness clock); how often I took the role over.
      pinger: false,
      lastPingRxAt: 0,
      lastPingTxAt: 0,
      lastRxAt: 0,
      takeovers: 0,
      // The far end sent a ping without the protocol marker: a pre-4.105.0
      // peer running two 1 Hz loops. In legacy mode this end never yields and
      // keeps its own pings for its own measurement (SP-1).
      peerLegacy: false,
      rttBuffer: [],
      rttEst: new RttEstimator(),   // smoothed round trip for THIS channel instance (4.148.0; read by getRtt, used by nothing)
      pendingCandidates: [],
      firstRemoteCandAt: 0,   // signal trace (4.120.0): epoch ms of the first remote candidate on this attempt
      pingTimer: null,
      reaperTimer: null,
      sendFailures: 0,
      retryTimer: null,
      retryUsed: false,
      localCand:  null,
      remoteCand: null,
      pathPollTimer: null,
      inc: null,              // set per RTCPeerConnection in _attachPc
      attempt: null,          // socket-is-bootstrap v0.5: this negotiation's attempt id (wire-carried)
      cls: null,              // G1: the class this channel was reserved in ('M' | 'I' | null)
      reservation: null,      // G1: the ledger token held between reserve() and _attachPc's allocate()
      bindTimer: null,        // bind deadline (provisional policy's, or the every-channel one)
      boundNodeId: null,      // the identity ledgerBind bound here (lower-case hex), null = unbound
      boundAt: 0,             // epoch ms the handshake bound an identity on this channel (ledgerBind); 0 = unbound
    };
  }

  // ── Socket-is-bootstrap v0.5: attempt ids and the degree policy ──────

  _mintAttempt() { return `${this._incRun}-${++this._attemptSeq}`; }

  // ── G2/G5: bounded replacement and the reject frame ──────────────────

  /** Replacements seen on `peerId` within the last NEGOTIATION_DEADLINE_MS. */
  _replaceCountFor(peerId) {
    const e = this._replaceCounts.get(peerId);
    if (!e) return 0;
    if (Date.now() - e.at > NEGOTIATION_DEADLINE_MS) { this._replaceCounts.delete(peerId); return 0; }
    return e.n;
  }
  _bumpReplaceCount(peerId) {
    const n = this._replaceCountFor(peerId) + 1;
    this._replaceCounts.set(peerId, { n, at: Date.now() });
    if (this._replaceCounts.size > 1000) {
      const now = Date.now();
      for (const [k, e] of this._replaceCounts) if (now - e.at > NEGOTIATION_DEADLINE_MS) this._replaceCounts.delete(k);
    }
    return n;
  }
  /**
   * G5: answer a refused offer on the wire. Sent only to an offerer that
   * carries an attempt id (a legacy peer gets today's silence and the
   * bounded timeout). The frame binds the attempt and this generation.
   */
  _sendReject(to, attempt, reason, retryAfterMs = null) {
    if (attempt == null) return false;
    this.attemptStats.rejectSent++;
    const extra = Number.isFinite(retryAfterMs) ? { retryAfterMs } : {};
    try { this._sendSignal(to, { kind: 'sdp-reject', v: 1, attempt, generation: this._generation, reason: reason ?? 'refused', ...extra }); }
    catch (err) { this._log('reject-send-failed', { to, err: err?.message }); return false; }
    return true;
  }
  /** G5: the last reject this mesh received, read once by the synchronous caller. */
  lastRejectFor(peerId) {
    const r = this._lastReject;
    if (!r || r.peerId !== peerId) return null;
    this._lastReject = null;
    return r;
  }

  // ── G1/G6: classes on the wire's channels ────────────────────────────

  /** The two-pool profile this mesh's ledger is armed with, or null. */
  poolProfile() { return this._pools; }
  /** The class the channel serving `meshId` was reserved in: 'M' | 'I' | null. */
  classOf(meshId) { return this._ledger ? this._ledger.classOf(meshId) : null; }
  /** G6: move the live channel serving `meshId` to class `cls`; the ledger's answer. */
  reclass(meshId, cls, { afterMeshId = null } = {}) {
    if (!this._ledger) return { ok: false, why: 'no-ledger', prev: null, deferred: false };
    const t = this._ledger.tokenFor(meshId);
    if (!t) return { ok: false, why: 'no-channel', prev: null, deferred: false };
    // G6 capacity transfer: the channel being replaced may already be
    // CLOSING (its token retired from the current map), so it is found
    // across live records by meshId.
    let after = null;
    if (afterMeshId != null) {
      after = this._ledger.tokenFor(afterMeshId);
      if (!after) for (const c of this._ledger._chan.values()) if (c.meshId === afterMeshId) { after = c.t; break; }
    }
    const r = this._ledger.reclass(t, cls, { after });
    const st = this._peers.get(meshId);
    if (r.ok && st) st.cls = cls;
    return r;
  }

  /** @param {{requireFor:(peerId:string)=>boolean}|null} policy */
  setAttemptPolicy(policy) {
    this._attemptPolicy = (policy && typeof policy.requireFor === 'function') ? policy : null;
  }

  /**
   * Is this frame's attempt id acceptable for the key's current attempt?
   * Drops (and counts) a stale id, and a missing id where the policy
   * requires one. Legacy (no id, not required) passes as the current attempt.
   */
  _attemptOk(from, state, payload, kind) {
    const a = payload.attempt;
    if (a == null) {
      if (this._attemptPolicy?.requireFor(from)) {
        this.attemptStats.missing++;
        this._log('signal-missing-attempt', { from, kind });
        return false;
      }
      return true;
    }
    if (state && state.attempt != null && state.attempt !== a) {
      this.attemptStats.stale++;
      this._log('signal-stale-attempt', { from, kind, attempt: a, current: state.attempt });
      return false;
    }
    return true;
  }

  /**
   * @param {{isProvisional:(peerId:string)=>boolean, maxProvisional?:number, bindDeadlineMs?:number}|null} policy
   */
  setDegreePolicy(policy) {
    if (!policy || typeof policy.isProvisional !== 'function') { this._degreePolicy = null; return; }
    this._degreePolicy = {
      isProvisional:  policy.isProvisional,
      maxProvisional: Number.isFinite(policy.maxProvisional) && policy.maxProvisional > 0 ? policy.maxProvisional : Infinity,
      bindDeadlineMs: Number.isFinite(policy.bindDeadlineMs) && policy.bindDeadlineMs > 0 ? policy.bindDeadlineMs : 0,
    };
  }

  _isProvisional(peerId) {
    try { return !!this._degreePolicy?.isProvisional(peerId); } catch { return false; }
  }

  /** Open channels the policy marks provisional (open, identity not yet bound). */
  provisionalCount() {
    if (!this._degreePolicy) return 0;
    let n = 0;
    for (const st of this._peers.values()) if (st.openedAt > 0 && this._isProvisional(st.peerId)) n++;
    return n;
  }

  /**
   * MAKE ROOM AT BIND (§ Make room). Retire ONE incumbent so `newcomerId`
   * can be admitted: the selector runs over OPEN, NON-PROVISIONAL channels
   * with the newcomer excluded, the mesh's cooldown and the kernel's
   * protections honoured. Returns the victim's key, or null when no victim
   * is eligible (the caller then refuses the newcomer). This is outside
   * `_enforceDegree` and its interval early return; the caller holds the
   * rate budget. `dryRun` selects without retiring (a side-effect-free
   * preflight for the caller's bind policy).
   */
  retireForNewcomer(newcomerId, { now = Date.now(), dryRun = false, excludeIds = null } = {}) {
    const open = [];
    for (const st of this._peers.values()) {
      if (!(st.openedAt > 0)) continue;
      if (st.peerId === newcomerId) continue;
      if (this._isProvisional(st.peerId)) continue;
      if (excludeIds && excludeIds.has(st.peerId)) continue;
      open.push(st);
    }
    const passId = ++this._degreePass;
    const pick = selectMeshRetire(open.map((st) => ({
      id:          st.peerId,
      region:      this._degreeRegionOf(st.peerId),
      openedAt:    st.openedAt,
      rttMs:       this.getLatency(st.peerId),
      inCooldown:  this._cooldownActive(st.peerId, now),
      isProtected: !!this._degreeProtected(st.peerId, passId),
      cls:         this.classOf(st.peerId),   // G6
    })), { now, minUptimeMs: this._degreeMinUptime });
    if (!pick) return null;
    if (dryRun) return pick.id;
    this._retiredRecently.set(pick.id, now);
    this._makeRoomRetired++;
    this._log('mesh-make-room-retire', { peerId: pick.id, forNewcomer: newcomerId, region: pick.region, ageMs: pick.ageMs, basis: pick.basis, open: open.length });
    this._retire(pick.id, 'make-room');
    return pick.id;
  }

  /** Open channels, non-provisional, as the make-room preflight counts them. */
  openNonProvisionalCount() {
    let n = 0;
    for (const st of this._peers.values()) if (st.openedAt > 0 && !this._isProvisional(st.peerId)) n++;
    return n;
  }

  /** Called by the owner when a provisional channel's identity bound: its bind deadline is cleared. */
  clearBindDeadline(peerId) {
    const st = this._peers.get(peerId);
    if (st?.bindTimer) { clearTimeout(st.bindTimer); st.bindTimer = null; }
  }

  /** Build a PC for either role and wire its common event handlers. */
  _attachPc(state) {
    // ARMED ALLOCATION FAILS CLOSED (Aster b583c31c P1): with the pools
    // armed no PeerConnection is built for a state that holds no
    // reservation. The state is retired and nothing physical exists.
    if (this._ledger?.armed && state.reservation == null) {
      this._log('attach-unreserved-refused', { peerId: state.peerId, role: state.role });
      this._retire(state.peerId, 'attach-unreserved', { notifyLost: false });
      return;
    }
    const pc = new RTCPeerConnection(this._iceConfig());
    state.pc = pc;
    state.inc = `${this._incRun}.${++this._incSeq}`;
    try { pc.axonaInc = state.inc; } catch { /* non-extensible PC: log-only */ }
    state.state = 'signaling';
    // Row 3: the channel record is ALLOCATED the moment the PC exists, keyed
    // by the same incarnation tag the log lines carry. G1: the reservation
    // taken before this point is CONSUMED here and the channel takes its
    // class; a state with no reservation allocates unclassified (legacy).
    this._ledger?.allocate(state.inc, state.peerId, state.role === 'offerer' ? 'out' : 'in', state.reservation);
    state.reservation = null;

    pc.onicecandidate = (ev) => {
      if (!ev.candidate) return;
      // Socket-is-bootstrap v0.5: a candidate from an attempt that is no
      // longer the key's current one is not sent (continuation validates its
      // captured attempt at the effect).
      if (this._peers.get(state.peerId) !== state) { this._log('ice-continuation-stale', { peerId: state.peerId, attempt: state.attempt }); return; }
      // Log every candidate we generate locally; helps diagnose which
      // address family / interface is being offered.
      this._log('ice-candidate-local', {
        peerId: state.peerId,
        type:   ev.candidate.type,                  // 'host' | 'srflx' | 'prflx' | 'relay'
        proto:  ev.candidate.protocol,              // 'udp' | 'tcp'
        addr:   ev.candidate.address,
        port:   ev.candidate.port,
      });
      this._sendSignal(state.peerId, {
        kind: 'ice',
        candidate: ev.candidate.toJSON(),
        ...(state.attempt != null ? { attempt: state.attempt } : {}),
      });
    };

    pc.onconnectionstatechange = () => this._onConnState(state, pc.connectionState);

    // ICE-level state transitions: 'new' → 'checking' → 'connected' →
    // 'completed' → 'disconnected' → 'failed' → 'closed'.  More
    // granular than connectionState; in particular it shows the
    // 'disconnected' phase, where consent freshness has started to
    // fail but the PC hasn't given up yet.
    pc.oniceconnectionstatechange = () => {
      this._log('ice-state', {
        peerId: state.peerId, inc: state.inc,
        ice:    pc.iceConnectionState,
      });
      if (pc.iceConnectionState === 'disconnected' ||
          pc.iceConnectionState === 'failed') {
        this._refreshPath(state, `ice-${pc.iceConnectionState}`);
      }
    };

    return pc;
  }

  /**
   * Look up the nominated candidate pair, cache its `candidateType`s on
   * the peer state (`localCand`, `remoteCand`), and log the details.
   *
   * Called at:
   *   - dc-open                 — initial path discovery
   *   - ice-disconnected/failed — what was the path when it died?
   *   - periodic (every 10s)    — catch ICE renegotiations silently
   *
   * If `silent` is true, the log line is suppressed UNLESS the path
   * actually changed.  The periodic poll uses silent=true so the event
   * log doesn't get spammed once per peer per ten seconds.  Every call
   * still updates the cache and triggers a UI re-render when the path
   * changes — that's how the "via TURN" badge appears/disappears.
   */
  async _refreshPath(state, when, { silent = false } = {}) {
    if (!state.pc) return;
    let stats;
    try {
      stats = await state.pc.getStats();
    } catch (err) {
      this._log('stats-failed', { peerId: state.peerId, err: err.message });
      return;
    }

    let pair = null, local = null, remote = null;
    stats.forEach(s => {
      if (s.type === 'candidate-pair' && s.nominated) pair = s;
    });
    if (pair) {
      stats.forEach(s => {
        if (s.id === pair.localCandidateId)  local  = s;
        if (s.id === pair.remoteCandidateId) remote = s;
      });
    }

    const newLocal  = local?.candidateType  ?? null;
    const newRemote = remote?.candidateType ?? null;
    const changed = (state.localCand !== newLocal) ||
                    (state.remoteCand !== newRemote);

    state.localCand  = newLocal;
    state.remoteCand = newRemote;

    if (!silent || changed) {
      this._log('stats', {
        peerId: state.peerId, inc: state.inc,
        when,
        pairState:    pair?.state,
        bytesSent:    pair?.bytesSent,
        bytesRecv:    pair?.bytesReceived,
        local:  local
          ? `${local.candidateType}/${local.protocol} ${local.ip ?? local.address}:${local.port}`
          : 'unknown',
        remote: remote
          ? `${remote.candidateType}/${remote.protocol} ${remote.ip ?? remote.address}:${remote.port}`
          : 'unknown',
      });
    }

    if (changed) this._notify();
  }

  /**
   * Re-poll getStats() every 10s once the DC is open.  ICE can
   * renegotiate underneath us — e.g. a network change moves us from
   * srflx to relay, or our laptop wakes from sleep on a new IP — and
   * we want the UI to reflect the new path.  Silent unless something
   * actually shifts.
   */
  _startPathPoll(state) {
    if (state.pathPollTimer) clearInterval(state.pathPollTimer);
    state.pathPollTimer = setInterval(() => {
      this._refreshPath(state, 'periodic', { silent: true });
    }, 10_000);
  }

  async _initiateTo(peerId, { cls = null } = {}) {
    // Row 3: ask the ledger BEFORE the PC exists. With enforce off (the
    // default) this only counts; with enforce on a refusal builds nothing.
    // G1: the ask is a RESERVATION in a class (M for a dial this node chose,
    // unless the caller names another), consumed by _attachPc in the same
    // synchronous step.
    const attempt = this._mintAttempt();   // socket-is-bootstrap v0.5: one id per attempt, carried on the wire
    let reservation = null;
    if (this._ledger) {
      const may = this._ledger.reserve({ cls: cls ?? 'M', dir: 'out', attempt, generation: this._generation });
      if (!may.ok) {
        this._log('initiate-refused', { peerId, why: may.why, ledger: this._ledger.stats() });
        // Row 12 (R12-2): the refusal is readable by the synchronous caller
        // (connectViaRelay), which answers its dialer "capacity refused,
        // nothing started" instead of "not issued".
        this._lastAllocRefusal = { peerId, why: may.why };
        return;
      }
      reservation = may.token;
    }
    this._log('initiate', { peerId, cls: this._pools ? (cls ?? 'M') : null });
    const state = this._newPeerState(peerId, 'offerer');
    state.attempt = attempt;
    state.cls = this._pools ? (cls ?? 'M') : null;
    state.reservation = reservation;
    this._peers.set(peerId, state);
    this._armReaper(state);
    this._attachPc(state);

    // Offerer creates the DataChannel up front.
    const dc = state.pc.createDataChannel(DC_LABEL, { ordered: true });
    state.dc = dc;
    this._wireDataChannel(state, dc);

    try {
      const offer = await state.pc.createOffer();
      await state.pc.setLocalDescription(offer);
      // A continuation validates its captured attempt before any effect: the
      // state it started under must still be the key's current one.
      if (this._peers.get(peerId) !== state) { this._log('offer-continuation-stale', { peerId, attempt: state.attempt }); return; }
      const sent = this._sendSignal(peerId, { kind: 'sdp-offer', sdp: offer.sdp, attempt: state.attempt });
      if (sent === false) {
        // 4.162.0: the offer never left this node. End the attempt NOW with
        // its own reason, so nobody waits out a deadline and no failure is
        // charged to the far node (it was never asked).
        this._notSent = (this._notSent ?? 0) + 1;
        this._log('offer-not-sent', { peerId, inc: state.inc, attempt: state.attempt ?? null });
        this._retire(peerId, 'not-sent');
        return;
      }
      // Signal trace (4.120.0): the dialer's join key — this PC's incarnation
      // (which every later pc-state/teardown carries) bound to the wire attempt
      // id (which the answering side's offer-recv carries). No SDP is logged.
      this._log('offer-sent', { peerId, inc: state.inc, attempt: state.attempt ?? null, ms: Date.now() - state.since });
      this._ledger?.negotiating(state.inc);   // row 3: first frame out
    } catch (err) {
      this._log('offer-create-failed', { peerId, err: err.message });
      state.state = 'failed';
      this._scheduleRetry(state);
      this._notify();
    }
  }

  _acceptFrom(peerId) {
    this._log('accept', { peerId });
    // We don't build the PC yet — we wait for the offer to arrive.
    // Recording the peer here just gives the UI a row to show.
    const state = this._newPeerState(peerId, 'responder');
    this._peers.set(peerId, state);
    this._armReaper(state);
  }

  /** Build the PC for a responder that just got an offer (no prior row). */
  _initResponderState(peerId) {
    const state = this._newPeerState(peerId, 'responder');
    this._peers.set(peerId, state);
    this._armReaper(state);
    return state;
  }

  async _handleOffer(state, sdp) {
    if (!state.pc) {
      this._attachPc(state);
      state.pc.ondatachannel = (ev) => {
        state.dc = ev.channel;
        this._wireDataChannel(state, ev.channel);
      };
    }
    await state.pc.setRemoteDescription({ type: 'offer', sdp });
    if (this._peers.get(state.peerId) !== state) return;   // continuation: replaced while we awaited
    this._ledger?.negotiating(state.inc);   // row 3: first frame in
    await this._flushPendingCandidates(state);
    if (this._peers.get(state.peerId) !== state) return;
    const answer = await state.pc.createAnswer();
    await state.pc.setLocalDescription(answer);
    if (this._peers.get(state.peerId) !== state) { this._log('answer-continuation-stale', { peerId: state.peerId, attempt: state.attempt }); return; }
    this._sendSignal(state.peerId, { kind: 'sdp-answer', sdp: answer.sdp, ...(state.attempt != null ? { attempt: state.attempt } : {}) });
  }

  async _flushPendingCandidates(state) {
    while (state.pendingCandidates.length > 0) {
      const c = state.pendingCandidates.shift();
      try { await state.pc.addIceCandidate(c); }
      catch (err) {
        this._log('flush-ice-failed', {
          peerId: state.peerId, err: err.message,
        });
      }
    }
  }

  // ── DataChannel + ping/pong ──────────────────────────────────────

  _wireDataChannel(state, dc) {
    state.state = 'datachannel-opening';

    dc.onopen = () => {
      state.state = 'open';
      state.openedAt = Date.now();
      // Cancel any pending retry — we've connected successfully.
      if (state.retryTimer) {
        clearTimeout(state.retryTimer);
        state.retryTimer = null;
      }
      // Opened in time: drop the absolute negotiation deadline so a future
      // re-drive of this peer starts with a fresh window. The reaper itself
      // keeps running — it self-transitions from its never-opened branch to
      // the open-channel (pong/send-fail/stale) branch now that openedAt is set.
      this._negotiationDeadline.delete(state.peerId);
      state.retryUsed = false;
      this._ledger?.open(state.inc);   // row 3: OPEN
      this._log('dc-open', { peerId: state.peerId, inc: state.inc, role: state.role });
      // Socket-is-bootstrap v0.5, provisional channels: above the policy's
      // bound the NEWLY opened provisional channel is retired (the newest,
      // not an incumbent); otherwise a bind deadline is armed so an open
      // channel that never binds does not hold capacity for ever (the
      // negotiation deadline was cleared above; the ledger's inbound count
      // covers only pre-open records).
      if (this._degreePolicy && this._isProvisional(state.peerId)) {
        if (this.provisionalCount() > this._degreePolicy.maxProvisional) {
          this._provisionalRefused++;
          this._log('provisional-refused', { peerId: state.peerId, inc: state.inc, provisional: this.provisionalCount(), max: this._degreePolicy.maxProvisional });
          this._retire(state.peerId, 'provisional-cap');
          return;
        }
        if (this._degreePolicy.bindDeadlineMs > 0) {
          state.bindTimer = setTimeout(() => {
            state.bindTimer = null;
            if (this._peers.get(state.peerId) !== state) return;
            if (!this._isProvisional(state.peerId)) return;   // bound meanwhile
            this._bindTimeouts++;
            this._log('bind-timeout', { peerId: state.peerId, inc: state.inc, afterMs: this._degreePolicy.bindDeadlineMs });
            this._retire(state.peerId, 'bind-timeout');
            this._notify();
          }, this._degreePolicy.bindDeadlineMs);
          state.bindTimer.unref?.();
        }
      }
      // Every-channel bind deadline (4.107.2): where the provisional policy
      // armed nothing, arm the general one. Cleared by ledgerBind when the
      // handshake binds; on expiry an open, still-unbound channel is retired
      // so the slot can be re-dialled instead of held by a peer that pings
      // and never says who it is.
      if (!state.bindTimer && !state.boundAt && this._bindDeadlineMs > 0) {
        state.bindTimer = setTimeout(() => {
          state.bindTimer = null;
          if (this._peers.get(state.peerId) !== state) return;
          if (state.boundAt) return;   // bound meanwhile
          this._bindTimeouts++;
          this._log('bind-timeout', { peerId: state.peerId, inc: state.inc, afterMs: this._bindDeadlineMs, basis: 'every-channel' });
          this._retire(state.peerId, 'bind-timeout');
          this._notify();
        }, this._bindDeadlineMs);
        state.bindTimer.unref?.();
      }
      this._enforceDegree();   // bounded degree (4.95.0); inert unless a cap is configured
      // The degree pass may have retired THIS channel (Vega 4cd16bde, Aster
      // 156d2e1d): a continuation validates its captured state at the effect
      // and starts no timers on a retired one.
      if (this._peers.get(state.peerId) !== state) return;
      // 4.161.0 door reserve: an open channel ends its door retry, and the
      // restore pass is started if the bridge is now above its target. Both
      // are inert unless a reserve is installed; the pass may retire THIS
      // channel, so the state is re-validated once more.
      this._bootRetryDone(state.peerId);
      this._kickRestore();
      if (this._peers.get(state.peerId) !== state) return;
      // Dump the nominated candidate pair so we can see what
      // address family / protocol the data path is actually using —
      // and keep polling so we notice ICE renegotiations later on.
      this._refreshPath(state, 'dc-open');
      this._startPathPoll(state);
      this._openHeartbeat(state);
      this._notify();
    };

    dc.onclose = () => {
      this._log('dc-close', { peerId: state.peerId, inc: state.inc });
      // Don't tear down here — onconnectionstatechange / peer-left will
      // arrive shortly with the canonical cleanup signal.  If we tore
      // down here too we'd risk double-cleanup races.
    };

    dc.onerror = (ev) => {
      this._log('dc-error', {
        peerId: state.peerId,
        err: ev.error?.message ?? 'unknown',
      });
    };

    dc.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data, bigintReviver); }
      catch { this._log('dc-bad-json', { peerId: state.peerId }); this._countFrame('bad-json', 0); return; }

      // FRAME CENSUS. Every inbound mesh frame passes through exactly here, so
      // this is the one place a count is complete by construction rather than
      // by remembering to add it at each call site.
      //
      // Why it exists: a Chrome trace of an IDLE axona.chat tab (2026-09-09,
      // 15.6s) showed this handler called 11,628 times — 745 frames/second —
      // with the app doing nothing at all. Nothing was slow: no task exceeded
      // 2.8ms and all JS totalled 142ms. The cost was volume, ~16% of a core
      // to sit still. The trace records the handler firing but NOT the payload,
      // so it could not say what those frames were, and ping/pong at 1Hz over
      // ~80 peers explains only about a fifth of them.
      //
      // Counted by `k:type` for envelopes ({k:'req'|'res'|'ntf', id, type,
      // body}) and by the bare type for ping/pong. Bytes are summed alongside,
      // because 745 heartbeats and 745 payload frames are the same count and
      // very different problems.
      this._countFrame(
        msg.type === 'ping' || msg.type === 'pong'
          ? msg.type
          : `${msg.k ?? '?'}:${msg.type ?? '?'}`,
        typeof ev.data === 'string' ? ev.data.length : 0,
      );

      if (msg.type === 'ping') {
        const now = Date.now();
        const silenceBefore = Math.max(state.lastPingRxAt, state.openedAt || 0);
        state.lastPingRxAt = now;
        state.lastRxAt = now;
        if (msg.hb !== 1) {
          // LEGACY PEER (SP-1, Aster 528c77b6): no protocol marker, so the far
          // end runs the old two-loop heartbeat and understands no handover.
          // This end never yields to it and measures for itself: it keeps (or
          // takes) the pinger role, while still ponging every legacy ping so
          // the far end's own liveness holds. Frames on such a channel: its
          // 1 Hz ping+pong plus our 2 s ping+pong.
          if (!state.peerLegacy) {
            state.peerLegacy = true;
            this._log('ping-legacy-peer', { peerId: state.peerId, role: state.role });
          }
          if (!state.pinger) state.pinger = true;
        } else if (state.pinger) {
          // ONE PINGER: the other side is pinging too. The decision is about
          // ME, not about the far end's clock (Aster 2e70fefc, Vega c141c90f:
          // after a shared suspension both pings can carry since ≥ takeoverMs,
          // so a rule keyed on `since` makes both yield). Am I still actively
          // sending? If my own last ping is older than one interval plus a
          // tick, my loop has stalled or slept: the far end took the role
          // legitimately and I yield, whatever my role — if A goes quiet, B
          // takes over, A pongs and does not resume. If I AM actively sending,
          // this is a CROSSING (both started at once, both woke at once, a
          // ping in flight each way) and it is resolved by role: the responder
          // yields, the offerer keeps. Deterministic, with no assumption about
          // delivery delay or tick phase. The far end's `since` is logged.
          const since = (typeof msg.since === 'number' && msg.since >= 0) ? msg.since : null;
          const active = state.lastPingTxAt > 0 && (now - state.lastPingTxAt) <= this._hb.pingIntervalMs + this._hb.tickMs;
          if (!active) {
            state.pinger = false;
            this._log('ping-yield', { peerId: state.peerId, role: state.role, cause: 'stalled', since, idleMs: state.lastPingTxAt ? now - state.lastPingTxAt : null });
          } else if (state.role === 'responder') {
            state.pinger = false;
            this._log('ping-yield', { peerId: state.peerId, role: state.role, cause: 'crossing', since });
          } else {
            this._log('ping-crossing-kept', { peerId: state.peerId, role: state.role, since, sinceMine: now - silenceBefore });
          }
        }
        // The pinger's measured round trip rides on its ping so this end
        // learns the same latency without pinging itself.
        if (typeof msg.rtt === 'number' && msg.rtt >= 0) {
          state.rttBuffer.push(msg.rtt);
          if (state.rttBuffer.length > RTT_WINDOW) state.rttBuffer.shift();
          state.rttEst?.sample(msg.rtt, { now, source: 'reported' });
        }
        // Echo the timestamp back.
        if (state.dc?.readyState === 'open') {
          try {
            state.dc.send(JSON.stringify({
              type: 'pong', t: msg.t, peerT: now, paths: this._pathsFor(state, now),
            }));
          } catch (err) {
            this._log('pong-send-failed', {
              peerId: state.peerId, err: err.message,
            });
          }
        }
        if (state.state === 'stale') state.state = 'open';
        this._recordPaths(state, msg, now);
        this._emitPingTraffic(state.peerId, 'recv');
        this._notify();
      } else if (msg.type === 'pong') {
        const now = Date.now();
        const rtt = now - msg.t;
        state.pongs++;
        state.lastPongAt = now;
        state.lastRxAt = now;
        state.rttBuffer.push(rtt);
        if (state.rttBuffer.length > RTT_WINDOW) state.rttBuffer.shift();
        state.rttEst?.sample(rtt, { now, source: 'own' });
        if (state.state === 'stale') state.state = 'open';
        this._recordPaths(state, msg, now);
        this._emitPingTraffic(state.peerId, 'recv');
        this._notify();
      } else {
        // v0.4.0 — non-ping/pong frame: forward to Transport listeners.
        // WebRTCTransport routes by msg.k (req / res / ntf) downstream;
        // MeshManager itself doesn't care about the envelope shape.
        for (const cb of this._messageListeners) {
          try { cb(state.peerId, msg); }
          catch (err) {
            this._log('msg-listener-threw', {
              peerId: state.peerId, err: err.message,
            });
          }
        }
      }
    };
  }

  /** The channel just opened: take the pinger role if I am the offerer,
   *  start the liveness clock, and start the heartbeat scheduler. Called from
   *  dc.onopen; tests drive it directly on a wired fake channel. */
  _openHeartbeat(state) {
    state.pinger = state.role === 'offerer';
    state.lastRxAt = state.openedAt || Date.now();
    state.lastPingRxAt = 0;
    state.lastPingTxAt = 0;
    this._startPingLoop(state);
  }

  _startPingLoop(state) {
    if (state.pingTimer) clearInterval(state.pingTimer);
    state.pingTimer = setInterval(() => this._heartbeatTick(state), this._hb.tickMs);
  }

  /** The heartbeat scheduler, once per `tickMs`. The pinger sends a ping every
   *  `pingIntervalMs`. The ponger watches for silence: no ping received for
   *  `takeoverMs` (plus `tiebreakMs` for the offerer) and it takes the role
   *  and pings at once. Returns 'skip' | 'ponger' | 'wait' | 'takeover' or
   *  _pingTick's verdict. */
  _heartbeatTick(state) {
    if (state.dc?.readyState !== 'open') return 'skip';
    const now = Date.now();
    const hb = this._hb;
    if (!state.pinger) {
      const lastPing = Math.max(state.lastPingRxAt, state.openedAt || 0);
      const wait = hb.takeoverMs + (state.role === 'offerer' ? hb.tiebreakMs : 0);
      if (lastPing > 0 && now - lastPing >= wait) {
        state.pinger = true;
        state.takeovers++;
        this._log('ping-takeover', { peerId: state.peerId, role: state.role, silentMs: now - lastPing });
        this._pingTick(state);
        return 'takeover';
      }
      return 'ponger';
    }
    if (now - state.lastPingTxAt >= hb.pingIntervalMs) return this._pingTick(state);
    return 'wait';
  }

  /** One heartbeat-ping send. This is an ACTION (keepalive), not a death
   *  detector: it only records the consecutive-failure streak on
   *  state.sendFailures; the reaper (_reapTick) reads that streak and is the
   *  single place that evicts. Returns 'sent' | 'skip' | 'fail' | 'fail-limit'
   *  ('fail-limit' = the streak has reached SEND_FAIL_LIMIT and the next reap
   *  will evict). The ping carries the last measured RTT for the ponger. */
  _pingTick(state) {
    if (state.dc?.readyState !== 'open') return 'skip';
    try {
      const now = Date.now();
      const last = state.rttBuffer.at(-1);
      // hb: the protocol marker (a ping without it is a legacy peer's);
      // since: the silence I observed from the far end before sending —
      // LOGGED by the receiver, never decided on (the receiver's own
      // activity decides a crossing; see the 'ping' handler);
      // rtt: my last measured round trip, for the ponger's latency.
      const since = now - Math.max(state.lastPingRxAt, state.openedAt || now);
      state.dc.send(JSON.stringify({ type: 'ping', hb: 1, t: now, since, paths: this._pathsFor(state, now), ...(typeof last === 'number' ? { rtt: last } : {}) }));
      state.lastPingTxAt = now;
      state.pings++;
      state.sendFailures = 0;          // a successful send clears the streak
      this._emitPingTraffic(state.peerId, 'sent');
      return 'sent';
    } catch (err) {
      this._log('ping-send-failed', {
        peerId: state.peerId, err: err.message,
      });
      // A throwing send proves the channel is dead even though readyState
      // still reads 'open' (Safari after sleep). Record the streak; the
      // reaper evicts once it crosses SEND_FAIL_LIMIT so the mesh heals.
      state.sendFailures = (state.sendFailures || 0) + 1;
      return state.sendFailures >= SEND_FAIL_LIMIT ? 'fail-limit' : 'fail';
    }
  }

  // Arm (or re-arm, across retries) the single per-peer liveness reaper. The
  // reaper is the ONE timer that makes every death decision for this peer; it
  // runs from creation (covering the never-opened negotiation window) straight
  // through the open channel's life. The absolute negotiation deadline is kept
  // separately in _negotiationDeadline — set once on the first not-yet-connected
  // negotiation and preserved through retries — so total negotiation time is
  // bounded regardless of how many fresh PCs the retry path creates.
  _armReaper(state) {
    const peerId = state.peerId;
    if (!this._negotiationDeadline.has(peerId)) {
      this._negotiationDeadline.set(peerId, Date.now() + NEGOTIATION_DEADLINE_MS);
    }
    if (state.reaperTimer) clearInterval(state.reaperTimer);
    state.reaperTimer = setInterval(() => this._reapTick(state), this._hb.reapMs);
  }

  /** The single liveness verdict for one peer, run by the reaper interval from
   *  creation through death. This is the ONE place a peer dies for a
   *  liveness reason — it folds the three open-channel death detectors that
   *  used to be separate timers/methods (negotiation-timeout while never
   *  opened, pong-timeout and send-fail once open) plus the stale/recovered
   *  DISPLAY transition. Returns a verdict string for unit-testing:
   *  'gone' | 'negotiating' | 'reaped-negotiation' | 'reaped-send' |
   *  'reaped-pong' | 'stale' | 'recovered' | 'live'. */
  _reapTick(state) {
    if (this._peers.get(state.peerId) !== state) return 'gone';   // replaced/removed
    const now = Date.now();

    // ── never opened: bounded by the absolute negotiation deadline ──
    // A PC that fails ICE never autonomously reaches 'closed', so without this
    // a peer stuck in new/signaling/failed would wedge hasPeer() true forever
    // and no-op connectViaRelay's idempotency guard (it could never reconnect
    // bridgeless). Frees the slot; onPeerLost does NOT fire (no one used it).
    if (state.openedAt === 0) {
      const deadline = this._negotiationDeadline.get(state.peerId);
      if (deadline != null && now >= deadline) {
        this._log('negotiation-timeout', {
          peerId: state.peerId, role: state.role, state: state.state,
        });
        this._retire(state.peerId, 'negotiation-timeout');
        return 'reaped-negotiation';
      }
      return 'negotiating';
    }

    // ── open: a throwing send is definitive proof the channel is dead even
    //    when readyState lies 'open' (Safari after sleep). _pingTick records
    //    the streak; we evict one reap after it crosses the limit. ──
    if (state.sendFailures >= SEND_FAIL_LIMIT) {
      this._retire(state.peerId, 'send-failed');
      return 'reaped-send';
    }

    // ── open: heartbeat timeout (hard death) + stale↔open display flip ──
    // The liveness clock is the last RECEIPT of anything — a ping (I am the
    // ponger) or a pong (I am the pinger) — and, before the first receipt,
    // the moment the channel opened, so a channel that never hears anything
    // dies too. The reason string stays 'pong-timeout' for the marks and
    // the logs that read it.
    const lastRx = Math.max(state.lastRxAt ?? 0, state.lastPongAt ?? 0, state.lastPingRxAt ?? 0, state.openedAt ?? 0);
    if (lastRx > 0) {
      const since = now - lastRx;
      if (since > this._hb.deadMs) {
        // Nothing received long enough that the channel is dead. Evict + fire
        // onPeerLost so upper layers route around and the mesh rebuilds.
        this._retire(state.peerId, 'pong-timeout');
        return 'reaped-pong';
      }
      if (since > this._hb.staleMs && state.state !== 'stale') {
        state.state = 'stale'; this._notify(); return 'stale';
      }
      if (since <= this._hb.staleMs && state.state === 'stale') {
        state.state = 'open';  this._notify(); return 'recovered';
      }
    }
    return 'live';
  }

  // Extracted from pc.onconnectionstatechange so the terminal-state policy is
  // unit-testable (see smoke_mesh_closed_teardown.js).
  //   failed → mark + refresh path + one scheduled retry (PC may recover via a
  //            fresh negotiation).
  //   closed → terminal; the PC can never be reused. If THIS entry is still the
  //            live one (i.e. we did NOT initiate the close via _retire, which
  //            already deleted it), the channel died out from under us (remote
  //            close / abrupt drop) — tear it down so the slot frees: hasPeer →
  //            false, onPeerLost fires for upper layers to route around, and
  //            discovery (_considerCandidate → connectViaRelay) can re-drive a
  //            FRESH negotiation. Without this the peer wedges in 'closed'
  //            forever and connectViaRelay's idempotency guard no-ops
  //            permanently — a peer discovered after such a drop could never
  //            reconnect bridgeless.
  _onConnState(state, connectionState) {
    this._log('pc-state', { peerId: state.peerId, inc: state.inc, pc: connectionState });
    if (connectionState === 'failed') {
      state.state = 'failed';
      this._refreshPath(state, 'on-failed');
      this._scheduleRetry(state);
      this._notify();
    } else if (connectionState === 'closed') {
      state.state = 'closed';
      if (this._peers.get(state.peerId) === state) {
        this._retire(state.peerId, 'pc-closed');
      }
      // Row 3: the transport confirmed the close. Prompted (after our own
      // _retire) or unprompted (the involuntary row), the record goes GONE
      // and its capacity is released here and only here. Escalation forces a
      // second close and releases nothing.
      if (state.inc) { this._ledger?.gone(state.inc); this._closingPcs.delete(state.inc); this._pendingRetire.delete(state.inc); }
      this._notify();
    }
  }

  _scheduleRetry(state) {
    if (state.retryUsed) return;            // we get one retry per peer
    if (state.retryTimer) return;
    if (state.role !== 'offerer') return;   // only offerers retry; responders wait
    // Don't retry past the absolute negotiation deadline — the reaper will
    // tear the peer down so a LATER fresh discovery can re-drive cleanly.
    // Without this, each retry's fresh state resets retryUsed and the offerer
    // would re-offer every RETRY_AFTER_MS forever for an unreachable peer.
    const deadline = this._negotiationDeadline.get(state.peerId);
    if (deadline != null && Date.now() >= deadline) return;
    state.retryUsed = true;
    state.retryTimer = setTimeout(() => {
      state.retryTimer = null;
      // Has peer-left arrived in the meantime?  If so, _retire removed us.
      if (!this._peers.has(state.peerId)) return;
      this._log('retry', { peerId: state.peerId, inc: state.inc });
      // Retire the failed PC but KEEP the absolute deadline (so the fresh
      // negotiation honours the original window) and DON'T fire onPeerLost
      // (we're immediately re-initiating), then re-offer.
      // G1/G2: the retry is a NEW incarnation of the same attempt's intent.
      // It takes a fresh reservation in the same class; the old PC stays
      // charged until the transport confirms its close (v1.1 §2: duplicate
      // incarnations consume separate physical slots until closed). A
      // refused reservation ends the attempt here as 'retry-refused' (row
      // 13: a failed negotiation, so the guard token ends).
      this._retire(state.peerId, 'retry', { keepDeadline: true, notifyLost: false });
      this._initiateTo(state.peerId, { cls: state.cls });
      if (!this._peers.has(state.peerId)) {
        this._log('retry-refused', { peerId: state.peerId, inc: state.inc, cls: state.cls });
        for (const cb of this._negotiationFailedListeners) {
          try { cb(state.peerId, 'retry-refused', state.inc ?? null); }
          catch (err) { this._log('negotiation-failed-listener-threw', { peerId: state.peerId, err: err.message }); }
        }
        this._negotiationDeadline.delete(state.peerId);
      }
    }, RETRY_AFTER_MS);
  }

  // ── Cleanup ──────────────────────────────────────────────────────

  /**
   * The SINGLE teardown for a peer — every death path funnels through here
   * (dispose/reset/disconnect, peer-left, pc-closed, and the reaper's
   * negotiation-/pong-/send-fail evictions). Clears all per-peer timers,
   * closes the dc/pc, drops the map entry, and (by default) fires onPeerLost
   * for a channel that had actually opened.
   *
   * @param {string} peerId
   * @param {string} reason
   * @param {object} [opts]
   * @param {boolean} [opts.keepDeadline=false]  Keep _negotiationDeadline[peerId]
   *        — the retry path re-creates the state via _initiateTo, whose
   *        _armReaper must honour the ORIGINAL absolute deadline so total
   *        negotiation time stays bounded across retries. Default clears it so a
   *        future legitimate re-drive starts with a fresh window.
   * @param {boolean} [opts.notifyLost=true]  Fire onPeerLost iff the channel had
   *        opened. The retry path passes false: it's immediately re-initiating,
   *        so the peer isn't "lost" from the Transport's perspective.
   */
  _retire(peerId, reason, { keepDeadline = false, notifyLost = true, immediateClose = false } = {}) {
    const state = this._peers.get(peerId);
    if (!state) return;
    // "Was this channel ever open?" — check the openedAt timestamp set when
    // dc.onopen first fired, NOT the dc's current readyState. By the time
    // _retire runs the browser may already have flipped the dc from 'open' to
    // 'closing'/'closed', which would mask the real open-history and skip
    // onPeerLost — leaving stale bindings (unbindPeer never ran) and ghost
    // children in AxonaManager roles across the network.
    const wasOpen = state.openedAt > 0;
    this._log('teardown', {
      peerId, inc: state.inc ?? null, reason,
      role:    state.role,
      state:   state.state,
      hadDc:   !!state.dc,
      pings:   state.pings,
      pongs:   state.pongs,
    });
    if (state.pingTimer)     clearInterval(state.pingTimer);
    if (state.reaperTimer)   clearInterval(state.reaperTimer);
    if (state.retryTimer)    clearTimeout (state.retryTimer);
    if (state.pathPollTimer) clearInterval(state.pathPollTimer);
    if (state.bindTimer)     clearTimeout (state.bindTimer);
    // G1: a reservation never consumed (a state retired between reserve and
    // _attachPc) is released; it was never a charge.
    if (state.reservation != null) { this._ledger?.release(state.reservation); state.reservation = null; }
    // Row 3: CLOSING before the close is issued; the peer pointer clears in
    // the same step. Capacity waits for the transport's 'closed' (gone) or
    // the ledger's escalation. A state that never got a PC has no record.
    if (state.inc) this._ledger?.closing(state.inc, reason);
    if (state.inc && state.pc && this._ledger) this._closingPcs.set(state.inc, state.pc);
    // THE NATIVE CLOSE IS DEFERRED TO THE NEXT MACROTASK (4.108.0). A retire can
    // be reached from inside this very connection's data-channel callback —
    // the hello arrives on the channel, binds, is deduplicated against an
    // older channel to the same identity, and the loser is retired while its
    // own `onmessage` is still on the stack. On 2026-10-09 two Windows relays
    // froze at exactly that line (research_windows_relay_freeze_dedup_close_in_
    // callback_20261009): event loop dead, CPU time frozen, sockets held, for
    // 5 h and 16 h. libdatachannel documents that closing a PeerConnection from
    // within one of its own callbacks can deadlock. The bookkeeping above and
    // the map delete below stay synchronous — the channel is gone to every
    // reader at once — only `dc.close()` / `pc.close()` move off the current
    // stack. `immediateClose` (dispose, reset) keeps the old order where no
    // callback can be on the stack and the process may be about to exit.
    const dc = state.dc, pc = state.pc;
    const closeNative = () => {
      if (dc) try { dc.close(); } catch {}
      if (pc) try { pc.close(); } catch {}
    };
    if (immediateClose) closeNative(); else deferMacrotask(closeNative);
    this._peers.delete(peerId);
    if (!keepDeadline) this._negotiationDeadline.delete(peerId);
    // Fire onPeerLost for Transport listeners ONLY when the channel actually
    // went open → closed; retiring a never-opened peer (failed ICE) does not
    // count as a peer death because no one was using it.
    if (notifyLost && wasOpen) {
      // Carry the close reason (pong-timeout / send-failed / pc-closed /
      // peer-left / negotiation-timeout / dispose / reset / disconnect) to the
      // listener. The reason is computed at every _retire call site but was
      // dropped here until 4.76.3, so an eviction was a nameless death in the
      // logs — see peer-died-evicted enrichment in AxonaPeer.
      for (const cb of this._peerLostListeners) {
        try { cb(peerId, reason); }
        catch (err) {
          this._log('peer-lost-listener-threw', {
            peerId, err: err.message,
          });
        }
      }
    } else if (notifyLost && !wasOpen && NEGOTIATION_FAILED_REASONS.has(reason)) {
      // Row 13: the channel never opened and the attempt is over. Class A's
      // signal. 'retry' keeps the attempt alive and is excluded above by
      // notifyLost=false; dispose/reset are not failures.
      for (const cb of this._negotiationFailedListeners) {
        try { cb(peerId, reason, state.inc ?? null); }   // row 8: the channel incarnation the event came from
        catch (err) {
          this._log('negotiation-failed-listener-threw', { peerId, err: err.message });
        }
      }
    }
  }
}
