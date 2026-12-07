#!/usr/bin/env node
// index.js — axona-relay entrypoint.
//
// Boots a headless Axona mesh peer that acts as a relay/supernode and
// renders its live state to the console. Configuration is via env:
//
//   RELAY_NETWORK        prod|testnet                   (default prod)
//   BRIDGE_URL           explicit bridge URL (overrides RELAY_NETWORK)
//   RELAY_LAT/RELAY_LNG  geo prefix for the nodeId      (default SF 37.77,-122.42)
//   (there is no identity-path setting: a relay's transport id is minted fresh
//    every start and is never written to disk — INVARIANT I-ID)
//   RELAY_TUI            1=force dashboard, 0=plain log (default: auto by isTTY)
//   RELAY_HOST_KEYSPACE  1=host this relay's keyspace neighborhood so it gets
//                        recruited as a root for whatever topics land near its
//                        id — "host whatever lands near me" (default 1). This
//                        is what makes a relay participate with ZERO topic
//                        config; set 0 to opt out.
//   RELAY_TOPICS         comma-separated topics to HOST (store + serve for
//                        others, without consuming them), so the relay joins
//                        those specific axons. e.g.
//                        "pow-bench/results,pow-bench/leaderboard"
//                        v0.3: each is hosted as { region, name } where region
//                        is RELAY_TOPIC_REGION (the structured-topic anchor).
//   RELAY_TOPIC_REGION   region for RELAY_TOPICS (default = the relay's own
//                        region — where the demo/bench/share apps anchor)
//   RELAY_WATCHDOG_MS    0.155.0: how long the event loop may stop before a
//                        worker thread kills the process (default 30000; 0 =
//                        off). A frozen relay becomes a dead one, and the
//                        service manager restarts it. See src/watchdog.js.
//   (metrics: demand-driven in the kernel since v4.12.0 — any root publishes
//    snapshots while a metric topic is subscribed; no relay loop, no env knob)
//
// Quit with q or Ctrl-C.

import './polyfill.js';                 // MUST be first — installs RTCPeerConnection/WebSocket
import { cleanupWebRTC } from './polyfill.js';
import { createEphemeralIdentity, createEphemeralAuthor } from './identity.js';
import { createRelay, startRelay, stopRelay, KERNEL_VERSION, regionName, resolveRegion, regionDescriptor } from './relay.js';
import { startProbeWorker } from './probe.js';
import { startWatchdog, watchdogFromEnv, defaultDumpDir } from './watchdog.js';
import { fileURLToPath } from 'node:url';
import { dirname, join as joinPath } from 'node:path';
import { powCalibrate, powDifficulty } from '../vendor/axona-protocol/src/pow/pow.js';
import { makeDashboard, makePlainLog } from './tui.js';
import { geoCellId, geoCellCenter } from '../vendor/axona-protocol/src/utils/s2.js';
import { autoDetectRegion } from './geolocate.js';
import { resolveBridgeUrl } from './network.js';
import { renderCtx } from './logctx.js';
import { readFile } from 'node:fs/promises';
import { appendFileSync, mkdirSync } from 'node:fs';
import { buildHealthDump } from './healthdump.js';
import { buildPeerDump } from './peerdump.js';
import { watchDumpRequest } from './dumprequest.js';
import { watchStopFile } from './stopfile.js';

const RELAY_VERSION = JSON.parse(
  await readFile(new URL('../package.json', import.meta.url), 'utf8')).version;

// Resilience: a relay is long-lived infrastructure. A stray async error must NOT
// take the process down — most commonly a WebSocket `error` event on a bridge
// blip (502 while the bridge restarts, ECONNREFUSED when it's briefly down) or a
// malformed inbound frame. Log loudly and keep running; the transport's
// reconnect:true re-establishes the bridge link, and the kernel's
// dispatch-boundary guard already drops malformed frames. Without these handlers
// such errors reach Node's top level and exit the process (the recurring relay
// crashes). Same posture as pow-collector.js.
//
// Route through the active TUI's log panel when one exists — a raw console.error
// writes over the blessed/dashboard frame and shreds the display (looks like a
// crash). `activePresent` is set once main() builds the presenter; before that
// (early boot) we fall back to console so nothing is swallowed.
let activePresent = null;
const reportCaught = (msg) => {
  if (activePresent) { try { activePresent.logLine(`{red-fg}⚠{/} ${msg}`); return; } catch { /* fall through */ } }
  console.error(`⚠ ${msg}`);
};
process.on('uncaughtException',  (e) => reportCaught(`uncaughtException (continuing): ${e?.stack || e?.message || e}`));
process.on('unhandledRejection', (e) => reportCaught(`unhandledRejection (continuing): ${e?.message || e}`));

const BRIDGE_URL = resolveBridgeUrl();   // BRIDGE_URL env › RELAY_NETWORK env › prod
const USE_TUI = process.env.RELAY_TUI != null
  ? process.env.RELAY_TUI !== '0'
  : Boolean(process.stdout.isTTY);

// Transport 'debug' events worth surfacing (skips ping/pong chatter).
const INTERESTING = /bridge|welcome|mesh|peer|relay|reconnect|close|degraded|error|signal/i;
// Debug events passed through with an explicit field allowlist (see onLog).
const LIFECYCLE = {
  'teardown': ['peerId', 'inc', 'reason', 'role', 'state', 'pings', 'pongs'],
  'pc-state': ['peerId', 'inc', 'pc'],
  'dc-open':  ['peerId', 'inc', 'role'],
  'retry':    ['peerId', 'inc'],
  // Kernel 4.120.0 signal trace (David 2026-10-22, failed-dial triage). None of
  // these names matches INTERESTING, so without this list the relay dropped
  // them all (seen on the first 4.120.0 roll, 19:57Z). Metadata only.
  'offer-sent':             ['peerId', 'inc', 'attempt', 'ms'],
  'offer-recv':             ['from', 'attempt', 'existing'],
  'answer-recv':            ['from', 'inc', 'attempt', 'ms'],
  'answer-applied':         ['from', 'inc', 'attempt', 'ms', 'queued'],
  'first-remote-candidate': ['from', 'inc', 'role', 'attempt', 'ms', 'beforeSdp'],
  // Kernel 4.126.0 P3 (NO_PATH_DEFER): the kernel aborted a never-opened
  // attempt because its offer could not be delivered. The teardown row above
  // carries reason 'no-path'; this row carries the attempt the abort named.
  'negotiation-aborted':    ['peerId', 'inc', 'attempt', 'reason', 'ms'],
};

// How a ctx is rendered — and what may be cut — lives in logctx.js, because
// the rule is now on the content's SHAPE and needs a fence around it.

const DEFAULT_REGION = { lat: 37.77, lng: -122.42 };  // SF (us-west / grizzly)

// v0.3: a region token (e.g. "eagle" / "0x89") → the structured-topic region
// NAME used in { region, name } descriptors. Replaces the old synthetic-
// publisher anchor; the region→keyspace mapping is unchanged. null if unknown.
function topicRegionFor(regionTok) {
  return regionDescriptor(regionTok)?.name ?? null;
}

/**
 * Resolve the desired region from env, precedence:
 *   RELAY_REGION = "auto"          → IP-geo, then timezone, then default
 *   RELAY_REGION = name | code     → that region (e.g. "eagle" / "0x89")
 *   RELAY_LAT / RELAY_LNG          → by coordinate
 *   (none)                         → default SF
 * Returns { lat, lng, code, label, source, fileKey, notes[] }.
 */
async function resolveRegionConfig() {
  const notes = [];
  const at = (lat, lng, source, fileKey) => {
    const code = geoCellId(lat, lng, 8);
    return { lat, lng, code, label: regionName(code), source, fileKey, notes };
  };
  const tok = (process.env.RELAY_REGION ?? '').trim();

  if (tok.toLowerCase() === 'auto') {
    const got = await autoDetectRegion({ log: (m) => notes.push(m) });
    if (got) {
      const r = at(got.lat, got.lng, got.source, 'auto');
      notes.push(`detected ${r.label} (0x${r.code.toString(16)}) via ${got.source}` +
        (got.detail ? ` — ${got.detail}` : ''));
      return r;
    }
    notes.push('auto-detect unavailable; using default region');
    return at(DEFAULT_REGION.lat, DEFAULT_REGION.lng, 'default(auto-failed)', 'auto');
  }
  if (tok !== '') {
    const code = resolveRegion(tok);
    if (code == null) {
      console.error(`axona-relay: unknown RELAY_REGION "${tok}". ` +
        `Use "auto", a region name (e.g. eagle), or a code (e.g. 0x89).`);
      process.exit(1);
    }
    const c = geoCellCenter(code);
    return { lat: c.lat, lng: c.lng, code, label: regionName(code), source: 'RELAY_REGION', fileKey: regionName(code), notes };
  }
  if (process.env.RELAY_LAT != null || process.env.RELAY_LNG != null) {
    const lat = Number(process.env.RELAY_LAT ?? DEFAULT_REGION.lat);
    const lng = Number(process.env.RELAY_LNG ?? DEFAULT_REGION.lng);
    const r = at(lat, lng, 'latlng', null);
    return { ...r, fileKey: r.label };
  }
  const r = at(DEFAULT_REGION.lat, DEFAULT_REGION.lng, 'default', null);
  return { ...r, fileKey: r.label };
}

async function main() {
  const cfg = await resolveRegionConfig();
  // Phase 2: the transport id is EPHEMERAL — never persisted. Every relay mints
  // a fresh in-memory identity on each start (no cross-restart linkage; a
  // restarted relay re-joins as a new node and the cold-start anti-entropy drain
  // re-warms its keyspace). Multiple relays in one region just get distinct
  // random ids — no shared file, no lock.
  const releaseLock = null;
  const identity = await createEphemeralIdentity({ lat: cfg.lat, lng: cfg.lng });
  const mode = 'ephemeral';
  const region      = identity.region ?? cfg;
  const regionCodeN = geoCellId(region.lat, region.lng, 8);
  const regionCode  = regionCodeN.toString(16).padStart(2, '0');
  const regionLabel = regionName(regionCodeN) ?? '?';

  // STARTUP-READY ATTESTATION (Aster 017bae90 rule 5). Under LAT_TRACE, emit an
  // UNCONDITIONAL armed record BEFORE any traffic — activity-independent proof of
  // this process's EFFECTIVE runtime state (pid, start nonce, kernel version,
  // effective LAT_TRACE, node identity), cross-platform (Windows included, where
  // process env is not CLI-readable). The pre-arm coverage gate reads THIS joined
  // to the live PID census, instead of assuming arming from a launch argument or
  // waiting for pubsub-driven disc emission on an idle cold-started relay. Closes
  // both the quiet-relay false-refusal and the Windows structural-assumption
  // loophole that made the 2026-09-01 arm coverage-provisional.
  if (process.env.LAT_TRACE === '1') {
    try {
      mkdirSync('relay-logs', { recursive: true });
      appendFileSync(`relay-logs/disc-relay-${process.pid}.jsonl`, JSON.stringify({
        ev: 'armed', wall: Date.now(), pid: process.pid,
        startNonce: `${process.pid}-${Date.now()}`, kv: KERNEL_VERSION, latTrace: 1,
        self: (identity?.id || '').slice(0, 12),
      }) + '\n');
    } catch { /* attestation is best-effort; a write failure surfaces as an unarmed pid at the gate */ }
  }

  const present = (USE_TUI ? makeDashboard : makePlainLog)({
    version: RELAY_VERSION, kernelVersion: KERNEL_VERSION,
    bridgeUrl: BRIDGE_URL, nodeId: identity.id, region,
    regionLabel, regionName, mode,
  });
  activePresent = present;   // process-level error handlers now log to the panel, not over the frame

  // WATCHDOG (0.155.0). Armed before the first connect, because the 2026-10-12
  // freeze happened one second after start. A worker thread counts the beats
  // this thread fails to post; after RELAY_WATCHDOG_MS of silence it writes
  // `event-loop-stalled` to the log, dumps the process on win32, and kills it
  // so the service manager restarts a relay that would otherwise read Running
  // for ever. See src/watchdog.js. 0 turns it off.
  const watchdogMs = watchdogFromEnv();
  const watchdog = startWatchdog({ stallMs: watchdogMs });
  present.logLine(watchdog
    ? `watchdog-armed ${JSON.stringify({ stallMs: watchdog.stallMs, beatMs: watchdog.beatMs, dumpDir: process.platform === 'win32' ? defaultDumpDir() : null })}`
    : 'watchdog-off {"RELAY_WATCHDOG_MS":"0"}');
  for (const n of cfg.notes) present.logLine(`{gray-fg}geo:{/} ${n}`);
  present.logLine(`{cyan-fg}ephemeral node{/} — fresh id in ${regionLabel} (0x${regionCode}); ` +
    `transport ids are never persisted (re-minted every start)`);

  // Stage 2 (E-1): log this device's PoW solve-rate. Difficulty is 0 (inert), so
  // this is pure CALIBRATION DATA for choosing a Stage-4 difficulty — `estMintMs`
  // is the expected one-time mint cost at N bits on THIS host. Runs a ~400ms
  // benchmark once, off the critical path.
  powCalibrate().then(c => present.logLine(
    `{gray-fg}pow-calibrate{/} ${c.hashesPerSec.toLocaleString()} H/s · ` +
    `mint@16b≈${c.estMintMs[16]}ms 20b≈${c.estMintMs[20]}ms 24b≈${c.estMintMs[24]}ms · ` +
    `active diff transport=${powDifficulty('transport')} publish=${powDifficulty('publish')}`)).catch(() => {});

  // REMOVED 2026-07-25 — a "sticky region" warning that only made sense when the
  // identity was persisted: the region was baked into the file, so an explicit
  // region request was ignored once it existed. Transport ids are now minted
  // fresh every start (I-ID), so the requested region is always honoured. The
  // block was also dead-and-broken: it referenced `created` and `IDENTITY_PATH`,
  // neither of which exists any more, guarded by a mode that is never 'primary'.

  const onLog = (level, event, ctx) => {
    // CHANNEL LIFECYCLE ALLOWLIST (2026-10-03, council 4891db2f / beb22ebd).
    // The kernel's mesh logs every channel's opening, state changes and the
    // reason it was torn down (MeshManager._retire → `teardown`), but these
    // arrive at 'debug' and none matches INTERESTING, so the relay discarded
    // the one record that says why a channel closed. They pass now, with ONLY
    // the named fields: peerId is the bridge's connection handle (the meshId
    // dc-close already logs), never a nodeId or an address. `stats` stays out
    // because it carries IP:port; ice-pair (polyfill.js) records the path.
    if (level === 'debug' && LIFECYCLE[event]) {
      const keep = {};
      for (const k of LIFECYCLE[event]) if (ctx && ctx[k] !== undefined) keep[k] = ctx[k];
      present.logLine(`${event} ${JSON.stringify(keep)}`);
      return;
    }
    if (level === 'debug' && !INTERESTING.test(event)) return;
    const tag = level === 'error' ? '{red-fg}ERR{/}'
              : level === 'warn'  ? '{yellow-fg}WRN{/}' : '';
    const detail = ctx ? ' ' + renderCtx(event, ctx) : '';
    present.logLine(`${tag ? tag + ' ' : ''}${event}${detail}`);
  };

  // Stack is (re)built per connect attempt below, so these are mutable and the
  // shutdown closure always sees the live instances.
  let peer, transport, node, domain;

  // Shutdown wiring goes up BEFORE the connect so Ctrl-C / q work even while
  // we're still retrying an unreachable bridge.
  let shuttingDown = false;
  let tick = null;
  const shutdown = async (why) => {
    if (shuttingDown) return; shuttingDown = true;
    if (tick) clearInterval(tick);
    activePresent = null;        // stop routing late errors into a torn-down panel
    present.destroy();
    console.log(`\naxona-relay shutting down (${why})…`);
    try { await stopRelay({ peer, transport }); } catch { /* */ }
    cleanupWebRTC();
    try { await releaseLock?.(); } catch { /* */ }
    process.exit(0);
  };
  process.on('relay:quit', () => shutdown('quit'));
  process.on('SIGINT',  () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  // 6a (Closer-Born v0.6): the Windows service wrapper asks for this same
  // graceful shutdown (peer.leave() hands off every root and backup) by
  // writing RELAY_STOP_FILE; it terminates the job only after its grace.
  watchStopFile(process.env.RELAY_STOP_FILE, (why) => shutdown(why), { fresh: process.env.RELAY_STOP_FRESH === '1' });

  // OBSERVABILITY (#58/#60): an on-demand health dump, because a headless relay
  // had NO query surface at all. health() carries per-role children counts and
  // the mesh view, but RELAY_TUI=0 means nothing renders it and the process
  // listens on no port — so in production the values existed and could not be
  // reached. Asked and answered on 2026-09-07: whether a yielding root has a
  // seated subtree was unanswerable on the live fleet.
  //
  // A SIGNAL, deliberately, not an HTTP endpoint: no listener, no port, no auth
  // surface, no new dependency, and it rides the log pipeline that is already
  // collected. Query with:
  //     systemctl kill -s SIGUSR1 axona-relay@<region>.service
  // then read the `health-dump` line from journalctl. Read-only; it cannot
  // change relay behaviour, and a throw here must never reach the relay.
  //
  // PEER DUMP (0.198.0, David 2026-11-09): the same request also prints
  // `peer-dump`, this relay's own node id and the node ids it holds a channel
  // to (src/peerdump.js). It is a SECOND line so `health-dump` keeps its size
  // and its readers. Each line fails alone: a throw in one never costs the other.
  const emitDumps = () => {
    try {
      if (!peer) { onLog('warn', 'health-dump-unavailable', { why: 'peer not yet connected' }); return; }
      const h = peer.health();
      // CONTRACT (verified at AxonaPeer.js:3178-3190, 3246-3258): health()
      // returns `axonRoles`, NOT `roles`, and each entry is
      // { topic, isRoot, children:<count>, cacheSize }. The first cut of this
      // handler read h.roles and mapped r.topicId/r.nature — all three wrong —
      // so it emitted roles:0 seated:[] unconditionally, and I misread that
      // empty output as "the relay just restarted". Vega caught it. Read the
      // shape, do not assume it.
      //
      // THAT LIMIT IS GONE as of kernel 4.100.0: health() used to drop
      // role.subscribers, so this dump gave CHILD relay counts only and the
      // seated-SUBSCRIBER count had to come from the root-transition log.
      // inspectRoles() had always computed it; health() re-narrowed the row and
      // threw it away. The dump now carries subs, nature and replicaAgeMs per
      // role, which is what makes a relay able to answer "do I hold a role with
      // no subscribers and no messages" at all — relays serve no /diag, so
      // before this the answer existed on the two bridges and nowhere else.
      // On an older kernel those three print null and nothing else changes.
      // THE COUNTERS (0.161.0): the channel ledger's stats and the mesh's
      // attempt/reject counters live on the transport, not in health(). Each
      // read is guarded on its own so a throw in one loses nothing else.
      let ledger = null, mesh = null;
      try { ledger = transport?.channelLedgerStats?.() ?? null; } catch { ledger = null; }
      try { mesh = transport?.mesh?.degreeStats?.() ?? null; } catch { mesh = null; }
      // Each line has its OWN guard (Aster cd4d626b): a throw while building or
      // writing health-dump is reported and peer-dump is still attempted.
      let bridgeReturn = null;
      try { bridgeReturn = peer?.bridgeReturnStatus?.() ?? null; } catch { bridgeReturn = null; }
      try { onLog('info', 'health-dump', buildHealthDump(h, { ledger, mesh, bridgeReturn })); }
      catch (e) { try { onLog('warn', 'health-dump-failed', { err: String(e && e.message || e) }); } catch { /* */ } }
      try { onLog('info', 'peer-dump', buildPeerDump(h, transport, { relay: RELAY_VERSION, kernel: KERNEL_VERSION })); }
      catch (e) { try { onLog('warn', 'peer-dump-failed', { err: String(e && e.message || e) }); } catch { /* */ } }
    } catch (e) {
      try { onLog('warn', 'health-dump-failed', { err: String(e && e.message || e) }); } catch { /* */ }
    }
  };
  process.on('SIGUSR1', emitDumps);
  // THE REQUEST FILE (src/dumprequest.js): rewrite `dump-requests/request` in the
  // checkout and every relay sharing it dumps once. Windows has no SIGUSR1, so
  // that was the only way to ask there. Since 0.205.0 it is armed on EVERY
  // platform (Aster f3b80b9a): a file is addressed to nobody, so the asker
  // needs no process id, and relay-dump.sh and relayctl.ps1 dump ask the same
  // way. RELAY_DUMP_DIR names another directory. SIGUSR1 above still works for
  // an operator who names the process (systemctl kill on a droplet unit).
  {
    const dumpDir = process.env.RELAY_DUMP_DIR
      || joinPath(dirname(fileURLToPath(import.meta.url)), '..', 'dump-requests');
    if (dumpDir) {
      const w = watchDumpRequest(dumpDir, emitDumps);
      if (w) onLog('info', 'dump-request-armed', { path: w.path });
    }
  }

  // Resilient startup: a bridge that's down or restarting (ECONNREFUSED / 502 /
  // handshake timeout) must not kill the relay. webTransport's reconnect:true
  // only self-heals AFTER a first successful bind — a failed FIRST connect does
  // NOT auto-retry — so we drive the retry here, rebuilding the stack each
  // attempt (re-calling start() on a half-dead transport is unsafe) and bounding
  // each attempt with a timeout so a hung connect can't stall us. The timeout
  // timer also keeps the event loop alive so the process can't silently drain
  // out while the bridge is unreachable. Once connected, reconnect:true takes
  // over for later drops.
  const CONNECT_TIMEOUT_MS = 20000;
  for (let attempt = 1; !shuttingDown; attempt++) {
    if (transport) {                       // tear down the prior failed attempt
      try { await stopRelay({ peer, transport }); } catch { /* */ }
      try { cleanupWebRTC(); } catch { /* */ }
    }
    ({ peer, transport, node, domain } = createRelay({ bridgeUrl: BRIDGE_URL, identity, region, onLog }));
    peer.onPeerJoin?.((id)  => present.logLine(`{green-fg}+ peer{/} ${id.slice(0, 12)}…`));
    peer.onPeerLeave?.((id) => present.logLine(`{gray-fg}- peer{/} ${id.slice(0, 12)}…`));
    ['info', 'warn', 'error'].forEach((lvl) => peer.onLog?.(lvl, (msg, ctx) => onLog(lvl, msg, ctx)));
    peer.onError?.((err) => onLog('error', err?.code || 'error', { message: err?.message }));
    // RELAY-SIDE disc/lat capture (Aster condition 1, 2026-08-31): under LAT_TRACE
    // the routing relays — not just the sidecars — record their pubsub:disc events
    // (became-root / sub-root / term-verify / branch-reattach, each carrying the
    // topicId hex) and lat stages to a per-pid JSONL. This closes the terminal-
    // verify attribution gap and lets a trial's local-minimum distance/escape join
    // to its outcome. DEFAULT OFF (LAT_TRACE unset ⇒ byte-identical to before), and
    // the fresh peer per connect attempt gets one handler (the prior peer is torn
    // down), so a reconnect does not double-log.
    if (process.env.LAT_TRACE === '1') {
      try { mkdirSync('relay-logs', { recursive: true }); } catch { /* */ }
      const discFile = `relay-logs/disc-relay-${process.pid}.jsonl`;
      peer.onLog?.('info', (msg, ctx) => {
        if (!ctx || (msg !== 'pubsub:disc' && msg !== 'pubsub:lat-stage')) return;
        try { appendFileSync(discFile, JSON.stringify({ wall: Date.now(), pid: process.pid, self: (identity?.id || '').slice(0, 12), stream: msg === 'pubsub:disc' ? 'disc' : 'lat', ...ctx }) + '\n'); } catch { /* */ }
      });
    }
    try {
      await Promise.race([
        startRelay({ peer, transport }),
        new Promise((_, rej) => setTimeout(() => rej(new Error('connect/handshake timeout')), CONNECT_TIMEOUT_MS)),
      ]);
      break;
    } catch (e) {
      if (shuttingDown) return;
      const wait = Math.min(30000, 2000 * attempt);
      present.logLine(`{yellow-fg}WRN{/} bridge connect failed (attempt ${attempt}): ` +
        `${e?.message || e} — retry in ${Math.round(wait / 1000)}s`);
      await new Promise((r) => setTimeout(r, wait));
    }
  }
  if (shuttingDown) return;
  present.logLine('started — meshing…');

  // RELAY-SIDE PROBE FACILITY (0.150.0, David 2026-10-08): a request file
  // dropped into the checkout's probe-requests/ makes THIS relay a sender in
  // the all-pairs RTT matrix (src/probe.js). The directory is anchored on this
  // file's location, not the cwd, so a Windows service or a systemd unit finds
  // the same place a laptop relay does. RELAY_PROBE=0 turns it off.
  if ((process.env.RELAY_PROBE ?? '1') !== '0') {
    const probeDir = process.env.RELAY_PROBE_DIR || joinPath(dirname(fileURLToPath(import.meta.url)), '..', 'probe-requests');
    const pollMs = Number.parseInt(process.env.RELAY_PROBE_POLL_MS ?? '10000', 10);
    try {
      startProbeWorker({ peer, transport, selfId: identity.id, dir: probeDir, pollMs, log: onLog, label: process.env.RELAY_PROBE_LABEL || null });
      onLog('info', 'probe-worker-armed', { dir: probeDir, pollMs });
    } catch (e) { onLog('warn', 'probe-worker-failed', { err: String(e?.message || e) }); }
  }

  const startedAt = Date.now();
  tick = setInterval(() => {
    let health;
    try { health = peer.health(); }
    catch (e) { present.logLine(`{red-fg}health() threw{/} ${e.message}`); return; }
    present.update({ health, uptimeMs: Date.now() - startedAt, regionCode });
  }, 1000);

  // HOST mode: a relay's job is to store + serve topics for OTHERS, which is
  // decoupled from subscribing (consuming). peer.host() volunteers the relay
  // for its keyspace neighborhood so it's recruited as a root for whatever
  // lands near its id — participation with zero topic config. RELAY_TOPICS
  // additionally hosts named topics. Neither registers a consumer. Fire-and-
  // forget so it never blocks shutdown; waits briefly for the mesh to converge
  // so the announce anchors on the right K-closest set.
  void (async () => {
    const hostKeyspace = (process.env.RELAY_HOST_KEYSPACE ?? '1') !== '0';
    const topics = (process.env.RELAY_TOPICS ?? '').split(',').map((s) => s.trim()).filter(Boolean);
    if (!hostKeyspace && !topics.length) return;
    // Anchor named topics at the relay's OWN region by default, so a regional
    // relay hosts in its own keyspace — matching same-region apps — instead of
    // being pinned to us-east. Override with RELAY_TOPIC_REGION.
    const anchorRegion = (process.env.RELAY_TOPIC_REGION ?? ('0x' + regionCode)).trim();
    const topicRegion = topicRegionFor(anchorRegion);
    if (topics.length && !topicRegion) { present.logLine(`{red-fg}ERR{/} RELAY_TOPICS: unknown RELAY_TOPIC_REGION "${anchorRegion}"`); return; }
    const readyBy = Date.now() + 25000;
    while (!shuttingDown && Date.now() < readyBy && (node.synaptome?.size ?? 0) < 3) {
      await new Promise((r) => setTimeout(r, 500));
    }
    if (shuttingDown) return;
    if (hostKeyspace) {
      try {
        await peer.host();   // host my keyspace — recruit for nearby topics, no consume
        present.logLine(`{cyan-fg}hosting{/} keyspace 0x${regionCode} — recruiting as a root for nearby topics`);
      } catch (e) {
        present.logLine(`{red-fg}ERR{/} host keyspace: ${e?.message || e}`);
      }
    }
    let n = 0;
    for (const topic of topics) {
      if (shuttingDown) return;
      try {
        await peer.host({ region: topicRegion, name: topic });   // store + serve, don't consume
        n++;
        present.logLine(`{cyan-fg}hosting{/} ${topic} @ ${topicRegion} — serving its axon`);
      } catch (e) {
        present.logLine(`{red-fg}ERR{/} host ${topic}: ${e?.message || e}`);
      }
    }
    if (topics.length) present.logLine(`{gray-fg}RELAY_TOPICS: ${n}/${topics.length} hosted — watch the "root axon" panel for promotion to root{/}`);
  })();

  // Metrics are DEMAND-DRIVEN in the kernel since v4.12.0 (METRICSON): any
  // node that is root for a topic publishes snapshots to metricTopic(T) while
  // a subscriber's lease is fresh — relays included, with no special loop.
  // The old push-based relay metrics loop is retired; it would double-publish.
  present.logLine(`{cyan-fg}metrics{/} demand-driven (kernel METRICSON) — snapshots publish while a metric topic has subscribers`);
}

main().catch((err) => {
  console.error('axona-relay failed to start:', err);
  process.exit(1);
});
