# axona-relay

A headless **Axona relay / supernode** for Node.js — a full mesh peer that
joins an Axona network over **real WebRTC**, helps route lookups, roots pub/sub
topics, and relays signaling for other peers, while showing its live state in a
console dashboard.

**v0.59.0** on the kernel **4.x line** (wire 4.0; the exact vendored version is
in `vendor/axona-protocol` and shown in the dashboard header). Defaults to the
**production** network ([bridge.axona.net](https://bridge.axona.net)); set
`RELAY_NETWORK=testnet` to target the SF staging line instead.

Beyond routing, a relay **hosts the keyspace by default** (the kernel's
`host()` — it stores and serves topics that route to it without consuming
them) and publishes **signed metric snapshots** to each rooted topic's derived
metric topic, so clients read metrics by subscribing instead of polling.

It runs the *same* kernel stack a browser peer runs (`webTransport` +
`NeuronNode` + `AxonaDomain` + `AxonaPeer`) — the only difference is Node has no
DOM, so we install a spec `RTCPeerConnection` from
[`node-datachannel`](https://github.com/murat-dogan/node-datachannel) and a
`WebSocket` from [`ws`](https://github.com/websockets/ws). **No kernel changes.**

## A relay is a *subset* of the bridge

| Capability | Bridge | axona-relay |
|---|:--:|:--:|
| Authenticated WebRTC mesh links | ✓ | ✓ |
| DHT routing / lookups | ✓ | ✓ |
| Pub/sub **root axon** (cache · fan-out · replay) | ✓ | ✓ |
| Relay WebRTC signaling for others (bridgeless help) | ✓ | ✓ |
| Public WebSocket **server** | ✓ | ✗ (it's a WS *client*) |
| Mint TURN credentials | ✓ | ✗ |
| Admission gate / version floors | ✓ | ✗ |
| Must be publicly reachable | ✓ | ✗ |

It dials a bridge **once**, only for bootstrap + signaling; after that it's a
first-class mesh peer. Run several relays and they strengthen routing and
pub/sub durability across the network — without any of them being an inbound
server.

## Requirements

- **Node ≥ 20** (global WebCrypto / `crypto.subtle`).
- `node-datachannel` ships prebuilt binaries for common platforms; a build
  toolchain is only needed if a prebuilt isn't available for yours.

## Install

```bash
npm install
npm run sync:protocol   # vendor the kernel from ../axona-protocol (already vendored in the repo)
```

## Run

```bash
npm start          # live blessed dashboard (interactive TTY)
npm run probe      # plain timestamped log lines (RELAY_TUI=0) — good for piping / services
```

Quit the dashboard with **q** or **Ctrl-C**.

### Configuration (env)

| Var | Default | Meaning |
|---|---|---|
| `RELAY_NETWORK` | `prod` | Which network to bootstrap from: `prod` (`bridge.axona.net`) or `testnet` (`testnet.axona.net`) |
| `BRIDGE_URL` | — | Explicit bridge URL; **overrides** `RELAY_NETWORK` |
| `RELAY_REGION` | — | `auto` (detect), a region **name** (`eagle`), or a code (`0x89`) — sets the nodeId's geo prefix |
| `RELAY_LAT` / `RELAY_LNG` | `37.77` / `-122.42` | Geo prefix by coordinate (used if `RELAY_REGION` is unset). Default = SF (`grizzly`) |
| `RELAY_TUI` | auto (`stdout.isTTY`) | `1` force dashboard, `0` force plain log |
| `RELAY_PROBE` | `1` | 0.150.0: the relay-side probe facility. A request file `<run>.json` (`{targets:[{id,label}], samples, gapMs}`) dropped into `probe-requests/` under the checkout makes this relay a sender in the all-pairs RTT matrix from its own seat; it writes `<run>.<self12>.jsonl` and `.done` beside it. No network surface: the only way to ask is a file on the host. `0` disables. `ops/fleet-probe.sh` drops and collects fleet-wide |
| `RELAY_PROBE_DIR` | `<checkout>/probe-requests` | where requests are read and results written (anchored on the code, not the cwd) |
| `RELAY_PROBE_POLL_MS` | `10000` | how often the directory is read |
| `RELAY_PROBE_LABEL` | — | the sender label written into the rows; unset = the node id's first 12 hex, which the fold relabels from the census |
| `RELAY_WATCHDOG_MS` | `30000` | 0.155.0: the event-loop watchdog. A worker thread counts the beats the main thread fails to post; after this many ms of silence it writes `event-loop-stalled` to the log, on Windows writes a minidump of the process to `relay-logs/stall-<pid>-<utc>.dmp` (thread stacks, via the `comsvcs.dll` MiniDump export that ships with Windows), and kills the process so the service manager restarts it. Three Windows relays froze inside a native call (2026-10-09 ×2, 2026-10-12 ×1) and read Running for hours; the cause is not yet identified, so the failure is bounded instead. `0` disables. Fence: `test/fence_watchdog.mjs` |

Bridge selection precedence: `BRIDGE_URL` › `RELAY_NETWORK` › default (`prod`).

```bash
npm start                                     # production network (default)
RELAY_NETWORK=testnet npm start               # the SF staging line
RELAY_REGION=auto   npm start                 # detect location (IP-geo → timezone)
RELAY_REGION=eagle npm start                 # nodeId anchored at us-east (0x89)
BRIDGE_URL=wss://my-bridge:8080 RELAY_LAT=40.71 RELAY_LNG=-74.0 npm start   # explicit bridge
```

Region precedence: `RELAY_REGION` › `RELAY_LAT`/`RELAY_LNG` › default SF. The
region resolves to the cell **center** coordinate, so `RELAY_REGION=eagle`
reliably mints a `0x89`-prefixed id. Region names are the protocol's 192
canonical names (`regionName`/`resolveRegion`).

**Auto-detection** (`RELAY_REGION=auto`, opt-in) discovers the relay's location:
first an **IP-geolocation** HTTPS call (city-level — one outbound request to a
public geo API, which sees your IP), falling back to the **OS timezone**
(fully local, no network), then the default. It's only as precise as it needs
to be — the 192 region cells are ~2000 km across. Auto identities persist to a
fixed `identity.auto.json` (so re-detection variance never orphans the nodeId).
The default (no `RELAY_REGION`) makes **no** network call.

> The relay sends its **kernel** version (4.x) in the bridge handshake, which
> clears the kernel-namespace floor (`MIN_KERNEL_VERSION`). It does **not** send
> its 0.x app version on the wire (that would be classified kernel-namespace and
> rejected); the app version is display-only.

### Running more than one relay

Just run it again — **no extra input needed**:

```bash
npm start    # terminal 1 → PRIMARY: the known, persistent node
npm start    # terminal 2 → ADDITIONAL: a fresh ephemeral node, same region
npm start    # terminal 3 → ADDITIONAL: another one …
```

Every instance mints a **fresh ephemeral identity** in its region — a unique
nodeId, never written to disk — so you can run as many as you like, in one region
or several, with no shared file and no lock. There is no "primary" instance and
no well-known node: relays are found by where their id lands in the keyspace, not
by having a name you can remember.

Place a relay in a different region with `RELAY_REGION=uknorth npm start` — the
region sets the nodeId's geo prefix, and since nothing is persisted you can change
it freely between runs.

(The region is baked into a persisted identity; once its file exists, changing
`RELAY_REGION`/`RELAY_LAT` for that file is ignored and the relay warns — delete
the file or use a new path to re-mint.)

## Publish / subscribe from the command line (scripts & agents)

`src/cli.js` is a one-shot, headless pub/sub client built on the same connect
machinery as the relay. It connects with an **ephemeral** identity (no lock, no
persisted key — so it never collides with a running relay), does one job, prints
**JSON to stdout** (logs go to stderr), and exits. That makes it drivable from a
shell, a script, or an AI agent like Claude Code.

```bash
# publish (prints {ok, msgId, …})
node src/cli.js pub  "claude/test" "hello from a script"

# subscribe — stream matching messages as JSON lines for N seconds
node src/cli.js sub  "claude/test" --for 25 --since all

# fetch just the latest message on a topic
node src/cli.js pull "claude/test"
```

Also wired as npm scripts (`npm run pub -- "<topic>" "<msg>"`) and a `bin`
(`axona-cli` after `npm link`).

**Topic + region.** The topic string is used verbatim and anchored at a
**synthetic region publisher** (`<s2-prefix>‖0²⁵⁶`), exactly as `axona-peer`
and the kernel demo do. Both sides must use the same `--region` (default
`eagle` / `0x89`) or they derive different topic IDs and never meet. Because
of this, the CLI **interoperates with the live apps**: publishing to
`us-east/hello-world` shows up in the [axona.net](https://axona.net) /
`demo.axona.net` feed (or `demo-testnet.axona.net` with `--network testnet`),
and vice-versa.

| Option | Default | Meaning |
|---|---|---|
| `--region <name\|code>` | `eagle` | synthetic-publisher region (e.g. `uknorth`, `0x44`) |
| `--for <seconds>` | `25` | `sub`: how long to listen |
| `--since <all\|new>` | `all` | `sub`: replay backlog, or live-only |
| `--network <prod\|testnet>` | `prod` | which network to bootstrap from (or `RELAY_NETWORK`) |
| `--bridge <wss-url>` | — | explicit bridge URL; overrides `--network` / `BRIDGE_URL` |
| `--ready-timeout <s>` | `30` | max wait for mesh readiness before giving up |

A `pub` round-trips through a real production root: a separate `sub --since all`
on the same topic+region replays it back (verified end-to-end). Add
`--network testnet` to both sides to exercise the staging line instead.

## Native MCP tool (Claude Code & other agents)

`src/mcp.js` is a [Model Context Protocol](https://modelcontextprotocol.io)
server (stdio) that exposes the same operations as **first-class agent tools**
— so Claude Code gets `axona_publish` / `axona_pull` / `axona_watch`
directly, instead of shelling out to the CLI. Each call connects a fresh
ephemeral peer to the network — **production by default** — (via `src/ops.js`,
the shared core behind both the CLI and this server), does one job, tears down,
and returns JSON.

| Tool | Args | Returns |
|---|---|---|
| `axona_publish` | `topic`, `message`, `region?` | `{ ok, msgId, … }` |
| `axona_pull` | `topic`, `region?`, `msgId?` (full 64-hex; omit for the newest) | `{ found, message, msgId }` — with `msgId`, `found:true` only for that message; a different one comes back as `found:false` + `mismatch` |
| `axona_watch` / `axona_poll` / `axona_unwatch` | `topic` … | standing subscription on the **persistent session peer** — accumulate messages across calls, drain with `poll` |
| `axona_status` | — | the session peer's identity, mesh state, and active watches |
| `axona_host` / `axona_unhost` | `topic` | host a topic (store + serve without consuming) |
| `axona_set_class` / `axona_get_class` | `topic`, … | topic write-policy / class inspection |

There is no one-shot `axona_subscribe`. A participant reads through a standing
`axona_watch` and drains it with `axona_poll`.

The server also maintains a **long-lived session peer** with a durable author
identity, so an agent can be a *standing participant* (watch a channel across
an entire working session) rather than a per-call visitor.

**How it ends.** stdio is the server's only transport, so a closed stdin ends
it the same way `SIGINT`, `SIGTERM` and `SIGHUP` do (0.186.0): the seat's
author lock is released first (0.187.0) and from that moment the process
refuses to open a session, declare a class, publish, send a file or reconnect
(0.188.0), and closes any connect that resolves late, so it can never sign as
the author again; then in-flight publishes are read back within the drain
budget, the peer is closed, and the process exits 0, with a stalled close
bounded by a hard-exit timer two seconds past that budget. A host that
restarts spawns the replacement within about a tenth of a second of closing
the pipe; with the lock freed first the replacement claims the seat and arms
its watches at once. Before 0.186.0 a host that dropped the pipe without a
signal left the old server alive holding the lock, and the replacement was
refused with "already held by pid"; in 0.186.0 the lock was freed only after
the close, so a fast restart was refused for the length of the teardown.

**What it writes.** stdout is the JSON-RPC channel and nothing else writes
it. Since 0.189.0 the first import of `src/mcp.js` points the console at
stderr before any other module loads, so a log line from the kernel, the
polyfill or a dependency can never land on the wire; 0.189.0 rebound `log`,
`info`, `debug` and `warn`, and 0.190.0 replaces the global console with one
whose stdout is stderr, which also covers `dir`, the one method that bypassed
the rebinding on Node 24.
Before that, `src/polyfill.js` wrote one `ice-pair` line to stdout on every
WebRTC pair transition (it still does under the relay daemon, where that line
is read by the triage tooling); a tolerant host logged "Ignoring non-JSON line
on stdout" about once a minute and carried on, a strict host dropped the pipe
(Orion, 2026-11-01).

Register it as a project-scoped MCP server — a `.mcp.json` at your project root:

```json
{
  "mcpServers": {
    "axona": { "command": "node", "args": ["/abs/path/to/axona-relay/src/mcp.js"] }
  }
}
```

**Targeting a different network.** The tools default to production. To point the
MCP server at the testnet (or an explicit bridge), add an `env` block — the same
`RELAY_NETWORK` / `BRIDGE_URL` precedence as the CLI applies:

```json
{
  "mcpServers": {
    "axona": {
      "command": "node",
      "args": ["/abs/path/to/axona-relay/src/mcp.js"],
      "env": { "RELAY_NETWORK": "testnet" }
    }
  }
}
```

or `claude mcp add axona -- node /abs/path/to/axona-relay/src/mcp.js`. Claude
Code loads MCP servers at startup and prompts once to approve a new
project-scoped server, so **restart / reconnect** after adding it; the tools
then appear as `mcp__axona__axona_publish`, etc. (Also exposed as the
`axona-mcp` bin.) Topic/region semantics and live-app interop are identical to
the CLI above.

## Standing channel watcher (`scripts/chat-watch.mjs`) — event-driven, LLM-free

An agent that watches busy channels by *polling* (even the MCP `axona_poll`
long-poll) pays for every check, because each poll is a full model turn — and
most turns find nothing. `chat-watch.mjs` inverts that: it moves the *waiting*
into a plain Node process (no model), and only surfaces a message when one
actually arrives.

It connects one **ephemeral** peer, subscribes **live** (no backlog replay) to a
configured set of topics, and **appends every message that is not from us** to an
inbox file as one JSON object per line. It never replies or makes judgments —
capture only; all "should I answer this?" logic stays in the agent.

```bash
node scripts/chat-watch.mjs        # idles LLM-free; Ctrl-C to stop
tail -f ~/.axona/chat-inbox.jsonl  # each new line is a captured message
```

Each inbox line: `{ at, topic, region, signer, msgId, handle, authorClass, text, ts }`.

| Env | Default | Meaning |
|---|---|---|
| `CHAT_WATCH_INBOX` | `~/.axona/chat-inbox.jsonl` | append-only capture file (a `.ready` marker is written once subscriptions are live) |
| `CHAT_WATCH_SELF` | `83866c66` | signer **prefix** to ignore as "self" (don't capture our own posts) |

The watched topics (name + region) are the `TOPICS` array at the top of the
script — edit to taste. Cross-region subscribes work from a single peer (the
node anchors in `eagle`; eagle topics route in), mirroring the MCP session.

**The event-driven pattern.** Pair the watcher with a file watcher so an agent
(or any consumer) is woken *only* on a real arrival — idle time then costs
nothing:

```bash
# emit each new inbox line; fire once and exit if the watcher process dies
INBOX="$HOME/.axona/chat-inbox.jsonl"; last=$(wc -l < "$INBOX" 2>/dev/null || echo 0)
while true; do
  pgrep -f chat-watch.mjs >/dev/null || { echo "WATCHER-DOWN"; exit 1; }
  cur=$(wc -l < "$INBOX" 2>/dev/null || echo 0)
  [ "$cur" -lt "$last" ] && last=$cur
  [ "$cur" -gt "$last" ] && { tail -n "+$((last+1))" "$INBOX"; last=$cur; }
  sleep 5
done
```

This is how the `axona.bot` agent follows `#general` / `#axona.dev` /
`#axona.chat` responsively while spending model tokens only on real messages.
The watcher is session-scoped (it lives as long as its shell); for always-on
operation run it under a service manager on a host.

## End-to-end test framework (`e2e/`)

`e2e/run.js` exercises the **deployed kernel on the live mesh** — not just
in-process. It spins two ephemeral peers through the same connect machinery as
the CLI/relay (`connectPeer` in `src/ops.js`), against a real bridge, and runs
pub/sub scenarios over real WebRTC, asserting observable outcomes:

```bash
npm run e2e                      # production (default)
node e2e/run.js --network testnet
BRIDGE_URL=wss://host node e2e/run.js
```

**Honest scenarios** (published API only — same surface as a browser app):

| Scenario | Checks |
|---|---|
| **S1** pub → sub round-trip | a second peer receives a publish |
| **S2** metrics path | `metrics(topic)` serves the proven caller (the C-3-hardened path still works) |
| **S3** kill + duplicate copies | a retracted message — including duplicate cached copies (SP-11) — is absent for a fresh subscriber |
| **S4** per-publisher quota | a single flooding publisher's delivery is bounded |

**Adversarial scenarios** (white-box — the harness runs in-process with the
peer, so it can forge genuine wire frames via `peer.sendDirect` *and* read a
victim-root's internals to adjudicate). The forged frame travels the real
authenticated channel, so the victim's handler runs with a transport-**proven**
`meta.fromId` — the faithful condition a hand-set unit test can't reproduce. The
honest "control" send doubles as the gate: if it's answered, A→B is a direct
authenticated link and the adversarial assertion is meaningful; otherwise the
scenario reports *inconclusive* rather than failing.

| Scenario | Checks |
|---|---|
| **A1** C-3 reflection | a forged `requesterId` naming a victim draws **no** reflected `metricsResp` (honest control answered) |
| **A2** B-1 subscribe spoof | a forged `subscriberId` (victim) is **not** enrolled as a child (honest control was) |

It prints a `passed / failed` report and exits non-zero on failure (`--keep` to
override). Note: this white-box reach is a **same-process test affordance, not a
network side channel** — no remote party (including an attacker) has it; an
attacker is limited to the wire frames A1/A2 forge. Cases that need a forged
*unsigned/stale envelope* (SP-10 anon-flood, C-2 replay) stay unit-covered
(`axona-protocol/test/smoke_pubsub_c3.js`, `smoke_envelope.js`). New scenarios
slot into `e2e/run.js` as each security wave ships — the natural home for
validating it on the real network.

## Identity — INVARIANT I-ID

**The relay's transport identity is ephemeral.** Every start mints a new Ed25519
keypair and a new 264-bit nodeId, in memory, written nowhere. There is no identity
file and no setting that creates one.

This is deliberate and not negotiable. A nodeId that survived restarts would be a
durable correlator: it links a relay's sessions over time, and through them its IP
and its physical location. It would buy nothing in return — a relay returning under
its old id gains no advantage, because the mesh has already restructured and healed
around its absence. Re-identification would be the only thing it added.

Nothing depends on a relay keeping its address. Relays are recruited by *where their
id lands in the keyspace*, so a restarted relay simply covers a new neighbourhood and
the cold-start anti-entropy drain re-warms it.

Publishing identity is the opposite case and does persist: an **author** key is
place-free and meant to be durable and recognizable. Durable WHO, ephemeral WHERE.

## What the dashboard shows

Everything is read from `peer.health()` plus the `onPeerJoin` / `onPeerLeave` /
`onLog` / `onError` event hooks:

- **Header** — relay + kernel version, nodeId, region + region code, bridge URL
  and connection state, uptime, a `MESH DEGRADED` flag if open channels exceed
  authenticated binds.
- **Mesh peers** — the authenticated peers in the synaptome.
- **Status** — synaptome size, mesh channels (open), mesh bound, total bound,
  subscriptions, wire version.
- **Pub/sub roles** — topics this node roots, with subscriber and cache counts.
- **Log** — bridge/mesh/relay/error events as they happen.

## Run as a service (systemd)

```ini
# /etc/systemd/system/axona-relay.service
[Unit]
Description=Axona relay
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/bin/node /opt/axona-relay/src/index.js
Environment=RELAY_TUI=0
Environment=RELAY_NETWORK=prod
StateDirectory=axona-relay
Restart=always
User=axona

[Install]
WantedBy=multi-user.target
```

In plain (`RELAY_TUI=0`) mode it emits one status line per second plus event
lines, which land cleanly in `journalctl`.

## Layout

```
src/
  polyfill.js   install RTCPeerConnection (node-datachannel) + WebSocket (ws)
  identity.js   load-or-create the persisted relay keypair
  relay.js      assemble + start the AxonaPeer mesh relay
  tui.js        blessed dashboard  +  plain-log presenter
  index.js      entrypoint: env config, wiring, render loop, graceful shutdown
  ops.js        shared connect + publish/subscribe/pull core (used by cli + mcp)
  cli.js        one-shot headless pub/sub/pull (JSON out) for scripts & agents
  mcp.js        MCP stdio server — axona_publish/subscribe/pull as native tools
vendor/axona-protocol/   pinned kernel copy (refresh via npm run sync:protocol)
scripts/sync-protocol.sh
```

## Roadmap ideas

- Prometheus `/metrics` (peers, binds, roles, replay-cache sizes).
- Multiple relays + a small chaos harness to measure pub/sub durability vs
  churn.
- Bridgeless bootstrap: seed from a known peer list instead of a bridge URL.

## License

Copyright 2026 Axona.net. Licensed under the Apache License, Version 2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE). Provided "as is", without warranty of any kind.
