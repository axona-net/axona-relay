# two-roots-measure: test tooling for the Two-Roots testnet measurement

TEST ONLY. Nothing here is loaded by a relay unless it is started with
`--import` and two environment variables. No production relay uses it.

Plan: `axona-docs` `architecture/Two-Roots-Testnet-Measurement-Plan-v0.3.md`.
Kernel under test: `axona-protocol` branch `feat/two-roots-one-winner`.

| File | What it is | Local validation |
|---|---|---|
| `fault-switch.mjs` | Drops and delays hand-over FRAMES to named relays, from a control file. User space. Not packet loss. | `node ops/two-roots-measure/test-fault-switch.mjs <kernel worktree>`: 8 checks on two in-process managers |
| `rollback.mjs` | Snapshot, independent watchdog, idempotent restore with verification | `node ops/two-roots-measure/test-rollback.mjs`: 6 checks in a sandbox of dummy processes |
| `probe-lib.mjs` | Publisher, fresh reader, reconciliation and the service check, as functions of a kernel peer. Per message: sent, confirmed by a live WITNESS on another peer, stored (supplied by the controller, null when not read), fresh-read count. The witness is shown attached by a priming message before anything is scored | `node ops/two-roots-measure/test-probe.mjs <kernel worktree>`: 7 checks on real peers over the kernel's in-process sim network |

Not here yet: the run controller, and the thin wrapper that connects the probes to a
bridge. The probes have run only on the in-process sim network.

Why a witness: `peer.pub()` returns `{ ok: true }` with no message id and no
acknowledgement, and the kernel does not deliver a publisher its own messages. A
publisher alone cannot confirm a write.

Module identity, checked from a relay working directory WITHOUT starting a
relay: the relay reaches the kernel through `vendor/axona-protocol/src/index.js`;
with the preload, that entry point's `AxonaManager` is the same class object the
switch wrapped (`sameClass: true`). The preload writes whether it attached to
`TWO_ROOTS_FAULT_STATUS` and to stderr, and never stops a process from starting:
in a directory with no kernel it reports `installed: false` and the process runs.

Still not shown: a running relay under the switch. That needs a relay process.

## Review round 2 (Orion 4f8d642b, Aster 5adcfa25), 2026-12-23

Each defect was reproduced or read in source before it was changed, and each has a
test that fails on the old code.

- **Switch.** It wrapped `_route` and `_send`; the kernel's `_send` calls `_route`,
  so one emission was decided twice, and under a delay the outer copy waited behind
  itself and the frame never left. Now `_route` only. Only frames carrying a round id
  are touched, and `topics` in the control file limits it further. The control is
  read again at the moment a delayed frame is due. A frame that arrives with no delay
  while others wait joins the queue behind them. A `release` row records the actual
  wait. `test-fault-switch.mjs`: 12 checks.
- **Rollback.** A record is six unique relays with at least one health url and one
  service command, or it is refused. Each snapshot takes a run id; results and the
  watchdog carry it; disarm refuses another run's result. Nothing is signalled on a
  pid alone: a relay must run `src/index.js` from a recorded or declared directory, a
  probe must carry the run id on its command line, the watchdog is checked the same
  way. A process is seen gone before its replacement starts. A relay of a build under
  test left running fails the restore. The restorer's own relay settings and
  `TWO_ROOTS_*` variables are stripped before a relay is started. `test-rollback.mjs`:
  10 checks.
- **Probes.** The reconciliation compares the witness's message id with the fresh
  reader's and keeps both in each row; a missing, differing or doubled id is its own
  outcome and the run is not clean. Storage is `not-read`, `consistent` or
  `contradicted`; only a clean run with consistent storage is `full`. The service
  check compares live and replayed ids. `test-probe.mjs`: 8 checks.

Usage of the snapshot changed:
`rollback.mjs snapshot <state> --test-cwd <dir> --url <health> --cmd <check> name=pidfile` (six of the last).
Probes must be started with the run id (from `snapshot.json`) as an argument.

## How two roots are made (`test-two-roots-sim.mjs`, 4 checks, sim network only)

`node ops/two-roots-measure/test-two-roots-sim.mjs <kernel worktree>`

Six real peers in two groups of three joined by one link, as the kernel's own
partition fence builds them.

1. The frame switch alone makes NO second root. With every hand-over frame to every
   peer dropped, a write from the far group still reaches the one root. A write is
   not a hand-over frame.
2. A LINK cut makes two roots: the connection between the groups closed and each end
   forgetting the other, then a write in each group. The switch does not do this.
3. With the link back and 200 ms on every hand-over frame between the two roots, the
   round's frames are seen in both directions, each released after at least 200 ms,
   none dropped, and one root remains holding both messages.
4. With the link back and every hand-over frame dropped, two roots stand, and a
   message can still cross: the verify's subscribe is answered with an ordinary sync
   pull, which carries no round id. Seen in every run so far; printed, not asserted.

Not shown anywhere: a link cut on a real relay's WebRTC transport. The sim transport
is not that transport.

## The scorer (`score.mjs`, `test-score.mjs` 7 checks)

`node ops/two-roots-measure/test-score.mjs <kernel worktree>`

Pure functions over relay log lines and fault-switch rows. Each round (topic and round
id) is counted once, whichever relay logged it. Completed rounds and rounds the stall
clock ended are reported side by side; the largest gaps come from completed rounds
only, and a stalled round carries the two sweeps around its end. Zero-root and
several-root intervals come from `root-transition` rows and need the census of who
was root at the start; without it nothing is claimed before the first row. Delay and
erasure are counted apart, per direction and frame type.

Relay log stamps are whole seconds. An interval built on a row without a ms time says
`resMs: 1000`.

## Review round 3 (Aster 79a3dc45), 2026-12-23

- **Reconciliation.** The controller supplies the EXPECTED keys apart from what the
  publisher reports. Zero expected messages is never clean. Exactly once means one
  live echo and one replay per key under one id that no other key carries:
  `duplicated-live`, `id-reused`, `not-attempted` are outcomes. Storage read with
  nothing delivered is `nothing-to-check`. Only `full` may be reported as storage
  verified. `scoreEmptyPhase` scores the empty hand-over on its own: `empty` only when
  the publisher sent nothing, no priming message went out, and both roots were read
  holding nothing; a fact not read makes it `unverified`. `test-probe.mjs`: 10 checks.
- **Rollback.** A run MANIFEST binds each slot and each probe to a pid AND its start
  time (`register <state> <slot> <pid>`, `register-probe <state> <name> <pid>`; the
  restore records what it starts). A process is signalled only when the manifest
  names it and the start time still matches. A relay in an allowed directory that the
  manifest does not name is left alone and fails the restore while it runs. One
  process cannot be two slots. `test-rollback.mjs`: 11 checks.
- **Sim.** Check 3 now writes three 16,000-character messages on the departing side,
  requires two or more applied frames of that round with every gap at least the delay
  set, and compares the set of message ids at the final root with the union of the two
  sets read before the path returned. With hand-over frames erased the caches were
  seen both ways: one root with both messages in some runs, 1 and 1 in others.
- **Times.** `installObservationLog` (set `TWO_ROOTS_OBS_LOG`) writes one row per
  hand-over and root event with the ms time this process saw the kernel log it. It is
  an OBSERVATION time and is labelled so. `judge(interval, threshold)` answers
  `inconclusive` when the interval's resolution spans the threshold.
  `test-score.mjs`: 9 checks.
- **Paired control.** `sync: true` in the control file also shapes the ordinary sync
  pull and its answer for the named topics. Off by default and ignored without
  `topics`. `test-fault-switch.mjs`: 13 checks.

## The link cut (`link-cut.mjs`, `test-link-cut.mjs` 4 checks) — rehearsal step 1

`node ops/two-roots-measure/test-link-cut.mjs <kernel worktree> <relay checkout with node_modules>`

Two kernel mesh managers on REAL peer connections (node-datachannel), in one process,
signalled by direct calls. No bridge. The built-in STUN list is emptied for the test,
so nothing outside the machine is asked anything. While a peer is cut the manager
closes its channel to it, does not dial it, drops its signals unread and sends it
none. Release stops all four and dials nothing.

Shown: baseline connection and a frame each way; the cut at both ends; redial refused
while it holds, also with one end released and dialling; an ASSISTED redial after
release reconnects.

NOT shown: two separate processes; native rediscovery (there is no bridge here to
hand out a peer list); the routing table, which the caller must clear itself; a relay.

## The link cut under full kernel peers (`test-link-cut-peers.mjs`, 4 checks) — rehearsal step 1b

`node ops/two-roots-measure/test-link-cut-peers.mjs <kernel worktree> <relay checkout with node_modules>`

Two full kernel peers on the kernel's WebRTC transport over real peer connections, one
process, no bridge, no ICE server. The peers are BOUND BY HAND; the mesh-auth handshake
is not run.

Shown: one root before the cut; after the cut each kernel removes the other from its own
routing table without being told; a write at each side makes TWO roots (two messages
each, union three); after release and an ASSISTED return (this test redials, rebinds and
runs the root check at once) there is one root holding exactly the union.

NOT shown: two processes; the handshake; native rediscovery or the root check's own
timing; a relay; more than two peers.

## The sync trace (2026-12-24)

`syncTrace: true` in the control file, with `topics`, RECORDS every ordinary sync pull
and answer on those topics (a pass row, why `sync-trace`, the pull with its `sinceHw`,
the answer with its message count) and never drops or delays one.
`test-fault-switch.mjs` is now 14 checks.

The two forms, read in the kernel at `9d9d1a1` (`wireHandlers.js` near 395,
`syncEngine.js` `_syncPullAwait`): a role holder that receives a subscribe pulls from
the subscriber as REPLAY_UP when the subscriber's high water is above its own (no log
row), or as SPLIT_UNION when the subscriber's low water is below its own (logged, once
per peer and low water). Both send a pull-up with no round id; the answer is a replay
with no round id.

CORRECTION to check 4 of the sim test as first written. It counted `split-union-pull`
rows since the START of the scene, so rows logged inside one group before the path
returned were read as crossings. It now counts only rows after the path returns, at
any peer, and traces ordinary sync at all six peers. In 20 runs since: no crossing, no
such row, no traced pull. The crossing seen in four early runs (one root holding both
messages with every hand-over frame dropped) is NOT reproduced and its path is NOT
known.

## Replication between two roots (2026-12-24)

The crossing in the erased hand-over scene is REPLICATION. In 30 sim runs, 6 ended with
one root holding the other's message, and each of the 6 (none of the other 24) carried a
replicate frame from the root that should yield to the other root. It is a named kernel
policy, read at `9d9d1a1`: `syncEngine.js` `UNION_AT_ROOT` ("a REPLICATE arriving at a
node that itself holds the ROOT claim": full union, the receiver keeps its claim), taken
in `wireHandlers.js` `_onReplicate` (1205). The sender's cohort is the K nodes closest
to the topic, so the closer root is a natural member once it can be reached.

The switch records replicate frames on named topics under `syncTrace`, and shapes them
only under their own opt-in `replicate: true`. `test-fault-switch.mjs` is 15 checks.

## Review round 4 (Aster 3d7897e0), 2026-12-24

- **Reconciliation refuses malformed evidence.** A confirmed row needs a counted live
  echo of exactly one: zero or a missing count is `echo-missing`. Two publisher rows for
  one key is `duplicate-row`. An expected key listed twice is named in `malformed` and
  counted once. None is clean or full. `test-probe.mjs`: 11 checks.
- **Switch rows carry the sender.** Every row has `from` and `to`. `fromPeers` scopes
  shaping to named senders, so one ordered pair can be shaped. A row is a route ATTEMPT
  at the sender, not an arrival. `test-fault-switch.mjs`: 16 checks.
- **Sim label.** The trace line printed every non-pull frame as an "answer", replicate
  included. It now prints sender, target and the actual frame type.

## Confinement fixtures (`test-confinement.mjs`, 4 checks), 2026-12-24

`node ops/two-roots-measure/test-confinement.mjs`

A child started under a macOS sandbox profile, tried against two echo endpoints on this
Mac: one on loopback, one on the machine's own interface address. Nothing outside the
machine is contacted and no address is printed.

RESULT: the profile is NOT a loopback pin. In the sandbox language "localhost" means
this host. Under rules that allow only `localhost`, the child reaches loopback, ALSO
reaches this Mac's own non-loopback address over TCP and UDP, and may listen on every
interface. A profile that denies all networking does refuse loopback, so the sandbox is
in force; it separates this machine from other machines and nothing finer.

NOT SHOWN: refusal of an address on another machine. That needs a target outside this
Mac.

## Review round 5 (Aster 6074e2da, 58f760e3; Orion 6ef8a980), 2026-12-24

Both reviewers: no local bridge; the reconnection timing of a real fleet comes from a
separately approved testnet run 0. Local work stays on the in-memory transport.

- **`test-confinement.mjs` is a diagnostic, not a gate** (5 checks). It prints
  `ISOLATION VERDICT: not-isolated` and exports `requireIsolation(verdict)`, which
  throws for anything but exactly `isolated`: failure and unknown alike. Its passing
  says the diagnostic ran, never that a process is confined to loopback. Traffic to or
  from another machine was not tested in either direction.
- **`test-two-roots-sim.mjs`** (5 checks, in-memory six-peer transport).
  Check 4 reads the id set at each root before and after and checks each keeps its own
  write; a sender trace alone does not show arrival. Check 5 is new: after the cut the
  test restores ONE link and does nothing else (no `formedAt`, no `lastVerify`, no call
  to the root check); the kernel's own periodic check finds the closer root, the
  hand-over runs, one root holds exactly the union, and a peer that did not exist until
  then replays every id once. Assisted link restoration is recorded apart from the time
  to one root. Observed: about 7.8 s to one root. An in-process sim's time; it says
  nothing about a fleet finding itself again.

## The run controller (`controller.mjs`)

The order of a measurement and nothing else. It starts no process, opens no socket and
reads no file: every effect goes through a driver the caller hands in.

A run: control written for this run's topic with the sync trace on; preload (the expected
keys are fixed here); LINK cut held for its full time with separation checked; one write
on each side; TWO roots read or the run is `no-split`; release, with `assisted` recorded
when the driver helped the link back; wait for one root up to the budget, where a
TIMEOUT IS A RESULT; control removed; a clean interval; rows scored by `score.mjs`, with
delayed and erased frames on separate lines and replica and ordinary sync frames counted.

`preflight` refuses the sheet unless six relays each report the fault switch AND the
observation log installed, a rollback record with a service check exists, and a watchdog
of THIS run is running. A stop condition is asked at every wait and ends the sheet. A run
is not started when its worst case would pass the wall budget. A run marked `gate` (run 0)
that does not converge ends the sheet.

- `test-controller.mjs`: 7 checks, fake drivers and a fake clock. Every way a run ends.
- `test-controller-sim.mjs <kernel worktree>`: 4 checks. The controller over six real
  kernel peers on the in-memory transport: a check run, a 200 ms delay run, and a run with
  every hand-over frame erased, which ends as a timeout and is still scored. Its link
  restoration is the sim's own act, so every run is marked assisted. In-process times.

## Testnet driver 1: the link cut from a control file (`link-cut-control.mjs`)

READ in the relay and kernel before writing it: `src/relay.js` builds its transport with
`webTransport(...)`, whose `MeshManager` is private to that call
(`vendor/.../transport/web/index.js`). A peer has TWO names at a mesh: the bridge's
connection handle (`c17`), which changes at every bridge reconnect, and its node id hex,
which is the sender name on a relayed signal (`deliverMeshSignal`).

So the control names NODE IDS (`{ "enabled": true, "cutNodes": [...] }`), and the module
wraps `WebRTCTransport.prototype.start` (to reach the mesh) and `.bindPeer` (to apply the
cut again the moment a cut node authenticates under a new handle). Between that dial and
its bind a channel to a cut node can be open; the row for it says `via: bind`. Release
dials nothing. Nothing is cut with no control file.

- `test-link-cut-control.mjs <kernel worktree> <relay checkout>`: 5 checks, two full
  kernel peers on real WebRTC in one process, no bridge, bound by hand.

NOT ANSWERED BY THIS: a third node joined to both groups is a path between them. On
testnet that includes any node that is not one of the six relays. The cut list has to
name every such node at every relay, or the separation check will read one root, and
the run is then `no-split` or `separation-broken`, not a measurement.

## Testnet drivers 2 and 3 (`testnet-drivers.mjs`)

Both read only. Every probe of the outside world is handed in.

- `readRunRows`: the relays' files into the rows `score.mjs` takes. ONE source per relay
  for kernel rows: the observation log when it has rows in the run, else the relay log,
  and the result names which. A missing or unreadable file, a relay with no kernel rows,
  a line that does not parse: each is a named problem and the result is not `complete`.
- `makeStopCheck`: the sheet's stop conditions. A relay is alive only if its manifest pid
  still has the manifest's start time. Bridge health not 200 or unreadable. Load above 60
  for two unbroken minutes. A probe topic with no root past 5 minutes. 60 minutes of
  sheet. David's stop, reported first.
- `betweenRunsCheck`: ten of ten pings to this Mac's own gateway, or the sheet stops.
- `test-testnet-drivers.mjs`: 8 checks on fixture text and fake probes. Five mutants,
  each red in one check.

NOT built: the glue that points these at real relay files and real probes, and the
publisher, reader and root-census drivers for testnet. Nothing here has touched testnet.

## Controller: two corrections found by its own sim test (2026-12-24)

1. **One root is not the end of the round.** The controller removed the control the
   moment one root was read. Removing it discards frames the switch still holds, and on
   a loaded machine the round's last delayed frames were among them: `test-controller-sim`
   check 3 went red four times in a row (one root, round not complete). The fault now
   stays on for `settleMs` after one root; frames discarded at removal are counted
   (`discardedAtRemoval`), and rounds are split into `completedUnderFault` and
   `completedAfterFault` by the time the control was removed.
2. **A re-bind inside the hold makes the run `separation-suspect`.** The transport hands
   frames from a channel with no node binding to their handlers (kernel
   `transport/web/webrtc.js`, `_onMessage`). If the driver reports any link-cut row with
   `via: bind` inside the cut hold, the run is released, nothing is written, nothing is
   scored, and the sheet goes on.

`test-controller.mjs` is 8 checks; `test-controller-sim.mjs` 4, three times after the fix.

## Revision 2 of the controller (Aster 0a370861 RETURN; Orion 580d0167), 2026-12-25

Aster returned `31710b4` with four groups of defects, each read in the source and true.
Her fake-clock cases found in one pass what eight hand-written checks had not, because
those checks walked the paths their author had in mind. So the controller now states its
rules, and its test attacks them with drivers that misbehave at random.

**The rules** (`controller.mjs` header): R1 no effect after a stop, and a stop is asked
before every effect. R2 both controls are gone on every exit: one `finally` clears the
frame control and the link cut, and a release counts only when acknowledged; a failed
clean-up makes the run `cleanup-failed` and ends the sheet. R3 an outcome is not a pass:
`gateOf()` lists fifteen pieces of evidence and a gate needs every one. R4 unknown is
unproven. R5 one root means one root that stays through the settle and the clean
interval.

**What changed for the drivers:** `roots()` returns `{ id, side }`; `linkRelease()`
returns `{ acknowledged, assisted }`; `evidence()` returns rows with `complete` and
`problems`; `suspect()` is asked after the acknowledged release, for the whole cut;
`edgeRestored()` and `expectedRoot()`; `betweenRuns()` is required; the empty run uses
`seatEachSide()` and never the writer; a run marked `readback` ends the sheet after it.
Release to first edge and edge to stable root are separate times. `worstCaseMs()` counts
setup, cut, edge budget, root budget, settle, clean, probes and clean-up.

**Preflight** now needs six DISTINCT relays that are the record's six slots, each with a
live process of the expected build, the fault switch, the observation log, and a link
cut attached to a mesh that has acknowledged its control, plus each health check by name.

- `test-controller-invariants.mjs`: 7 checks. Check 1 runs 3,000 seeded runs with
  throws, stops, unacknowledged releases, failed clean-ups, flapping roots, incomplete
  logs and suspect checks that cannot answer, and checks the five rules on each. Checks
  2 to 7 are the reviewers' named cases as fixed regressions.
- `test-controller.mjs` is RETIRED: its seven cases are covered by checks 2 to 7.
- `test-controller-sim.mjs`: 4 checks, ported. A sim run now FAILS its gate on exactly
  one item, the unassisted return, so a sim result can never open the way to testnet.
  The fresh reader is drawn farther from the topic than the root: a random id closer
  than the root would be the topic's terminal node and take a root of its own.
- `testnet-drivers.mjs`: unparseable observation or relay-log rows fail `complete`;
  the stop check requires health by name and refuses an empty list or an empty manifest.
  `test-testnet-drivers.mjs` 10.
- `rollback.mjs`: the restore removes BOTH control files and reports each.
  `test-rollback.mjs` 11.

All twelve suites: fault-switch 16, probe 11, rollback 11, score 9, two-roots-sim 5,
link-cut 4, link-cut-peers 4, link-cut-control 5, confinement 5, testnet-drivers 10,
controller-invariants 7, controller-sim 4.

NOT built: the glue to real relay files and probes; the testnet publisher, reader and
root-census drivers; a watchdog that clears the link cut on a relay that is still
running (today the restore removes the file and restarts the relays). Nothing here has
touched testnet.

## Controller revision 3 (returned by Aster 51e2b276, c21060d0, 709b3341)

Revision 2 passed its own suites and still let through every case below. Each is now a
regression in `test-controller-r3.mjs`, and `CONTROLLER=<file> node test-controller-r3.mjs`
runs the same cases against another revision.

What changed in `controller.mjs`:

- **Identity is a process.** `preflight` takes the run's `manifest` (`slots[name] = { pid, start }`).
  It needs six different live processes, each with a recorded start, and both status files
  attesting that slot, pid, start, build and run id. A link-cut acknowledgement must carry a
  time and be no older than `maxStatusAgeMs` (60 s). It returns the run id.
- **The first sole sample is the one watched.** It is kept as read and not read again.
- **Two roots are two ids.** One id on both sides is `no-split`.
- **Said, or unknown.** `assisted` must be the boolean `false`. A separation check must give
  the three counts as integers.
- **Both directions on one round.** A frame from root A to root B and one from B to A, both
  on a round that completed under the control.
- **Zero-length watches open no gate.**
- **The bound is enforced.** `worstCaseMs(run)` less the clean-up reserve is a deadline on a
  monotonic clock, read after every driver call. Past it the run is `deadline`. With
  `hard: true` a driver that does not return is abandoned there, and a late answer writes
  nothing. A wait's answer that arrives after its budget has not met the budget.
- **A stop is asked before every driver call and before the run reports.** No stop driver, no run.
- **Real mode is one approved run 0.** `runSheet` defaults to `mode: 'real'`: one run, id `0`,
  marked `gate` and `readback`, with `sheet.approval = { run: '0', runId, by }` matching the
  preflight. More runs need `mode: 'sim'`, and a sim sheet's `clearance` is never ok.
- **A failed last clean-up is the sheet's result:** `cleanup-failed`, clearance refused.
- **The reader is counted.** The gate needs `readerHeldRoot === false`, one root across every
  participant while the reader read and after it left, and the id union read from the winner
  (`unionSource: 'winner'`).

What changed beside it:

- `testnet-drivers.mjs`: `makeStopCheck` takes an optional `ping`, asked inside a run at most
  every `pingEveryMs`. Without it the gateway is checked between runs only. Manifest rows
  need a start time and must name different processes.
- `fault-switch.mjs`, `link-cut-control.mjs`: each preload stamps its status with
  `TWO_ROOTS_SLOT`, `TWO_ROOTS_RUN_ID`, `TWO_ROOTS_BUILD` and its own `ps` start time. The
  link cut rewrites its status at every control read with `controlAck`, `ackAt`, `meshes`.

Two things seen on the in-memory kernel (`7c0c3fc`) while doing this. Neither is fixed here.

- **A first replay can take 15 s.** A fresh reader at rank 7 of 7, holding no root, with one
  root standing, read 0 of 4 ids at 2.5 s in 2 runs of 13 and all 4 at 15.0 s in the run that
  was timed. Both tests now time the replay against a 30 s budget and print it.
- **A reader that can serve takes the topic.** At rank 2 it held a root beside the winner
  while replaying 4 of 4 (9 runs of 9 that drew rank 2). At rank 3, in the one run drawn, the root moved to
  the reader and none of the six held a root after it left. The default reader is therefore
  rank 7 with the kernel's own `neverRoot`. Whether a testnet reader can be built that way
  is NOT established.

Still not built: the glue from these drivers to the six real relay files; the testnet
publisher, reader and root-census drivers; a watchdog that releases a link cut on a running
relay. `hard: true` bounds a driver that hangs. It does not bound a controller process that
is itself stopped, which stays the watchdog's job.

## Controller revision 4 (returned by Aster 5018f8ce, 2c0a75c2, 3ae86bc7), 2026-12-26

Revision 3 was returned again, scoped: do not move to testnet. Eight cases, and one request
(the roster). Each was reproduced first against the controller at 53d6948 with one scratch
file, and all eight reproduced. Each is now a check in `test-controller-r4.mjs`.

| Case | What revision 3 did | What revision 4 does |
|---|---|---|
| A `linkCut` abandoned at the deadline, that cuts 180 ms later | Reported its clean-up done; the link was cut again after the hand-back | The clean-up waits for an abandoned WRITE inside half its reserve. One still running at the end makes the run `cleanup-failed` and names it |
| The same, for a driver that can be told | No signal reached a driver | Every effect is handed a token. `tok.live()` is false from the moment the clean-up begins. A driver asks it immediately before it writes |
| `clearControl` answering `{acknowledged:false}` | Cleared the sheet with the frame fault on | A removal is done only when acknowledged, in the run, in its clean-up and in the sheet's last clean-up |
| Preflight, a link cut whose control file is missing | Passed (`controlMtime -1`), and passed `cutNodes 3` | Needs each link cut to report a control it PARSED: disabled, zero nodes, of this run, at the named path and digest, with this preflight's challenge |
| `betweenRuns` throws | The throw left `runSheet` with no report | Bounded at 30 s; a throw or a late answer stops the sheet with a report |
| A final release that takes 1,200 s | Clearance kept (1,274 s against 802 s) | One deadline for both clean-up calls, read on the clock; and a bound on the whole sheet |
| A call that blocks | Only the run's bound limited it | A limit per call (`callMs`, 60 s in run 0). Real mode abandons whatever the caller passed for `hard` |
| The two-way test | Rows matched with no regard to time | Rows count from the acknowledged release to the control removal; the round's offer and completion must both fall there; a short node id must fit ONE relay of the roster and a short round id ONE round |
| The reader | Any reader that said the right booleans | The run STATES its reader and its replay limit; the gate needs that reader, the replay time inside the limit, one winner from the reader's join to its exit, full ids and role evidence |
| The approval | Bound to a run id | Bound to the digest of `RUN0` and `SHEET0` with the build and the six slots. Any other value in the sheet is refused before a driver is called |
| The expected ids | The preload plus whatever the writer returned | A roster the writer hands back, side by side, distinct, in the number the run states |
| The roster | Preflight accepted 10 hex and returned nothing | Preflight returns six full ids with sides. A root that is not a member on its own side ends the run as `foreign-root` |

`RUN0` is run 0 of the sheet: 30 messages, a 60 s cut, no frame fault, 60 / 600 / 300 / 30 /
30 / 60 / 30 s, a rank-7 reader that does not serve, in the topic's region, on a full mesh,
with 30 s to replay. NEW figures the sheet has not carried and v0.7 must: 60 s per call, a
5 s separation check, a 500 ms poll, 30 s for the check between runs.

A READ that is abandoned (the evidence, the roots) is listed in `cleanup.abandoned` and does
not fail the clean-up: it writes nothing. The reconciliation counts as a write, because a
reader node joins.

WHAT THIS DOES NOT DO. The token is a request. A driver that does not ask it still writes
late, and the controller says `cleanup-failed` and cannot do more: that is the watchdog's.
The node ids of the roster are read from the six processes at preflight and are not in the
approval's digest; the slots and their sides are.

`link-cut-control.mjs` now reports `control: { read, enabled, cutNodes, mtime, runId,
challenge, path, digest }` at every read. CHANGED BEHAVIOUR: an enabled list with one
malformed entry used to cut the well-formed ones. It now reads `invalid` and cuts nothing.

- `test-controller-r4.mjs`: 15 checks. `test-link-cut-read.mjs`: 6 checks, no kernel.
- The older suites were moved to the new interface (`test-world.mjs` carries full 66-hex
  ids, a roster, timed rows, an acknowledged removal and the reader's fields). The sim's
  gate is now shut on three items, each a thing the sim is not: assisted, a reader with two
  links of six, ids compared by key.
- Mutants: 23 of the controller and 3 of the link-cut read, each caught by a named check.
  Two survived the first pass (the round's offer outside the window; a short id fitting two
  relays) and each got a case.
- `test-controller-invariants.mjs` takes a seed COUNT as its first argument, not a path.

## Controller revision 5 (returned by Aster cb76b734, 52d427f6; cleared by Orion f2738d55), 2026-12-26

Revision 4 was returned before any live trial. Every case reproduced here against
`59e9506` first, and each is a check in `test-controller-r5.mjs` (8 checks).

| Case | Revision 4 did | Revision 5 does |
|---|---|---|
| A link cut that asked its token, then landed after the release disabled the cut | `deadline`, clean-up ok, link still cut | A writer still running at the drain cutoff is latched. When it settles, both disables are asked and acknowledged AGAIN. If it never settles, `cleanup-failed` |
| The sheet's run changed during the check between runs | Ran a 1 ms cut with a 15% drop and cleared | Real mode executes `RUN0`, `SHEET0` and a frozen copy of the roster. The caller's objects are not read after the comparison |
| A control missing or invalid during the hold | Not asked | `controlCheck` is asked at every poll of the hold. Not ok ends the run as `control-lost`. Real mode refuses a sheet with no such driver |
| Long gaps between stop checks | Not measured | The longest gap is measured; the gate needs it inside `stopGapMs` (70 s in run 0) |
| Frame rows anywhere in the window | Counted, also when marked another run or with a one-character round id | A row must carry this run's id, a round id of 8 hex or more that the run's `corrMap` resolves to ONE round, and a time inside that round's offer-to-completion span, give or take `clockSlackMs` (250 ms in run 0) |
| A sole winner on the wrong side; a stranger's root after the release | Passed | EVERY root snapshot is checked against the six. `foreign-root` |
| A linkCut that answers "not applied" | The hold started | `cut-unverified`, before the hold |

The sheet's last clean-up is recovery. A run whose own clean-up was not clean is not made
clean by it, and clearance says so.

NEW in `RUN0`: `stopGapMs` 70 s, `clockSlackMs` 250 ms. Both are proposals.

NEW driver contract: `linkCut` answers `{acknowledged:true}`; `controlCheck()` answers
`{ok:true}`; `evidence()` returns `corrMap` (full round id to the 8-hex form both logs
write) and rows that carry `runId`. No real driver exists yet for any of them.

NOT DONE: a run-scoped log STREAM is not enforced by the controller, only the row's run id.
No order is asked between a frame and the first edge, on Aster's word: the edge is seen by a
poll. A sim may redraw its sides per topic; real mode freezes them.

Mutants: 13 of the new rules. Two survived a first pass (a one-character round id that the
map does name; the clearance line for the run's own clean-up) and each got a case.

## Testnet piece (a), first half: the run's files and the link drivers (`run-files.mjs`), 2026-12-26

Local only. Nothing here starts, stops or signals a process, and every touch of the disk
is handed in. The file contract is the header of `run-files.mjs`: one run directory, a
manifest (pid, start, side per slot, NEVER a node id), two link-control files, one
frame-control file, and per slot two status files and three logs. `relayEnv` gives the
environment names one relay is started with.

FOUND WHILE WRITING IT: the cut cannot be one file. A relay cuts every node id its control
names and knows nothing of sides, so one shared list would cut each side from itself. The
cut is ONE FILE PER SIDE: side A's relays read a file naming side B's three ids, and the
reverse. Preflight now takes a link control per relay for that reason.

An acknowledgement is six status files, each saying its relay read ITS side's control as
written (digest, path, valid, enabled, count, run id) at or after the write. Five is not
six. A cut asked with a token that is no longer live writes neither file.

- `test-run-files.mjs`: 6 checks on a real temp directory, with six real
  `createLinkCutControl` readers standing in for the relays, and the controller's own
  `preflight` run over the status files they write.

NOT YET: the frame-control half. `fault-switch.mjs` writes its status once, at install, and
does not report what it read afterwards, so a removal cannot be acknowledged from a file
today. It needs the change the link cut got in revision 4.

## Controller revision 6 (returned by Aster 792e74b8, f3766708, f14ff35a), 2026-12-26

Revision 5 was returned on the evidence rows, the stop gap, a root with no side, and the
controls after the hold. Every check of `test-controller-r6.mjs` (7) was red against
`af24406` before the controller changed.

| Case | Revision 5 did | Revision 6 does |
|---|---|---|
| A stale offer or completion row of another run | Stretched the round's span; frames outside the real round counted and the run cleared | BOTH streams are bound to this run, a roster relay and the topic BEFORE scoring. A row that is not, is not read |
| Two offers, or two completions, of one round | The earliest and the latest were taken | One of each makes a span. Two of either makes none |
| A relay whose rows came from its whole-second log | Could open a 250 ms item | `evidence().sources` must say `obs` for all six |
| A short round id | Resolved through a map the driver supplied, short to short included | The driver supplies the FULL ids (`fullRounds`, 32 hex, a dated id with its suffix). The 8-hex form is derived here. One full id must begin with the short one |
| Stop gap | Measured from the END of one check to the start of the next: 80 s read as 40 | From one request to the next, the check's own time included |
| A root that states no side | Passed when it was also not in the roster | A root needs a roster member AND a stated side that matches |
| The controls after the hold | Not asked | Asked before the release and at every poll until the frame control is removed |

The six-peer sim captures no full round id, and says so: its gate is now shut on four items.
Where the full id is captured on a real relay is NOT built: both logs write 8 hex today
(Aster's reading of `mergeMachine.js` 91, 590, 618, 1428; not read here).

Mutants: 12 of the new rules, one survivor on the first pass (no control check in the edge
wait: the next wait caught the loss two seconds late), given a case.

## Controller revision 7 and the frame half of piece (a) (Aster 9baa716f, f05419f2; Orion 91f694db), 2026-12-26

Revision 6 was returned on what a frame row proves. Each check of `test-controller-r7.mjs`
(5) was red before the code changed.

| Case | Revision 6 did | Revision 7 does |
|---|---|---|
| A row with no relay, or from "unknown" | Read it | With a roster, a row of either stream must name one of the six |
| A frame row from another relay's file | Counted | A handed-over frame counts only from its SENDER's own file |
| A pass or a release | Counted as sent. The switch logs it BEFORE the send | Counts only with an OUTCOME row of the same relay and emission that says `consumed` |
| A row of a type that is not a hand-over | Counted | Hand-over types only |
| A delay with no end; a release with no delay | Cleared, though the counts did not account | One end per delayed emission, by emission id. Any other shape shuts the item |
| A malformed entry beside the full round ids | Filtered away quietly | The list is not used at all |

Gate item 8 now says what is measured: handed to the route and reported taken. It does not
say arrived. The round completing is the evidence for that.

`fault-switch.mjs`: every decision carries an emission id (`eid`), the run and the slot,
through the queue onto its release or discard; an `outcome` row is written when the send
settles (`consumed`, `not-consumed`, `transport-error`, `no-verdict`, `rejected`,
`threw`); `corrFull` is the round id before it is cut to 8 hex (placed here on Orion's
word; the kernel is untouched); the switch reports what it read at every control change.
`rows()` returns decisions; `allRows()` and the log file carry outcomes too.

`run-files.mjs`: `setControl` and `clearControl`, acknowledged by six. The removal is a
DISABLED write, so a relay can report reading that exact text. `readFullRounds` collects
the full round ids of a topic from the six fault logs.

Mutants: 8 of the revision 7 rules, all caught on the first pass.
- `test-controller-r7.mjs` 5, `test-run-files.mjs` 8. All suites: 19, 167 checks.

## The evidence reader (`run-files.mjs` `readEvidence`)

What reads the six relays' files into the controller's `evidence()`. Run sheet v0.10 named it as not built.

`readEvidence(L, io, { runId, topicPrefix, from, to })` reads the manifest and, per slot, the observation log, the frame log
and the link log. It returns `{ rows, faultRows, linkRows, fullRounds, sources, complete, problems }`.

- WHO a row is from is the FILE it was read out of. `relay` is the file's slot. A row that names another slot is not read.
- WHICH RUN a row is of is what the row says of itself. The reader lends no row a run id. A row that names no run, or
  another run, is not read. For that the writers changed: observation rows and link rows now carry `runId` and `relay`
  when the process was started with `TWO_ROOTS_RUN_ID` and `TWO_ROOTS_SLOT` (frame rows already did).
- `sources[slot]` is `obs` only when that slot's observation log gave a row of this run. Else `none`, and a problem.
- `fullRounds` comes from the frame rows that were read, of this topic. One malformed id and the list is returned empty.
- A missing file, a line that does not parse, a row that is not a row, a manifest that is missing, of another run, or of
  other slots: each is a named problem. `complete` is true only with none.

NOT covered: the relay's own text log is not read, so a relay with no observation rows has no fall-back source here
(`testnet-drivers.mjs` `readRunRows` has one, at whole seconds, and the controller's 250 ms slack refuses it anyway). The
frame rows in `test-evidence-reader.mjs` are written in the documented shape; the observation and link rows there come
from the real writers. The reader has been run on no file a relay wrote.

`test-evidence-reader.mjs`: 10 checks. 22 mutants of the reader and the two writers: 21 caught. The survivor spreads the
row over the slot (`{ relay: slot, ...r }`); the guard before it has already refused any row naming another slot, so
no input tells the two apart. One mutant first scored as surviving had a syntax error and never ran: the scoring now
counts a suite that prints no result line as broken, not as green.

## The root census (`testnet-drivers.mjs` `makeCensus`)

The controller's `roots`, `separated` and `edgeRestored`, read from the six relays' own dumps. Read only; `dump(name)` is
handed in. Every answer needs all six dumps: one that cannot be read, lacks its peer list or role list, or names another
node id than the roster's makes the answer unknown, and unknown is THROWN. It is never returned as "no root" or
"separated". `separated` is true only with no listing across the two sides, a one-sided listing included. `edgeRestored`
needs one pair listed by both ends. `counts()` gives what the last read counted.

NOT built: `expectedRoot` (the sheet's item 13 does not say how the expected root is computed), and whatever fetches a
real relay's dump. `test-census.mjs`: 6 checks on fakes. 18 mutants, 18 caught, after one case was added for a listing
unreturned from side A.

## The two drivers that write (`write-drivers.mjs` `makeWriters`)

The controller's `writeEachSide` and `seatEachSide`, built on a `publish` and a `seat` handed in for each side, each local
to its group. `tok.live()` is asked before EVERY write and every seat; once it says no, nothing more is sent. One write is
in flight at a time (A1 B1 A2 B2 ...) and the driver's promise stays open until its last write has settled. A key is a
write that was CONFIRMED with a full 64-hex id. A write that is not confirmed, has no full id, repeats an id, or throws,
is thrown with its side and number: it may have landed, so it is never dropped from the list in silence. The run must say
`writesPerSide`; the driver guesses no count. A body names the run, the side and the write's number, and no node id.

NOT built: the real `publish` and `seat` of each group (a client local to that group's bridge), and so nothing here has
written to any mesh. `test-write-drivers.mjs`: 6 checks on fakes. 21 mutants, 21 caught; a 22nd was malformed and never
ran, and is not counted.

## Revision 8 (Aster 2cb5cf19, 1f121db7)

Three rules, each written after its case was seen to fail. `test-controller-r8.mjs`: 9 checks.

**R21, the counts.** `RUN0` states `preload: 28` and `writesPerSide: 1`; with `expectedMessages: 30` they add up. A run whose
counts do not add up is not started. After the writes the preload's key count and each side's count are checked against
the run (`rep.countProblems`). `writesPerSide` may be one number or `{ A, B }`. The drivers are handed the run with the
frozen preflight's `runId`. Seen red: the real write drivers under frozen `RUN0` stopped before the first write.

**R22, one lifecycle per emission.** The rows of one (relay, eid), in their file's order (`seq` from `readEvidence`), are
one of: pass; delay then release; delay then discard; drop; a delay still waiting. Its decisions agree on type, endpoints
and round. At most one outcome, after its send, of its type. A hand-over send carries the full round id, well formed,
whose first 8 hex is its short id. One lifecycle problem anywhere shuts item 8. Seen red: four contradictions each
cleared (a full id that was another round's, a transport error beside consumed, an outcome of another type, a release
before its delay).

**R23, the expected root.** `expected-root.mjs` restates the kernel's `RootClaim.claimWins` with no kernel import.
`test-expected-root.mjs` runs it beside the kernel's own function on 6,000 random pairs: region first when region roles
are on and the two differ; then the higher of two positive unequal epochs; else the lesser XOR distance to the full topic
id. The controller freezes the two claims under the cut and predicts ONCE, before the release. A missing epoch, topic id
or region-roles setting is unproven. An epoch-0 claim is answered by distance and marked unversioned: it opens nothing.
`rep.claimChanged` says, apart, that the survivor's epoch moved after the freeze. The census carries each root's epoch,
absent when the role row states none. `d.expectedRoot` is no longer asked; `d.regionRoles` and `topic.full` are.

NOT built: what reads a real relay's region-roles setting and its role epoch (the census takes a dump handed in).
The prediction is of the two roots read under the cut; a third claimant appearing after the release is outside it.

Mutants, 38 over the three rules: 36 caught. Two survive and change no outcome: without the "states no preload" refusal
the same run is refused by the sum; and my mutant of "an outcome needs a send" compared against a missing place, which is
false either way. An older check (r5 check 4) caught my first form of the round-id rule, "the full id begins with the
short one", which let a 1-character short id through.

## The reader's reconciliation (`reader-driver.mjs` `makeReconcile`)

The controller's `reconcile(run, expected, tok)`, built on a reader, a census and a winner's store that are handed in.
The join is a write: the token is asked immediately before it. A reader that joined ALWAYS leaves, and the driver's
promise stays open until it has; a reader that will not leave is thrown, with no result beside it. The replay is timed
against the run's `replayBudgetMs`, the roots are counted at every poll for at least 2.5 s, and they are read again
0.5 s after the reader left. The union is read from the winner itself: exactly the expected ids, each once.

What is not known is not filled in. A fact the reader does not report is null. A census that cannot answer during the
replay makes the root count null, not 1. A store that was not read gives `unionSource: 'not-read'`. `fullIds` is true
only when every expected id and every received id is 64 hex.

NOT built: the real reader (a node at rank 7 that refuses a root, in the region, on a full mesh), what measures those
four facts on a real mesh, and what reads the winner's stored ids. TWO NUMBERS ARE THE SIM'S, NOT THE SHEET'S: the 2.5 s
least watch and the 0.5 s wait after the reader leaves come from `test-controller-sim.mjs`. The sheet states neither.

`test-reader-driver.mjs`: 7 checks on fakes with a manual clock. 31 mutants, 31 caught, after one check was tightened (a
dead token must leave the reader not even described) and one mutant that changed nothing was rewritten.

## The release watchdog (`release-watchdog.mjs`)

A process of its own that puts both controls back to DISABLED when the controller no longer can: the deadline has passed,
or the controller's heartbeat file (`controller-heartbeat.json`, `{ runId, at }`) is older than the limit it was given, or
was never written by then. It restarts nothing and signals nothing. It writes the link control of side A, of side B and
the frame control, each disabled; a running relay reads its control and releases its own cut. It asks until six of six
report reading the text IT wrote (by digest: an older "disabled" does not count) or its give-up time passes, and writes
`watchdog-release.json`. A manifest that is missing or of another run does not stop the write; it is reported.
A disarm file is obeyed only when all three controls already read disabled, and a control that is gone or does not parse
is not disabled.

NOT built, and NOT started against anything: nothing writes the controller's heartbeat yet (the glue must, at least as
often as the stop check); `preflight` still accepts the restart watchdog of `rollback.mjs` and does not ask for this one.
THREE NUMBERS ARE GIVEN TO IT AND THE SHEET STATES NONE: the deadline, the heartbeat limit, the give-up time. The sheet's
45 minutes is the restart watchdog's.

`test-release-watchdog.mjs`: 7 checks, six real control readers and six real frame switches on a temp directory, a manual
clock. 24 mutants: 20 caught by a failing check, 3 by the suite crashing or not ending inside 60 s (the deadline ignored,
never giving up, the report not written), 1 survived and was closed with check 4b.

## Revision 9 (Aster 05f4bcea)

Three rules, each written after its case was seen to fail on `d0c89ba`. `test-controller-r9.mjs`: 3 checks.

**R24, trace rows.** The frame switch's two sync-trace log sites wrote neither `runId` nor `relay`, so `readEvidence`
refused any run that had one ordinary pull, answer or replication beside its round. Both sites now stamp both and mark
the row `trace: true`. The controller holds three classes of frame row: a decision, its outcome, and passive trace. Trace
is counted on its own (`rep.traceFrames`) and is never a hand-over frame. Check A1 sends frames through the REAL switch
into six log files and reads them back with `readEvidence`: the round alone, each trace type beside it, and all three.

**R25, one topic id.** What `d.topic` returns is validated once and copied before any control is written: a 12-hex prefix
and the full 66-hex id that BEGINS with it. A full id of another topic, a short one, or none, ends the run as an error
with nothing written. Seen red: a full id of another topic, with the real prefix kept, moved the prediction and cleared.

**R26, the claim watch.** Once the two claims are frozen, every reading of the roots is compared with them. An epoch that
differs latches `rep.claimChanged`; a frozen claimant read with no epoch latches `rep.claimUnknown`. Neither is cleared.
Seen red: an epoch that moved after the first single-root reading was not flagged.

Mutants, 13 over the three rules: 13 caught. The fake world can now run on a whole other topic (`topicPrefix`), which the
revision 8 case "an unversioned pair whose distance fallback names the survivor" needed once a mismatched full id was
refused.

## The reader, revision 2, and the controller's side of it (Aster f2f17427)

Each case was seen to fail first: checks 8, 9 and 10 of `test-reader-driver.mjs` on the first driver, and
`test-controller-r10.mjs` on `5d02bec`.

**The winner is sampled by a loop of its own.** It starts at the join and stops when the reader has left, and it does not
wait for the subscribe or for the read of the winner's store. `reconcile` takes a fourth argument, `{ survivor }`: the full
id of the root the controller predicted and read as sole. `winnerSteady` is true only when EVERY sample, from the join to
5 s after the departure, named that one node; false on one sample of another or of no single root; null when it was told
no survivor or a sample could not be read. Seen red: B at the join, A alone for a second, B at the exit cleared.

**The replay time is stamped in the delivery callback.** It is the monotonic time of the last required first delivery,
less the time the subscribe was called. Seen red: a slow census let an id that arrived at 30,050 ms be reported at
29,950; thirty ids delivered at once were reported at 30,001 because the subscribe call resolved late. The score is taken
after the reader has left: a duplicate during the leave is counted, a delivery after it is not this reader's.

**Every join attempt is torn down.** A join that throws is followed by a leave. Two failures are reported as two, and
the error carries `readerLeft`.

**R27, in the controller.** It hands the survivor to the reconciliation; item 19 needs `winnerSteady === true`; and the
reader's departure is part of the clean-up: a reconciliation that was entered and threw without `readerLeft: true`,
returned with the reader still joined, or never settled, is `cleanup-failed`.

TRIAL VALUES (Orion 7746a08b, Aster f2f17427), not yet in the sheet: the watch goes on 5 s after the last required first
delivery, the roots are read repeatedly for 5 s after the departure. NOT built: the controller computing the reader's rank
from seven full ids, and the reciprocal check of the reader's links from seven live observations; the reader's four facts
still come from its own `describe`.

Mutants, 21 over the driver and R27: 21 caught, after five cases were added for four survivors of the first pass.

## The release watchdog, revision 2 (Aster ea170ced)

Each case was seen to fail first on the first watchdog: checks 7, 8, 8b and 9 of `test-release-watchdog.mjs`.

**A disarm needs the relays' word.** Three files that say disabled are not a release. The disarm is obeyed only when the
three files read disabled AND every slot of the manifest has acknowledged those very files, bound as below. Seen red: the
files rewritten disabled with no relay having read them disarmed the watchdog while six relays still reported the cut.

**The latch.** Before any control the watchdog writes `watchdog-released.json`. From then on `run-files.mjs` `linkCut`
and `setControl` refuse: the run's drivers write no enabled control again. A write that still lands is found: the final
check reads the three files and the acknowledgements together, and a file that is no longer the watchdog's text is
written again (`report.rewrites`). Seen red: a late enabled write for side A, after six acknowledgements, left the report
ok, six of six, with the cut back on disk.

**An acknowledgement is bound.** It counts only for a slot of the manifest, from a status naming that slot, this run, the
manifest's build, that slot's pid and start, read at or after the write, of the digest written, read valid and disabled.
The slots are the manifest's six whatever list the watchdog was handed. With no manifest of this run every disable is
still written and no acknowledgement is counted. Seen red: five handed slots reported ok five of five; a status of
another slot and run with the right digest counted.

**Time.** Its own monotonic clock (`io.mono`). The heartbeat is fresh while its content CHANGES; one stamped in the
future is not one; the limit is reached at an age equal to it. The deadline is the wall time it is given (the
controller's start plus the run's expiry), turned into monotonic time once at arming. It looks at least once a second.
Its report says `closesMeasurement: true`.

TRIAL VALUES (Aster ea170ced; Orion gave T + 35 min for the deadline), not yet in the sheet and not defaults in the code:
expiry at the controller's start + 1,140 s, 30 s for the verified release, heartbeat age 90 s, a beat every 10 s.
NOT built: nothing writes the heartbeat; the controller does not yet read the latch or the watchdog's report, so a
watchdog's intervention does not yet close the measurement in the controller's own report; `preflight` still asks for
the restart watchdog of `rollback.mjs` only. NOT started against anything.

`test-release-watchdog.mjs`: 14 checks. Mutants, 25: 23 caught (one by the suite not ending). Two change no outcome: a
file read enabled cannot be acknowledged as disabled, so the separate file check in the disarm is a second guard; and a
wrong file is rewritten in the pass that finds it, after which its acknowledgement is lacking. The first pass of mutants
caught 14: the suite could not tell one binding rule from another until check 11 spoiled them one at a time.

## R28: the controller reads the release latch

A release by the watchdog CLOSES the measurement in the controller's own report. `d.released(run)` (optional; over the
run's files it is `makeDrivers(...).released()`, which reads `watchdog-released.json`) is asked with every look at the
controls, at every poll of the cut hold, and once more after the clean-up. Released: the run ends as `watchdog-released`
with the watchdog's reason, the earlier outcome kept as `priorOutcome`, its gate shut, and nothing further is called: no
write, no reader. A latch that cannot be read at the last look closes the measurement too. Seen red on `22e342a`: the
latch was never asked. `test-controller-r11.mjs`: 3 checks. 8 mutants, 8 caught after check C was added for one survivor
(a release seen in the middle of a run must stop it there, not only be found at the end).

THE GLUE'S HEARTBEAT DUTY, not built: whatever runs the controller on the six real relays rewrites
`controller-heartbeat.json` as `{ runId, at, n }`, with `n` rising, at least every 10 s while the controller makes
progress. The watchdog reads a change of content, not the stamp. A controller with no latch driver is not refused: in a
gated run that should become a preflight requirement, with the watchdog itself.

## The cold-connection capture (`cold-connect.mjs`, `cold-connect-run.mjs`)

A PRECONDITION of a run, never a step of it (Orion 93b02522, Aster 6a11f8ef). `captureAttempt` times ONE first connection
on a monotonic clock from the dial: connected at each end, the data channel open at each end, one tagged round trip each
way. Its verdict tells `no-open` from `open-zero-delivery`, `tag-mismatch` and `send-threw`, and keeps every time it has.
`captureSeries` keeps the first attempt's record; a retry that works never makes a failed first attempt pass.
`test-cold-connect.mjs`: 5 checks on fakes with a scheduler clock. Mutants NOT yet run.

`cold-connect-run.mjs` is RUN BY HAND, never by the suite: a fresh node process per attempt, two kernel `MeshManager`s
on real `RTCPeerConnection` (node-datachannel), signalled by direct calls, no bridge, no ICE server, host candidates
only. It touches no relay. One JSON line per attempt: the capture, the wall time, the 1-minute load, the ORDER of the
mesh's log event names (no event contents: those can hold addresses).

WHAT IT MEASURED ON THIS MAC, 2026-12-27 07:09Z to 07:14Z, kernel worktree at `7c0c3fc`, 1,803 attempts:
22 never opened, 1 in 82. All 22 are `no-open` with NO connection reported at either end. 9 of 903 with the peers as
they are, 13 of 900 with the link cut installed and cutting nothing: the link cut does not cause it. 8 of the 22 had a
10 s window and 14 a 3 s one; none opened. The passes opened both ends in 14.4 to 76.9 ms, median 17 ms. The 1-minute
load was 6.4 to 11.1 at the failures and 6.4 to 11.9 at the passes. All 22 share one order of events: after the
first remote candidate and its own first local candidate, no further ICE state, no `dc-open`. A pass goes on to two
more ICE states, `pc-state`, `dc-open`.

WHAT THAT DOES AND DOES NOT SHOW. It accounts for the four real-WebRTC test failures of the night as one thing: a first
(or new) connection of two peers set up this way does not complete about once in 82 tries, and does not recover inside
10 s. It does NOT show where the fault is: the kernel's negotiation (every attempt, pass or fail, logs `attempt-replaced`
and `teardown` at the accepting end, because the harness calls `onPeerList` at one end and `onPeerJoined` at the other),
node-datachannel, or this harness's direct signalling. It says nothing of a connection made through a bridge, of
browsers, or of production, where a retry exists. It does not explain the in-memory sim's one `no-split`.

### The cold-connection capture, cut four ways (07:35Z to 07:50Z, 2026-12-27)

The runner takes a mode, words joined by `+`: `plain`, `link-cut`, `one-side` (only end a dials; b is not told of a, so
no attempt is replaced), `sync` (a signal is handed over at once, not in a microtask). 1,800 attempts each, 3 s window,
fresh process per attempt, file `ops/testnet-standing-20261220/cold-connect-20261227-0737Z-modes.jsonl` in the workspace:

| mode | attempts | never opened | `attempt-replaced` logged |
|---|---|---|---|
| plain | 1,800 | 18 | in all 1,800 |
| one-side | 1,800 | 21 | in none |
| sync | 1,800 | 18 | in all 1,800 |
| one-side+sync | 1,800 | 25 | in none |

Every failure is `no-open`. With the earlier 1,803 that is 104 of 9,003, 1 in 87. The rate does not move with the
replaced attempt or with how the signal is handed over, so neither is the cause. In every failure each end has logged
the other's first candidate and its own, logs no `flush-ice-failed`, and then logs no further ICE state.

READ in the kernel (`src/transport/web/mesh.js` at `7c0c3fc`), not changed: a candidate that arrives before the remote
description is queued and flushed after it; one that arrives later is added directly. What is left is below that: the
ICE connectivity checks of node-datachannel on this machine's host candidates, or something in how the kernel feeds them
that these event names do not show. That is where the capture stops. It does not say which.

### The bare capture: no kernel (07:52Z to 08:03Z, 2026-12-27)

`bare-connect-run.mjs` makes the same attempt with two `RTCPeerConnection` objects of node-datachannel's polyfill and
NO Axona code: offer, answer, each candidate handed over in a microtask, a candidate that arrives early queued until the
remote description is set. It records each candidate as type/protocol/kind of address and never an address.

5,400 attempts, 3 s window, fresh process per attempt: **61 never opened**, 1 in 89, all `no-open`. With the kernel the
figure was 104 of 9,003, 1 in 87. The kernel is not the cause.

In every attempt, pass or fail, each end gathered ONE candidate, `host/udp/private` (this Mac's LAN address; no
loopback candidate is offered), added the other's one candidate with no error, and finished gathering. In 60 of the 61
failures both ends stop at `pc:connecting > ice:checking` and are still `checking` 3 s later. A pass reaches
`ice:connected` in 11 to 76 ms. The other failure reached `ice:connected` at both ends and one end then closed.

What this does NOT separate: the library (libdatachannel and its ICE agent, as node-datachannel packages it) from this
machine (a UDP check from the wifi address to itself). It was measured on one Mac, on wifi, at 1-minute load 6.5 to 12.8.

The same bare capture with a 30 s window (08:04Z to 08:18Z, 1,800 attempts, file `bare-connect-20261227-0807Z-30s.jsonl`):
23 never opened. Every one of the 1,777 passes opened inside 75 ms; none opened between 75 ms and 30 s. A stuck check
does not recover by waiting, and after 30 s the stuck ends still report `checking`, not `failed`. A first connection on
this machine either opens at once or needs a new attempt.

### The census on the frozen topic, and the mesh before the cut

`makeCensus({ roster, topic: { prefix, full }, dump })` now takes the controller's ONE frozen topic: a 12-hex prefix and
the 66-hex full id that begins with it. A role row is of the topic when what it writes of the topic, 12 hex or more, is
the beginning of the full id. Before, a row matched on 12 hex, and a root of another topic sharing them was counted
(red first: `test-census.mjs` check 8). `baselineMesh()` answers precondition 10 of the run sheet: every pair across the
two groups, by slot, listed by both ends, by one, or by neither; complete only at nine of nine. NOT built: the
controller asking for it at preflight, and what fetches a real relay's dump.

### R29: the mesh before the cut

The controller asks `d.baselineMesh(run)` after the topic is frozen and BEFORE the first control is written. It counts
for itself: the pairs must be the roster's (three by three is nine), every one listed from both ends, and the answer must
say complete. Anything else, a census that throws as unknown included, ends the run as `no-mesh` with the pairs named by
slot, and nothing is written, preloaded or cut. Real mode refuses a sheet with no such driver. Red first:
`test-controller-r12.mjs` against `282fb96`, where a mesh of 7 pairs of 9 converged and cleared. 12 mutants: 11 caught,
and one of mine that only asks a second time and changes no outcome.

### R30: the reader's rank is computed

In a gated run the controller no longer takes the reader's rank on the reader's word. The reconciliation reports the
reader's own full id (`readerId`, from the reader's `describe().id`). The controller orders seven distinct 66-hex ids,
the six of the frozen roster and the reader's, by unsigned XOR distance to the frozen full topic. Rank 1 is the nearest.
The computed rank must be the run's and must be what the reader reports. No id, a short one, or a relay's own id gives no
rank and shuts the reader item. Red first: `test-controller-r13.mjs` against `f03e3af`, where a reader one bit from the
topic that said "rank 7" cleared. 10 mutants, all caught after one case was added. NOT built: serving, region and mesh
read from the reader's own dump and checked against seven role dumps.

### The controller's heartbeat

`controller-heartbeat.mjs`: `makeHeartbeat({ L, runId, write, now, everyMs })`. `beat()` writes `{ runId, at, n }` to the
path the release watchdog reads, n rising from 1; a write that fails is reported and its number is not used again;
`due()` is true at 10 s; after `stop()` nothing is written. The test reads each beat back through the watchdog's own
`decide()`, so the two agree on the file: a beat when due keeps the watchdog waiting, and a stopped heartbeat releases
90 s after the last change. 14 mutants: 13 caught by a check, one by the suite crashing. NEVER STARTED: the glue that
starts a run owns it, and that glue is not built.

### R31, and where the not-built list stands (10:50Z, 2026-12-27)

R31: real mode refuses a sheet with no `d.released`, as it refuses one with no `d.baselineMesh`. A real run that cannot
see the watchdog's release is not started. Red first: `test-controller-r14.mjs` against `aa0b002`.

Of the eight things run sheet v0.12 lists as not built, these now have their local half, on fakes: the mesh read and the
controller's rule for it (R29), the census on the frozen full topic, the heartbeat writer, the refusal of a run with no
latch driver (R31), the reader's rank computed by the controller (R30). STILL NOT BUILT: each group's real publish and
seat; what fetches a real relay's dump, region-roles setting and root epoch; the real reader node and its serving, region
and mesh read from its own dump; the glue that starts a run and owns the heartbeat; the confinement showing; what writes
the manifest and the preflight's challenge on six real relays; a record of control changes between two polls.

The bare first-connection capture, all of it: 166 of 12,600 never opened, 1 in 76 (84 of 7,200 before 08:20Z, 82 of
5,400 from 10:36Z to 10:48Z; the two do not differ by more than chance allows, z 1.71). Three of the eight full suite
runs since 06:38Z lost a real-WebRTC suite to it.

### The bare capture bound to loopback (11:25Z to 11:32Z, 2026-12-27)

`bare-connect-run.mjs ... loopback` binds both peer connections to 127.0.0.1 through the library's `bindAddress`. Each
end then gathers one `host/udp/loopback` candidate and no interface of the machine carries the check.

5,400 attempts, 3 s window, fresh process per attempt: **0 never opened.** Unbound, on the LAN-address candidate, the
same runner on the same morning: 166 of 12,600, 1 in 76. At that rate zero in 5,400 has a chance of about 1 in 10 to the
31st. Open times are the same: 10.7 to 71.9 ms, median 13.9. Load 6.6 to 13.9.

So the no-open belongs to a check that travels from this Mac's LAN address to itself. The library alone, on loopback,
does not show it. NOT shown: whether a wired interface, another machine or Linux does the same; whether the library
mishandles a check to its own interface address or the Mac's network stack drops it; what a relay does, which holds many
connections. `node-datachannel` here is 0.33.6.

The same with the kernel (11:32Z to 11:35Z): `cold-connect-run.mjs ... loopback` puts the same `bindAddress` in the
runner's ICE configuration, and the kernel passes it to the library unchanged. 1,800 attempts, two real `MeshManager`
objects at `7c0c3fc`: NONE stuck in checking, where the LAN-address runs had 104 of 9,003. ONE attempt failed another
way: ICE went on to its later states at both ends inside 10 ms, then the offering end's connection changed state and the
mesh tore it down. That is the shape seen twice in 12,600 unbound bare attempts ("ice connected at both ends, then one
end closed"). Three sightings in about 29,000 attempts of all kinds. It is a second, rarer failure, it is not the stuck
check, and this capture does not say what it is.

## The loopback check, and one reading of the release latch (revisions 20 and 21)

**Revision 20.** The three suites that open real peer connections (`test-link-cut`, `test-link-cut-control`,
`test-link-cut-peers`) bind their test peers to 127.0.0.1. On this Mac's LAN-address candidate about 1 first
connection in 76 never opens; bound to loopback, none of 5,400 bare attempts stuck. The bind is checked, not trusted:
`loopback-candidates.mjs` keeps every local candidate the kernel's mesh logs and each suite's last check fails unless
every one is host / udp / 127.0.0.1 at every end. There is no retry. The capture runners (`cold-connect-run.mjs`,
`bare-connect-run.mjs`) stay unbound unless asked, so the LAN-address figures can be reproduced beside these.
This says nothing about the relays of a run: they stay on their default address.

**Revision 21 (R32).** The release marker has ONE reader, `readLatch` in `run-files.mjs`, with three answers.
`absent` only when the read fails with ENOENT. `released` when the file parses to a record with a run id.
`unreadable` for everything else: another read error, text that does not parse, a parsed value that is not a release
record. Only `absent` lets `linkCut` or `setControl` write an enabled control. `linkRelease` and `clearControl` never
ask: a disable is always allowed. The latch driver answers `false` only for `absent` and does not throw.

The controller asks the latch before the first effect (the topic) and before every call marked as a write: the frame
control, the preload, the cut, the writes on each side, the release, the control removal, the reader's join. It still
asks with every look at the controls and once after the clean-up. A latch that throws or does not answer inside the
time one call has closes the run as `watchdog-released` with "could not be read". The read of the mesh before the cut
is bounded the same way and ends as `no-mesh`. A run whose own bound passes while the latch is being asked is still a
`deadline`.

NOT covered: the heartbeat writer is still not started by anything, and no watchdog process is wired to a run.

## The reader's watch after it leaves, and a mesh answer that contradicts itself (revision 22)

**The reader (Aster 4fbab659).** One census answer after the reader has left is not a watch. Every census call is
bounded (`censusMs`, trial value 2000): one that has not answered by then is unknown. The roots after the reader are
known only when at least two censuses answered, no stretch longer than `maxGapMs` (trial value 2500) went unanswered
from the departure to the first answer or between answers, and none failed. Less than that: `rootsAfterReader` and
`winnerSteady` are null and the gate stays shut. The result carries `samplesAfterOk`, `afterSpanMs`, `afterMaxGapMs`
and `afterSufficient`.

The first link's `roleEvents` are a list of `{ isRoot: boolean }`. One event that says root latches `readerHeldRoot`
true whatever `holdsRoot()` answers later (`readerRootEvent` says it came from an event). An event that says neither
makes it null.

The token is asked again after the join and after the first link. A stop that arrived meanwhile means no subscribe;
the reader leaves and the result is `{ joined: true, stoppedEarly: true, left: true }`.

**The mesh before the cut (R29 hardened).** "Nine of nine, complete" beside a pair listed by neither end, or a
one-sided pair, is refused as contradicting itself, with nothing written. So is an answer without its two lists.
The census driver now returns one observation per cross-group pair (`pairs: [{ a, b, aListsB, bListsA }]`, by slot).
When an answer carries them the controller checks them (as many distinct pairs as the roster has, each true from both
ends) and keeps them in the report as `meshBefore.pairs`. An answer without them still clears and the report says
`pairs: null`: the controller does not yet REQUIRE the observations, and a sheet for a real run should.

**Revision 23.** On a GATED run the mesh answer must carry its nine pair observations. An answer with the count, the
two empty lists and "complete" and no observations ends as `no-mesh` with nothing written. An ungated run is unchanged.
The test fakes now answer with nine observations.

## The latch before each operation, and observations bound to the roster (revision 24)

Aster 830bcfcd, Orion 8cbb8a12.

**R33, the latch before each operation.** `tok.live()` says only that the clean-up has not begun. The controller's
token now also has `await tok.check()`: live, AND the release latch reads "not released", inside the time one call
has. The write drivers ask it immediately before EACH publish and each seat; the reader driver asks it before the
join and before the subscribe. Each then calls `tok.began()`. A release seen there stops the next operation, is kept,
and ends the run as `watchdog-released` when the driver's call returns, even if the latch reads clear again later.
Work already in flight is not undone and is counted: `writesBeforeRelease` is the operations begun before the release
was seen, `writesAfterRelease` the ones begun after it, which must be 0. NOT covered: a real preload driver does not
exist yet; when it does, each of its operations asks the same way.

**R29, bound to the roster.** The nine pair observations must be the roster's nine pairs: `a` a relay of side A and
`b` one of side B, each pair once. A name the roster does not have, a relay of the same side, or a pair given the
other way round is refused before anything is written. The order of the rows does not matter.

**The marker of another run.** `readLatch(L, io, runId)` reads a marker carrying another run's id, or an empty id, as
`unreadable`: it closes this run and lends it no reason. The disables still write.

**Role evidence.** A first link that carries a `roleEvents` field that is not a list is malformed: `roleEvidence`
is reported false, the reader's root is unknown, and `roleEventsMalformed` says why.

**What the 5 s after the departure measures.** From the confirmed departure, for 5 s, with no unanswered stretch
over `maxGapMs`. It is NOT a span between the first and last answer: a census that takes 1.9 s gives three answers
whose first-to-last span is 3.9 s, and that is a watched window, because no stretch from the departure on went longer
than 2.5 s unanswered.

## The gateway monitor (revision 25)

Stopping condition 3 asks whether this Mac still reaches its gateway. The controller cannot ask while one of its calls
is blocked, for up to 60 s. `gateway-monitor.mjs` is the piece that asks on its own clock. NOTHING STARTS IT.

It owns no control. One observation is one COMPLETED burst of ten, published by write-then-rename: run id, seq, start,
finish, counts, and a STICKY first failure that a later good burst cannot erase. `readGateway` answers ok only for a
status of this run that is complete, not from the future, finished at most `maxAgeMs` ago, not behind what that
reader last saw, lost nothing, and carries no first failure. 30 s is the maximum age of a completed observation, not
the sleep between bursts (`cycleFits` checks stated numbers). The monitor will not stop until the release is shown.

Three readers, each told the age limit or not:
- the controller's stop check (`gatewayStop`): unknown is a stop, as for the latch;
- the drivers' enable gate (`makeDrivers({ gatewayMaxAgeMs })`): no enabled control without a fresh ten of ten of this
  run; the disables always write;
- the release watchdog (`runWatchdog({ gatewayMaxAgeMs })`): a failed or unknown check releases, after allowing the
  age limit for a first observation.

THE THIRD IS NOT AGREED. Aster: the watchdog must act, or a blocked controller leaves the cut up. Orion: it must not,
or one dropped ping trips a latch that cannot be undone. It is one option; without it the watchdog reads heartbeat and
deadline only. Measured on the fake clock in `test-gateway-wiring.mjs`, from the publication of a failed burst to the
release: 250 ms with the watchdog acting (its poll and six acknowledgements); 62.5 s with only the stop check acting
and the controller one second into a 60 s call. Those are fake-clock figures for the two designs, not timings of a Mac.

TRIAL RULE, not agreed either: any ping lost in a burst of ten is a failure.

## Revision 26: the token after an await; exact gateway evidence; the watchdog sees first

Aster 53476343, f757cd2f. SETTLED BY BOTH REVIEWERS for run 0 planning: the watchdog reads the gateway (option ON),
any ping lost in ten stops, a completed observation is at most 30 s old.

**The token.** A latch answer can come back after the clean-up began, or after the call that asked was abandoned at its
bound. `tok.check()` reads the phase and the kept release again AFTER its await; `tok.began()` returns false and counts
nothing unless the run is live at that instant; the write drivers and the reader driver read `tok.live()` again after
the check and honour a `began()` that refuses. Each of the three is tested apart.

**Gateway evidence.** Counts must be exact: eleven received of ten sent is a failure at the monitor and at the reader.
One seq is one observation: a reader that accepted a seq refuses any other text under it, so a new finish time does
not refresh its age. The unchanged status rereads ok and goes on ageing.

**The watchdog sees first.** When the watchdog's gateway option is on, its first good reading is written to
`watchdog-gateway-seen.json`. Drivers told the age limit refuse every enable until that file names this run. So the
allowance the watchdog gives a first observation has ended before any cut can be live.

**Revision 27.** The watchdog's marker must carry a sequence number that a watchdog can have seen: a whole number,
at least 1, and not ahead of the observation on disk. 0, a negative, a fraction and a number ahead are each refused
(Aster 51e48155). The disables still write.
