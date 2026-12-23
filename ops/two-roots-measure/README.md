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
