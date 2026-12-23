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
