# two-roots-measure: test tooling for the Two-Roots testnet measurement

TEST ONLY. Nothing here is loaded by a relay unless it is started with
`--import` and two environment variables. No production relay uses it.

Plan: `axona-docs` `architecture/Two-Roots-Testnet-Measurement-Plan-v0.3.md`.
Kernel under test: `axona-protocol` branch `feat/two-roots-one-winner`.

| File | What it is | Local validation |
|---|---|---|
| `fault-switch.mjs` | Drops and delays hand-over FRAMES to named relays, from a control file. User space. Not packet loss. | `node ops/two-roots-measure/test-fault-switch.mjs <kernel worktree>`: 8 checks on two in-process managers |
| `rollback.mjs` | Snapshot, independent watchdog, idempotent restore with verification | `node ops/two-roots-measure/test-rollback.mjs`: 6 checks in a sandbox of dummy processes |

Not here yet: the probe publisher and reader, and the run controller.

Not validated: that a relay started with `--import` resolves the same
`AxonaManager` module the switch wraps. That needs a relay process and has
not been tried.
