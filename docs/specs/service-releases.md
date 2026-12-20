# Service releases

`deploy.sh` prepares and selects `sakuin/llm-tasks` releases through Release Manager (RM). It does not install the local CLI. See the [operator guide](../wiki/systems/service-releases.md).

## What it must do

- [x] Build the tracked clean Git HEAD with the standalone locked flake. Stage only a regular `bin/lt` with mode `0755`, under directories with mode `0755`. Do not replace or remove existing staged revisions.
- [x] Publish only from the managed read-only revision tree, after it matches the required layout and the expected manifest digest. Use data version `1` and changes `llm-tasks service`.
- [x] Stage, activate, or roll back only the supplied SHA-256 release digest. After activation or rollback, require the installed and running releases to match that digest and report healthy.
- [x] Use only the fixed managed RM client, URL, and CA for managed operations. Report job IDs when known, including on poll failure. Do not log raw RM output or retry an unconfirmed submission.

## How it works

- [Operator guide](../wiki/systems/service-releases.md)

## Implementation inventory

- `deploy.sh`: local build and managed RM operations.
- `flake.nix` and `flake.lock`: standalone package and pinned build input.
- `install.sh`: unchanged local CLI install command.

## Tests asserting this spec

- `tests/deployment/test_deploy.py`: offline build and managed-operation boundary tests; run with `./run-tests.sh`.

## Known gaps (current cycle)

No live verification in this change.

## Out of scope

Service unit, database, routing, signing, and Release Manager infrastructure changes.
