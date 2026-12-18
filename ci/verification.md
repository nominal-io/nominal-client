# SDK verification

Run `just verify-changed` from a feature branch. The selector compares the branch to the merge base
with `origin/main`, then includes staged, unstaged and untracked files. For a stacked PR, pass
`--base origin/<base-branch>`. Add `--explain` to see the path decisions without building anything.
`--full` selects every component. Local checks use the host OS and need actionlint for workflow
validation. Hosted CI supplies the OS and Python matrices and the credentials for staging E2E.

[affected.py](affected.py) plans lint and tests together. Cargo metadata supplies local dependency
edges. When adding a crate, give it a test job in `CRATE_JOBS`. The selector tests check the
workspace members. The Python SDK and extensions share Ruff, type checks, unit tests and package
builds. Edits confined to Ibis or TDMS source skip staging E2E. Their manifests keep that coverage.
The root `uv.lock` and `pyproject.toml` also affect binding tools, Maturin and all three docs sites.
They select the installed-wheel tests and SDK integration without the Rust SDK or CLI matrix.

A streaming core change selects the Rust SDK, CLI, bindings and their consumers.
A binding change skips the Rust SDK and CLI. One Linux
cp311-abi3 wheel goes to five installed-wheel test jobs and the SDK integration job. The ordinary
Python matrix exercises the published dependency pin. Each docs build includes its generated API
reference inputs. Pushes to main leave deployment artifacts to the separate docs hub producers.

Video runs separately on Linux. CI tests the Rust crate, installs the candidate wheel and
runs the Python binding and SDK adapter tests with a local MediaMTX WHIP endpoint. To test
locally, install [GStreamer](../video/CONTRIBUTING.md) and run `just video::test`. It builds
the extension in `video/.venv`. Tests requiring an unavailable server or camera can skip.
The SDK adapter and shared uv inputs select
this job too. A streaming change skips video. Root Cargo changes select all five crates.

After the fork check, the selector reports the lint targets and jobs it schedules.
Unknown paths or a missing Git comparison select every component. Dependabot skips credentialed
E2E. Python, Rust and configuration lint jobs run alongside the selected tests. `SDK CI`
requires the selector and every selected job to succeed. Every other job must be skipped.
A missing or cancelled job blocks the gate.

## Switching the required checks

1. Target the workflow PR at `main` after its prerequisites merge. Its own workflow changes
   select the full suite. Confirm that `Python / Type checks and tests` passes on all five
   Python versions and that `SDK CI` passes on the same head.
2. Coordinate the ruleset update with the merge. Keep `fork-check / Not a fork` required.
   In one edit, replace `Lint` and the five `check-and-test` requirements with `SDK CI`.
   The new workflow reports the Python matrix under its new names and folds lint into
   the gate. Waiting for the old check names on this PR will block the cutover.
   Merge the verified workflow PR. Other PRs can be blocked until they report the new check.
3. Update open branches from `main` and push to trigger selection on the combined diff.
   Check a docs-only PR and a streaming PR against the routes above.

All languages use selective checks immediately. The weekly schedule and **SDK checks →
Run workflow** run the full suite. To force full coverage on a PR, add `ci:full` before
its next push. If a route misses a failure, add a regression test and fix the route.
If the workflow must be reverted, restore `Lint` and the five Python requirements with the revert
and keep the fork check required.
