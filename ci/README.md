# SDK verification

Run `just verify-changed` from a feature branch. The selector compares the branch to the merge base
with `origin/main`, then includes staged, unstaged and untracked files. For a stacked PR, pass
`--base origin/<base-branch>`. Add `--explain` to see the path decisions without building anything.
`--full` selects every component. Local checks use the host OS and need actionlint for workflow
validation. Hosted CI supplies the OS and Python matrices and the credentials for staging E2E.

The dependency routes live in [affected.py](affected.py). A streaming core change selects the Rust
SDK, CLI, bindings and their consumers. A binding change skips the Rust SDK and CLI. One Linux
cp311-abi3 wheel goes to five installed-wheel test jobs and the SDK integration job. The ordinary
Python matrix exercises the published dependency pin. Each docs build includes its generated API
reference inputs. Pushes to main leave deployment artifacts to the separate docs hub producers.

The selector logs each changed path and publishes its recommendation alongside the jobs scheduled
after trust, deployment and rollout rules. New executable paths without a route run the full suite.
`SDK CI` runs after the jobs finish and fails if a selected result failed, was cancelled, or was
skipped. The scheduled full run is weekly. Use **SDK checks → Run workflow** to request a full run
on a branch, or apply `ci:full` before the next PR synchronization.

## Required-check transition

For the first two weeks, leave `SDK_SELECTIVE_CI_ENABLED` unset. Every PR targeting main runs the
real Python 3.11–3.15 matrix under the five existing required names. When the selector also selects
Python, those same runs supply the gate's result. Compare the selector's recommendations with the
legacy results, including successful full runs, and investigate discrepancies before switching.

After the comparison, require `SDK CI` in the main ruleset, remove the five
`check-and-test (3.x)` requirements, then set the repository variable
`SDK_SELECTIVE_CI_ENABLED=true`. Unsetting the variable restores the legacy matrix. The
ruleset and repository variable are administrative changes made separately from this PR.
