## Working from the repository root

Use [just](https://github.com/casey/just) for development commands. Run `just --list` to
see the recipes. The root uv workspace owns `nominal` in `python/nominal/` and the
extensions in `python/packages/`. The root Cargo workspace owns the Rust SDK, CLI,
streaming library, streaming binding and video crate. Each native binding builds in
a separate environment so the SDK can keep testing the published wheels.

| To | Run |
| --- | --- |
| Lint affected packages | `just lint` |
| See what your branch and local edits affect | `just verify-changed --explain` |
| Run the selected local checks | `just verify-changed` (pass `--base <ref>` for a stacked branch) |
| Check the Python SDK and extensions | `just verify-python` |
| Check the entire Cargo workspace, including video | `just verify-rust` (requires [GStreamer](#rust)) |
| Check the video crate, Python binding and SDK adapter | `just video::test` |
| Run a single crate's tests | `cargo test --locked -p nominal-streaming` |
| Check the installed Python SDK against a candidate streaming wheel | `just test-streaming-integration` (optionally pass a wheel path) |
| Run the Python SDK suite, Cargo checks and streaming integration test | `just verify` |
| Build the Python, Rust SDK, or streaming docs | `just build-docs python`, `just build-docs rust`, or `just build-docs streaming` |

Use rustup for native development. The native reference generators use Rust 1.98.1. Install it with
`rustup toolchain install 1.98.1`. Both native docs recipes select it automatically. The Linux CI job builds the ABI3
wheel once and passes that file to the binding tests and the SDK consumer. A local run checks
the current platform. Staging E2E suites require a named Nominal profile (`just verify-e2e <profile>`).

See [streaming development](https://github.com/nominal-io/nominal-client/blob/main/streaming/CONTRIBUTING.md)
for binding setup and Rust formatting.

## Linting

Run `just lint` from the root to check changes since the merge base with `origin/main`,
including local edits and new files. Use `--base origin/<branch>` for a stacked PR,
`--explain` to inspect the selection, or `--all` to check every package.

Cargo supplies the dependency graph. Changing the CLI checks the CLI alone. Changing
the streaming crate also checks the Rust SDK, CLI, Python binding and its SDK consumers.
The SDK and extensions share a Ruff configuration. The streaming and video bindings
run Ruff separately. A root lock or manifest change checks all three. Rust lint for
`nominal_video`, including `--all`, needs the [GStreamer headers](#rust).

For a first run, `just lint --all --install-tools` installs the pinned Rust formatter,
cargo-machete and Taplo alongside Clippy. It also uses Go to run actionlint. For subsequent
workflow checks, install actionlint or keep passing `--install-tools`. Python tools use the root `uv.lock`.

GitHub Actions runs the selected Python, Rust and configuration checks in parallel.
`SDK CI` verifies the results. A skipped check is valid only when the selector left it out.

## Python SDK

Run `just install` to install all extras. Use `uv add` for the root package or
`uv add --package PACKAGE` for an extension. Use `just build` to build all three
Python distributions. Ruff and mypy read the root `pyproject.toml`.

The root `uv.lock` also pins the native binding and Rust documentation tools.
Both bindings share Maturin through the `bindings` group. Use
`uv add --group streaming PACKAGE` for a streaming-only test dependency.
The [streaming](https://github.com/nominal-io/nominal-client/blob/main/streaming/CONTRIBUTING.md#python-bindings)
and [video](https://github.com/nominal-io/nominal-client/blob/main/video/CONTRIBUTING.md#python)
environments install local extensions separately so `uv sync` and `just verify-python`
can use released wheels without compiling Rust.

uv prefers one version of each dependency across the workspace. For tools used by
multiple groups, declare the requirement once and reuse it with `include-group`.
Keep runtime requirements in each published package. Match bounds when the supported
versions agree, and check wheel availability across Python versions before combining
pins. Use `uv tree --locked --all-groups --invert --package numpy` to trace a shared dependency.

Tests are written with `pytest`. By default, `pytest` runs all the tests in `python/tests/` except the end-to-end (e2e) tests in `python/tests/e2e`. To run e2e tests, `pytest` needs to be passed the e2e test directory with command-line arguments for connecting to the Nominal platform to test against.

The preferred way is to use a named Nominal profile:

```sh
uv run pytest python/tests/e2e --profile PROFILE_NAME
```

or simply with `just test-e2e <profile>`.

Alternatively, a raw auth token can be supplied directly:

```sh
uv run pytest python/tests/e2e --auth-token AUTH_TOKEN [--base-url BASE_URL]
```

or with `just test-e2e-token <token>`.

## Rust

The SDK, CLI, streaming crates, and video crate share the root `Cargo.toml`
and `Cargo.lock`. Declare dependency versions in `[workspace.dependencies]`, even for a
single crate. In each consuming crate, use `workspace = true` and select the features
that crate needs. For example, the SDK enables `stream` on `reqwest`.

Run these commands from the repository root. Workspace tests and Clippy require
the [GStreamer development libraries](https://github.com/nominal-io/nominal-client/blob/main/video/CONTRIBUTING.md).
Without GStreamer, add `--exclude nominal_video` after `--workspace` to check the other four crates.

- `cargo build --locked` builds the SDK, CLI, and streaming library.
- `cargo test --workspace --locked` runs tests for all five crates.
- `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings` checks all five crates.
- `cargo tree --workspace --locked -d` lists duplicate dependencies to review when updating versions.

For a change confined to one crate, start with its package tests, for example
`cargo test --locked -p nominal-cli` for nomctl. Use
`cargo tree --locked --workspace --invert nominal-streaming` to find consumers of
the streaming crate. Follow the changed symbol into those consumers to choose tests.
For a shared dependency or feature change with unclear scope, run the workspace checks above.

See the [streaming contributor guide](https://github.com/nominal-io/nominal-client/blob/main/streaming/CONTRIBUTING.md) for the Python wheel and streaming-only checks.

## Video

Run `just video::test` to test the Rust crate, Python binding and SDK adapter together.
See the [video contributor guide](https://github.com/nominal-io/nominal-client/blob/main/video/CONTRIBUTING.md)
for prerequisites and local builds. The SDK's `video` extra installs the published wheel.

## Docs

Build or preview each Sphinx site from the repository root. All three use the root
`uv.lock` and need Python 3.12 or later. For Rust or streaming, run
`rustup toolchain install 1.98.1 --profile minimal` once. These builds select that
toolchain for the JSON format supported by `sphinx-rustdoc`.

| Site | Sources | Build | Live preview |
| --- | --- | --- | --- |
| Python SDK and extensions | `python/docs/src/` | `just build-docs python` | `just serve-docs python` |
| Rust SDK and nomctl | `rust/client/docs/` | `just build-docs rust` | `just serve-docs rust` |
| Streaming library and Python binding | `streaming/docs/` | `just build-docs streaming` | `just serve-docs streaming` |

Omit the site for Python. `just build-docs all` builds all three sites and stops on
the first failure. Builds treat warnings as errors. Previews default to
http://127.0.0.1:8000. To preview a second site alongside the first, choose another
port with `just serve-docs rust 8001`.

Edit the source for generated references. Python uses docstrings, Rust uses crate
documentation, and the CLI reference comes from `nomctl help-all`. The streaming
site reads the binding's Python source and type stubs without compiling the extension.

[python/docs/AGENTS.md](https://github.com/nominal-io/nominal-client/blob/main/python/docs/AGENTS.md) covers the Python site's layout, navigation and build. The [documentation conventions](https://github.com/nominal-io/nominal-client/blob/main/.agents/conventions/documentation.md) cover how to write docstrings and pages.

## Shared conventions

All contributors use the same [SDK, test, and documentation conventions](https://github.com/nominal-io/nominal-client/blob/main/.agents/conventions/README.md).
Read the guide relevant to your change. These distinguish requirements from preferred
defaults; explain a justified exception in the PR. Changes to shared standards follow the
normal review process, including their rationale and adoption cost. AI use is optional.

## Preparing a pull request

Push your branch to `nominal-io/nominal-client` and open the PR from there. Do not open PRs
from a fork. CI fails a fork PR at its first job, the fork check, and runs nothing else on
it: fork PRs cannot read the repository secrets that the e2e tests and automated review
need, so they could not be validated anyway. Writing to this
repository requires membership in the `nominal-io/public` GitHub team. If a push is rejected,
ask to join that team rather than forking.

Use the [PR template](https://github.com/nominal-io/nominal-client/blob/main/.github/pull_request_template.md)
as a guide: explain the problem and resulting behavior, then give actual validation evidence
and material gaps. Small changes need only a few sentences. Add compatibility or review notes
when they matter; omit unused sections and boilerplate. CLI and AI-created PRs should follow
the same guidance even when the template is not inserted automatically.

## Working with AI

[AGENTS.md](https://github.com/nominal-io/nominal-client/blob/main/AGENTS.md) is the shared implementation and review guide. Codex loads it
as repository instructions; [CLAUDE.md](https://github.com/nominal-io/nominal-client/blob/main/CLAUDE.md) imports the same file for Claude Code.
The [Claude review workflow](https://github.com/nominal-io/nominal-client/blob/main/.github/workflows/claude-review.yml)
reviews eligible PRs against `main` when opened ready or promoted from draft.
Claude follows the same task routes in `AGENTS.md` using the PR's base commit.
Later pushes do not trigger another review. Check the reviewed commit before
relying on the results.

Start a fresh session after instruction changes;
ask the assistant which repository instructions it loaded if behavior seems inconsistent.
For another editor, explicitly include `AGENTS.md` if it does not load that file itself.

Give the assistant the intended behavior and relevant constraints, then let it inspect the
existing code. For example:

> Implement this change following AGENTS.md. First identify the existing wrapper/helper
> that owns the behavior and the public contracts to preserve. Add only meaningful tests,
> update the docstrings, and validate the final change. Summarize any unresolved gaps.

Before opening a PR, use a fresh review context when practical:

> Review my branch against origin/main, including uncommitted changes, using AGENTS.md
> and the thermo-nuclear-code-quality-review skill. Trace the changed behavior through
> callers and tests. Keep this review read-only and local; report actionable findings
> with file locations, the reviewed commit and dirty-file scope, and validation gaps.

The shared skills are [structural review](https://github.com/nominal-io/nominal-client/blob/main/.agents/skills/thermo-nuclear-code-quality-review/SKILL.md),
[streaming changes](https://github.com/nominal-io/nominal-client/blob/main/.agents/skills/reviewing-streaming-changes/SKILL.md)
and [Python API dependency upgrades](https://github.com/nominal-io/nominal-client/blob/main/.agents/skills/reviewing-nominal-api-bumps/SKILL.md).
They live in `.agents/skills/` with discovery links under `.claude/skills/`; edit the source
files rather than making tool-specific copies. Local implementation should run the relevant
checks above; CI's static-review restriction is specific to that job.

When review exposes a recurring gap, follow
[changing a shared convention](https://github.com/nominal-io/nominal-client/blob/main/.agents/conventions/README.md#changing-a-shared-convention).
Keep the rule in its owning guide so local tools, human reviewers, and CI use the same standard.

Instruction-loading references: [Codex](https://developers.openai.com/codex/guides/agents-md/)
and [Claude Code](https://code.claude.com/docs/en/memory#share-one-file-with-other-coding-tools).

## Rehearsing a release

Add the `ci:release-rehearsal` label to a same-repository PR to stage all three release
workflows against its head commit. Use `ci:rehearse-cli` or `ci:rehearse-wheels` to stage
just the relevant platform matrix. Later pushes repeat the rehearsal while the label remains.
After the workflows reach the default branch, each also accepts a read-only manual dispatch.
Run **Rust releases** to inspect
the version groups and packaged crates, **Streaming wheels** to build the eight platforms,
and **Release CLI artifacts** to stage the five archives. On a ref whose streaming version already
exists on PyPI, enable `preview_adoption` to exercise the SDK pin and lock update.

Video keeps its existing publisher and is excluded from these rehearsals.

Transfer one group at a time. Keep both variables unset until a rehearsal succeeds.
Before enabling a group, stop its old publisher, finish any pending uploads and
register the new trusted publishers. Keep the original release tags in their source
repositories. The release bot needs permission to open release PRs, create tags
and publish GitHub releases.

| Group | Trusted publishers | Enable after transfer |
| --- | --- | --- |
| Streaming crate and wheels | crates.io via `release-plz.yml` in `crates`, PyPI via `wheels.yml` in `pypi-streaming` | `SDK_STREAMING_RELEASES_ENABLED=true` |
| Rust SDK and CLI | crates.io via `release-plz.yml` in `crates` | `SDK_CLIENT_RELEASES_ENABLED=true` |

Unset the corresponding variable to pause new releases. Check in-flight runs before
restoring a legacy publisher. Python SDK releases continue through release-please.

For an interrupted upload, rerun the failed jobs of the original release run so the
artifacts have the same bytes. A digest mismatch requires investigation before retrying.
If a crate reached the registry but its GitHub release is missing, verify the package and
tag commit against the reviewed release before completing the release. The Python
adoption PR waits for the crate and all eight wheels.

The [CI rollout guide](https://github.com/nominal-io/nominal-client/blob/main/ci/verification.md)
describes how to switch the required checks and verify selective CI on open PRs.
