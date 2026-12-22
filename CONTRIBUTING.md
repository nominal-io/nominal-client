Run [`just`](https://github.com/casey/just) at the repository root to list commands.
Explore a module with `just --list rust`, `just --list streaming` or `just --list video`.

| Working on | Build | Test | Check and test |
| --- | --- | --- | --- |
| Python SDK and extensions | `just build` | `just test` | `just verify` |
| Rust SDK and nomctl | `just rust::build` | `just rust::test` | `just rust::verify` |
| Streaming library and Python binding | `just streaming::build` | `just streaming::test` | `just streaming::verify` |
| Video library and Python binding | `just video::build` | `just video::test` | `just video::verify` |

With [uv](https://docs.astral.sh/uv/), just and stable Rust installed, run `just verify`
for the Python SDK. Add the Rust SDK and CLI with `just verify rust::verify`. For changes to the
streaming crate, run `just rust::verify streaming::verify` to check its Rust consumers too.

For native checks, use [Rustup](https://rustup.rs/) with Clippy and rustfmt. Make sure
Rustup manages `cargo` so it can select the pinned nightly formatter. Run
`just streaming::install` once for the streaming tools. For [video](#video), install
the GStreamer prerequisites and run `just _install-rust-lint` once.

Run `just cli` for the Python CLI or `just nomctl` for the Rust CLI. Both show help
by default and forward any arguments you supply.

## Linting

Run `just lint` from the root to check changes since the merge base with `origin/main`,
including local edits and new files. Use `--base origin/<branch>` for a stacked PR,
`--explain` to inspect the selection, or `--all` to check every package.

Cargo supplies the dependency graph. Changing the CLI checks the CLI alone. Changing
the streaming crate also checks the Rust SDK, CLI, Python binding and its SDK consumers.
Video changes check the video binding and SDK consumer. Python-only video edits
skip Rust. The SDK and extensions share a Ruff configuration. Each native binding
uses its own package settings. A root lock or manifest change checks all three.

Before linting native video code or the full workspace, install the [video prerequisites](#video).
For a first run, `just lint --all --install-tools` installs the pinned Rust formatter,
cargo-machete and Taplo alongside Clippy. It also uses Go to run actionlint. For subsequent
workflow checks, install actionlint or keep passing `--install-tools`. Python tools use the root `uv.lock`.

## Pull request checks

SDK checks run when you open or reopen a PR against `main` or push to its branch.
After retargeting a stacked PR to `main`, rebase onto `main` and push the updated
branch. If the head commit is unchanged, close and reopen the PR to start checks.

Run `just lint --explain` to preview the jobs for a PR to main. The SDK and all
extensions under `python/packages/` share one Python matrix. Changes to their code,
tests or workspace dependencies run types and unit tests on every supported Python
version. The matrix, docs and staging jobs reuse the same pair of Linux wheels.
CI builds each from this checkout on a cache miss. Streaming changes and edits
under `video/python/` run the SDK matrix. Video changes run the binding and SDK
adapter tests on Ubuntu 22 and 24.
Release builds never use the test wheel cache.

Use `just check-types` for the same package discovery as CI. It finds typed extension
packages under `python/packages/*/nominal/*/__init__.py`. A new extension following
this layout needs no selector or workflow entry.

The `CI approval gate` compares results with the selected jobs. Each selected job
must succeed, and every other job must be skipped. Unknown inputs or an unavailable
diff select full coverage. Dependabot PRs skip staging because it requires secrets.
Every push to main runs the Python matrix, package build, release checks and staging.
The Pages workflow builds the Python docs on main.

## Previewing a release

Run `just release-plan` at the root with Node.js 22+ and npm. Use a full
checkout and fetch `origin/main` and tags before previewing a branch.
The first run downloads the pinned Release Please package. The command
prints a proposal using local Git history and the checked-out manifests. It
does not write files, open a PR or publish packages.

Release Please proposes one batch. Streaming and its binding share a version,
as do video and its binding, and the Rust SDK and CLI. Streaming updates the
exact requirements in both SDKs. Video updates the Python SDK extra. Two
native updates require only one Python patch. A pending feature still gets
a minor release. Ibis and TDMS retain their compatible SDK ranges and release
independently.

A lockfile alone does not trigger a release. For a root-only Cargo dependency
fix, review which packages should ship. The preview does not infer releases
from shared Cargo settings. Include the relevant package change, such as a
regression test, if the fix should trigger its release.

The release check rehearses the squash title and merged files from the
triggering event in a disposable checkout. A title edit only reruns title
lint. To refresh a proposal after editing the title, push or reopen the PR.
On main the rehearsal uses the actual merged commit.

The import commits in `ci/release/native.json` stand in for missing native
tags during rehearsal. They do not establish registry ownership or publication.
The existing Python release workflow remains unchanged.

## Python

Run `uv sync` or `just install` at the root. The first sync compiles the local
streaming binding with Cargo. Subsequent syncs reuse it until build inputs change.
Run `uv sync` again after editing Rust. If needed, force a rebuild with
`uv sync --reinstall-package nominal-streaming`.

Video is opt-in. Install the [GStreamer prerequisites](https://github.com/nominal-io/nominal-client/blob/main/video/CONTRIBUTING.md)
and run `just install-video` (or `uv sync --extra video`) to build the local binding.
A plain `uv sync` restores the default environment and can remove video.
Use `just install-video test` to include the video tests locally.

The full Python development environment supports macOS 15+ on Apple Silicon,
Ubuntu 22.04+ on x86-64 or ARM64, and Windows x64. The Linux video wheels
require glibc 2.35 or newer. Video remains optional for users installing
`nominal` from PyPI.

The root package is `nominal`. Extension distributions live in `python/packages/`.
Use `uv add dep` for an SDK dependency, `uv add --dev dep` for a development tool,
or `uv add --package PACKAGE dep` for a workspace member.

The root `uv.lock` also pins the native binding and Rust documentation tools.
Both bindings share Maturin through the `bindings` group. Use
`uv add --group streaming PACKAGE` for a streaming-only test dependency.
The [streaming](https://github.com/nominal-io/nominal-client/blob/main/streaming/CONTRIBUTING.md#python-bindings)
and [video](https://github.com/nominal-io/nominal-client/blob/main/video/CONTRIBUTING.md#python)
guides cover binding-specific tests in isolated environments.

uv prefers one version of each dependency across the workspace. For tools used by
multiple groups, declare the requirement once and reuse it with `include-group`.
Keep runtime requirements in each published package. Match bounds when the supported
versions agree, and check wheel availability across Python versions before combining
pins. Use `uv tree --locked --all-groups --invert --package numpy` to trace a shared dependency.

We use `ruff` for formatting and imports, `mypy` for static typing, and `pytest` for testing.

Use `just verify` for the default SDK checks. To include live tests, use
`just verify-e2e <profile>` (Nominal developers only).

To test a packaged release, put the SDK, Ibis, TDMS, and compatible native wheels
for your platform in a clean directory. Run `just test-wheels path/to/wheels/*.whl`.
The recipe installs locked third-party dependencies in a temporary environment,
then resolves the SDK extras from the supplied wheels with registry access disabled.
It leaves the root environment unchanged.

As a rule, all tools should be configured via pyproject.toml, and should prefer configuration over parameters for project information. For example, `uv run mypy` should work without having to run `uv run mypy nominal`.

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
Use `just video::check-python` for a fast Ruff check without GStreamer or a native build.
See the [video contributor guide](https://github.com/nominal-io/nominal-client/blob/main/video/CONTRIBUTING.md)
for prerequisites and local builds. PyPI installations use the published wheel.

## Docs

Build or preview each Sphinx site from the repository root. All three use the root
`uv.lock` and need Python 3.12 or later. The Python docs and `just notebook` install all
extras, including the local video binding. Install stable Rust and the
[GStreamer development packages](https://github.com/nominal-io/nominal-client/blob/main/video/CONTRIBUTING.md),
then run `just install-video` before building or serving the Python docs.

For Rust or streaming, run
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
