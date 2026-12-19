# Repository conventions

Write code that makes its purpose clear. We value readable, well-typed, performant
code, clear ownership, and tests that explain meaningful behavior. Follow the guides
for the changed language and its affected callers.

Every abstraction should earn its place by making today's behavior easier to understand.
A few repeated lines are fine when the contracts differ. A well-named helper can be useful
with one caller; a generic layer for imagined future needs usually is not. Remove unnecessary
wrappers, defensive scaffolding, and test machinery before asking for review.

Working code and passing lint are the starting point. When a clearly better implementation
substantially simplifies a change, we expect that simplification before approval. Explain
what becomes easier to follow and show a viable alternative; no predicted bug or quantified
maintenance cost is required. Keep speculative rewrites and equally good alternatives as
suggestions. Apply this bar to the change at hand, preserving its contracts and agreed design.

## Shared standards, not personal preferences

These guides serve all contributors, with or without AI. Be firm about correctness and
the design bar above, and open to justified alternatives to defaults such as "prefer".
Distinguish required changes from suggestions. An isolated review comment or personal
preference does not establish a team rule.

Use merged guidance as the team's baseline. Changes to these rules are reviewable proposals
until accepted through the normal PR process; do not weaken a rule in a patch and then
declare that patch compliant. Explain deliberate exceptions in the PR for human review.
An accepted exception applies to that change, not every future use. When guidance conflicts,
state the conflict rather than guessing a new team-wide policy. See
[maintaining shared guidance](.agents/conventions/README.md#changing-a-shared-convention).

## Read by task

Start with the behavior that changes and follow it to its callers. Read the required
guides below for each affected task and the scoped `AGENTS.md` files along those paths.
A mixed change can need several guides. For example, a Rust writer change that affects
Python callers also needs a review of the binding and SDK adapter. A change confined
to `nomctl` argument parsing can stay in the CLI.

For moves and deletions, check the old location and remaining callers. For files
without a specific guide, trace how the owning package or tool uses them and apply
the shared standards above.

| Task | Required guidance |
| --- | --- |
| Change a shared dependency, manifest or lockfile | Trace affected consumers from the [Cargo](Cargo.toml) or [uv](pyproject.toml) workspace. Check member requirements, enabled features or extras, and what each affected package publishes. Follow the language guides below. |
| Change a Rust crate, Cargo dependency or nomctl command | [Rust guidance](rust/AGENTS.md), affected crate manifest and callers |
| Change video or the SDK video adapter | [Video guidance](video/AGENTS.md), [video build and test guide](video/CONTRIBUTING.md) |
| Change streaming or the SDK stream adapter | [Streaming guidance](streaming/AGENTS.md), [binding guide](streaming/py-nominal-streaming/AGENTS.md) for PyO3 and Python consumers, [streaming review skill](.agents/skills/reviewing-streaming-changes/SKILL.md) for writer behavior |
| Write or review Python code, imports, dependencies, or performance | [Python quality](.agents/conventions/python.md), affected distribution's `pyproject.toml` and callers |
| Change a Python SDK operation, API, result, conversion, or failure contract | [SDK contracts](.agents/conventions/sdk.md), relevant callers and neighboring wrappers |
| Change behavior or author, review or prune tests | [Test policy](.agents/conventions/testing.md), existing coverage for the affected contract |
| Change Python SDK docstrings, examples, or documentation rendering | [Documentation policy](.agents/conventions/documentation.md), [site setup](python/docs/AGENTS.md), [renderer configuration](python/docs/conf.py), `nominal-docs` skill |
| Upgrade the Python dependency `nominal-api`, `nominal-api-protos`, or `nominal-compute` | Pin all three to the same published version in one change. Follow the [API upgrade skill](.agents/skills/reviewing-nominal-api-bumps/SKILL.md) and affected contracts above. |
| Review or simplify structure | [Structural review skill](.agents/skills/thermo-nuclear-code-quality-review/SKILL.md), plus affected contracts above |
| Change workflows, build recipes, job selection, release configuration or publishing | [Workflows and releases](.github/AGENTS.md), affected callers and package manifests |
| Change AI instructions, review automation, or shared skills | [Guidance ownership](.agents/conventions/README.md) |
| Prepare or update a PR | [PR template](.github/pull_request_template.md), [contributor guidance](CONTRIBUTING.md#preparing-a-pull-request) |

Follow the test policy for production changes even if no tests changed. Its guidance
on observable behavior, failure cases and deterministic tests applies across languages.
The pytest, mocking library and docstring instructions apply to Python tests.

For public contract changes, follow the documentation route even if no docs changed.
Use the `nominal-docs` skill for shared writing conventions across sites. See the
[site build instructions](CONTRIBUTING.md#docs). For Rust or streaming, check
the affected reference generator and examples in
[rust/client/docs](rust/client/docs) or [streaming/docs](streaming/docs).

If a required guide is missing or conflicts with source, report the mismatch and resolve
which behavior is intended; do not silently skip the policy or claim full conformance.

## Local development with AI

These instructions guide implementation and local review as well as CI review. Start with
`CONTRIBUTING.md` and `just --list` for setup and commands; do not maintain a second set of
build commands here. The root uv workspace owns the Python SDK and its extensions.
Its lockfile also pins binding tools. The streaming and video bindings build in separate
environments so the SDK can use the published wheels. Both bindings share the root
Cargo workspace with the Rust SDK, CLI and streaming library.

1. Before editing, inspect the working tree, relevant callers/tests, and a neighboring
   implementation. Identify the existing owner of the behavior and any public contract
   being changed. For substantial design changes, explain the proposed boundary and what
   complexity it removes before implementing; keep routine fixes lightweight.
2. Implement the smallest cohesive change, updating behavior, meaningful tests, and
   caller-facing documentation together. Follow the applicable conventions while writing code,
   rather than waiting for a review to find violations. Preserve unrelated local changes.
3. Run focused tests while iterating. Before handoff, run `just verify-python` for Python SDK
   changes. Select [Rust checks](CONTRIBUTING.md#rust) by affected crate and consumer.
   When behavior crosses PyO3, test the local [streaming](streaming/CONTRIBUTING.md#python-bindings)
   or [video](video/CONTRIBUTING.md#python) binding. Build the affected site and inspect representative pages
   for rendering changes. For instruction or workflow changes alone, check links and
   configuration. Report commands run, failures and omitted checks. Never claim
   validation from inspection alone.
4. Before handing off substantial changes, review the final diff against the applicable
   conventions and use the thermo-nuclear review skill for structure. Fix supported findings and
   remove unnecessary scaffolding; report unresolved decisions and validation gaps. If asked
   for review only, keep the working tree unchanged. A local review does not authorize posting
   GitHub comments or changing PR state.
5. Never fork this repository, and never push to or open a PR from a fork. Branches belong on
   `nominal-io/nominal-client`. If a push is rejected or a tool such as `gh pr create` offers
   to fork, stop and tell the contributor they need to join the `nominal-io/public` GitHub
   team; do not work around the failure. See
   [preparing a pull request](CONTRIBUTING.md#preparing-a-pull-request) for why.

Skills live in `.agents/skills/`; `.claude/skills/` exposes the same files to Claude.
Use `thermo-nuclear-code-quality-review` for deep structural review. If skill invocation is not
available in the current tool, read the relevant `SKILL.md` directly.

Nominal's shared writing rules for docs and docstrings come from the `nominal-docs` skill in
[nominal-sphinx-theme](https://github.com/nominal-io/nominal-sphinx-theme/tree/main/skills/nominal-docs).
`.claude/settings.json` enables it as a Claude Code plugin; other tools read its `SKILL.md`
there. This repository's documentation policy and site setup add the SDK-specific rules.

The CI review job is explicitly static and read-only; its no-execution rule does not apply
to local implementation work. An explicit review-only/no-execution request still takes
precedence locally. Keep personal credentials and machine-specific preferences out of these
shared instructions.

## Keep the implementation direct

- Reuse the canonical implementation before adding a helper. Small duplication is preferable
  to a generic abstraction that hides differing contracts or adds unions, modes, and casts.
  Point to the concrete code that could disappear when proposing a structural simplification.
- Keep feature-specific decisions in their owning module rather than scattering checks
  through shared paths. Do not add pass-through wrappers or inheritance layers without
  a clear responsibility. Apply the structural review skill in
  `.agents/skills/thermo-nuclear-code-quality-review/SKILL.md` with this evidence bar.
- Python development commands use `uv run` (or existing `just` recipes). `uv run python
  -m ...` and subprocesses using `sys.executable` are valid; do not flag them as bare Python.
  Ruff and mypy own mechanical formatting and type errors; review type boundaries rather
  than repeating their diagnostics.

## Maintaining this guidance

Keep repository-wide defaults and task routes here. Put detailed policy in the owning
[development guide](.agents/conventions/README.md), package-specific contracts near their
source, and reusable procedures in `.agents/skills/`. Link instead of copying rules.
Update the owner and its routes in the same patch when behavior or paths change. Describe
current contracts separately from proposed standards and unfinished migrations. Keep
historical discussion and experiment results in PR descriptions rather than normative policy.
