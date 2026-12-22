set positional-arguments := true

# Rust SDK and nomctl. List with `just --list rust`.
mod rust 'rust/client/justfile'

# Streaming and Python binding. List with `just --list streaming`.
mod streaming 'streaming/justfile'

# Video library and Python binding. List with `just --list video`.
mod video 'video/justfile'

[private]
default:
    @just --list

# Install the SDK with local streaming. Video requires GStreamer.
install:
    uv sync --locked

install-video:
    uv sync --locked --extra video

# Preview the next coordinated version changes from the current checkout.
release-plan:
    @just _release-node ci/release/plan.cjs

[private]
_release-node +args:
    @npx --yes --package=release-please@17.13.1 -- node "$@"

# Run the Python CLI (nom).
cli *args='--help':
    uv run nom "$@"

# Run the Rust CLI.
nomctl *args='--help':
    cargo run --locked -p nominal-cli -- "$@"

# Run Python in the SDK environment.
python *args:
    uv run python "$@"

# Run Python SDK unit tests.
test:
    uv run pytest

# Test a complete set of SDK and extension wheels without importing checkout sources.
test-wheels +wheels:
    #!/usr/bin/env bash
    set -euo pipefail
    scratch=$(mktemp -d)
    trap 'rm -rf "$scratch"' EXIT
    export UV_PROJECT_ENVIRONMENT="$scratch/venv"
    # Install locked third-party dependencies. All five SDK distributions must come from the supplied wheels.
    uv sync --locked --all-packages --all-extras --no-install-workspace \
        --no-install-package nominal-streaming --no-install-package nominal-video
    uv pip install --directory {{quote(invocation_directory())}} --python "$UV_PROJECT_ENVIRONMENT" \
        --no-index --only-binary :all: 'nominal[ibis,tdms,video]' "$@"
    uv run --no-sync python -I -m pytest --import-mode=importlib --no-cov

# Test with a named profile.
[group('End-to-end tests')]
test-e2e profile:
    uv run pytest python/tests/e2e --profile {{ profile }} --no-cov -v

# Test with a raw auth token.
[group('End-to-end tests')]
test-e2e-token token:
    uv run pytest python/tests/e2e --auth-token {{ token }} --no-cov -v

# Test a migration from production to staging.
[group('End-to-end tests')]
test-e2e-migration source-profile dest-profile:
    uv run pytest python/tests/e2e/migration \
        --source-profile {{ source-profile }} \
        --dest-profile {{ dest-profile }} \
        --no-cov -v

# Check the SDK and every extension in the nominal namespace.
[group('Python checks')]
check-types *args:
    #!/usr/bin/env bash
    set -euo pipefail
    shopt -s nullglob
    for init in python/packages/*/nominal/*/__init__.py; do
        package=${init%/__init__.py}
        set -- "$@" -p "nominal.${package##*/}"
    done
    uv run --all-packages mypy -p nominal "$@"

# Check all supported Python versions.
[group('Python checks')]
check-types-all:
    just check-types --python-version 3.15
    just check-types --python-version 3.14
    just check-types --python-version 3.13
    just check-types --python-version 3.12
    just check-types --python-version 3.11

# Check formatting.
[group('Python checks')]
check-format:
    uv run --only-group dev ruff format --check

# Run Ruff lint checks.
[group('Python checks')]
check-imports:
    uv run --only-group dev ruff check

# Lint affected packages. Preview with `just lint --explain`.
lint *args:
    uv run --no-project --python '>=3.11' python ci/affected.py "$@"

_lint-python:
    uv lock --check
    just check-format check-imports

_lint-binding: streaming::python::check-format streaming::python::check-imports

_lint-video: video::check-python

_lint-toml: streaming::check-toml

_lint-dependencies: streaming::rust::check-dependencies

_actionlint:
    go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12

_install-rust-lint:
    rustup toolchain install "$(just --evaluate streaming::rust::fmt-toolchain)" --profile minimal --component rustfmt
    rustup component add clippy

_lint-rust +crates:
    #!/usr/bin/env bash
    set -euo pipefail
    packages=()
    for crate in "$@"; do packages+=(-p "$crate"); done
    fmt=$(just --evaluate streaming::rust::fmt-toolchain)
    cargo "+$fmt" fmt "${packages[@]}" --check
    duplicates=$(cargo tree --locked --workspace --duplicates)
    if grep -q '^nominal-api v' <<< "$duplicates"; then
        echo "Multiple nominal-api versions resolved" >&2
        echo "$duplicates" >&2
        exit 1
    fi
    cargo clippy --locked "${packages[@]}" --all-targets --all-features -- -D warnings

# Check Python formatting, types and lint rules.
check: check-format check-types check-imports

# Apply Ruff fixes.
[group('Python checks')]
fix-imports:
    uv run ruff check --fix

# Format Python files.
[group('Python checks')]
fix-format:
    uv run ruff format

# Format Python files and apply Ruff fixes.
fix: fix-format fix-imports

# Check notebook formatting.
[group('Documentation')]
check-format-notebooks:
    uv run --group docs jupytext --from myst --pipe-fmt ipynb --check "ruff format --line-length 85 --check --stdin-filename python/docs/src/examples/notebook.ipynb -" $(grep -l '^kernelspec:' python/docs/src/examples/*.md)

# Format notebook code.
[group('Documentation')]
fix-format-notebooks:
    uv run --group docs jupytext --from myst --pipe-fmt ipynb --pipe "ruff format --line-length 85 --stdin-filename python/docs/src/examples/notebook.ipynb -" $(grep -l '^kernelspec:' python/docs/src/examples/*.md)

# `--with jupyterlab` runs Jupyter from a separate environment, which doesn't see the Jupytext extensions installed in
# .venv, so the Jupyter paths point there too.
# Open SDK examples in JupyterLab.
[group('Documentation')]
notebook *args:
    JUPYTER_PATH="{{ justfile_directory() }}/.venv/share/jupyter" \
    JUPYTER_CONFIG_PATH="{{ justfile_directory() }}/.venv/etc/jupyter" \
        uv run --all-packages --all-extras --group docs --with jupyterlab jupyter lab python/docs/src/examples "$@"

# Install, test and check the Python SDK and extensions.
verify: install test check

# Include live tests in Python verification.
[group('End-to-end tests')]
verify-e2e profile: install check test (test-e2e profile)

# Build Python SDK and extension distributions.
build:
    uv build --all-packages

# Clear cached builds of the Python SDK packages.
clean:
    uv cache clean nominal nominal-tdms nominal-ibis

# Build one site (python, rust, streaming) or all.
[group('Documentation')]
[arg("site", pattern="python|rust|streaming|all")]
build-docs site="python":
    @just _build-{{site}}-docs

# Preview one site (python, rust, streaming).
[group('Documentation')]
[arg("site", pattern="python|rust|streaming")]
[arg("port", pattern="[0-9]+")]
serve-docs site="python" port="8000":
    @just _serve-{{site}}-docs {{port}}

_build-all-docs: _build-python-docs _build-rust-docs _build-streaming-docs

_build-rust-docs: rust::build-docs

_build-streaming-docs: streaming::build-docs

_serve-rust-docs port: (rust::serve-docs port)

_serve-streaming-docs port: (streaming::serve-docs port)

# Generated documentation pages and HTML are disposable.
_clean-docs:
    rm -rf python/docs/src/ref/_summaries python/docs/src/ref/generated python/docs/src/ref/exceptions.rst python/docs/_build/dirhtml

_build-python-docs: _clean-docs
    uv run --all-packages --all-extras --group docs sphinx-build -E -W --keep-going -j auto -b dirhtml -c python/docs python/docs/src python/docs/_build/dirhtml

_serve-python-docs port: _clean-docs
    uv run --all-packages --all-extras --group docs \
        sphinx-autobuild --port {{quote(port)}} -j auto -b dirhtml -c python/docs python/docs/src python/docs/_build/dirhtml \
        --watch python/docs --watch python/nominal --watch python/packages --watch CHANGELOG.md --watch CONTRIBUTING.md --watch LICENSE \
        --ignore python/docs/_build --ignore python/docs/_tests --ignore "**/__pycache__/**" \
        --ignore python/docs/src/_nominal_snippets --ignore python/docs/src/ref/_summaries --ignore python/docs/src/ref/generated \
        --ignore python/docs/src/ref/exceptions.rst \
        --re-ignore '(~|/\.?#[^/]*)$'
