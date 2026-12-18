# Video library and Python binding. List with `just --list video`.
mod video 'video/justfile'

set positional-arguments := true

# Default command is no subcommand given to list available commands
default:
    @just --list

# development install with dependencies
install:
    uv sync --all-packages --all-extras

# Execute the python CLI
cli *args='--help':
    uv run nom "$@"

# Enter into the python interpreter with all dependencies loaded
python *args:
    uv run python "$@"

# run unit tests
test:
    uv run pytest

# Exercise the local native streaming wheel through the Python SDK.
test-streaming-integration *wheel:
    uv run --no-project --python ">=3.11" python ci/test-streaming-integration.py "$@"

# run e2e tests using a named Nominal profile (preferred)
test-e2e profile:
    uv run pytest python/tests/e2e --profile {{ profile }} --no-cov -v

# run e2e tests using a raw auth token
test-e2e-token token:
    uv run pytest python/tests/e2e --auth-token {{ token }} --no-cov -v

# run migration e2e tests using named Nominal profiles (source is prod, dest is staging)
test-e2e-migration source-profile dest-profile:
    uv run pytest python/tests/e2e/migration \
        --source-profile {{ source-profile }} \
        --dest-profile {{ dest-profile }} \
        --no-cov -v

# check static typing
check-types:
    uv run mypy

# check static typing across all supported python versions
check-types-all:
    uv run mypy --python-version 3.15
    uv run mypy --python-version 3.14
    uv run mypy --python-version 3.13
    uv run mypy --python-version 3.12
    uv run mypy --python-version 3.11

# check code formatting | fix with `just fix-format`
check-format:
    uv run ruff format --check

# check import ordering | fix with `just fix-imports`
check-imports:
    uv run ruff check

# Lint affected packages. Use --all for every package or --explain to inspect the plan.
lint *args:
    uv run --no-project --python '>=3.11' python ci/affected.py --lint "$@"

_lint-python:
    uv lock --check
    just check-format check-imports

_lint-binding:
    just --justfile streaming/justfile python::check-format python::check-imports

_lint-video:
    uv run --locked ruff check --config video/pyproject.toml video

_lint-toml:
    just --justfile streaming/justfile check-toml

_lint-dependencies:
    just --justfile streaming/justfile rust::check-dependencies

_actionlint:
    go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12

_install-rust-lint:
    rustup toolchain install "$(just --justfile streaming/rust.just --evaluate fmt-toolchain)" --profile minimal --component rustfmt
    rustup component add clippy

_lint-rust +crates:
    #!/usr/bin/env bash
    set -euo pipefail
    packages=()
    for crate in "$@"; do packages+=(-p "$crate"); done
    fmt=$(just --justfile streaming/rust.just --evaluate fmt-toolchain)
    cargo "+$fmt" fmt "${packages[@]}" --check
    duplicates=$(cargo tree --locked --workspace --duplicates)
    if grep -q '^nominal-api v' <<< "$duplicates"; then
        echo "Multiple nominal-api versions resolved" >&2
        echo "$duplicates" >&2
        exit 1
    fi
    cargo clippy --locked "${packages[@]}" --all-targets --all-features -- -D warnings

# run all static analysis checks
check: check-format check-types check-imports

# fixes out-of-order imports (note: mutates the code)
fix-imports:
    uv run ruff check --fix

# fixes code formatting (note: mutates the code)
fix-format:
    uv run ruff format

# fix imports and formatting
fix: fix-format fix-imports

# check the code in docs notebooks with ruff format | fix with `just fix-format-notebooks`
check-format-notebooks:
    uv run --group docs jupytext --from myst --pipe-fmt ipynb --check "ruff format --line-length 85 --check --stdin-filename python/docs/src/examples/notebook.ipynb -" $(grep -l '^kernelspec:' python/docs/src/examples/*.md)

# format the code in docs notebooks with ruff format (note: mutates the notebooks)
fix-format-notebooks:
    uv run --group docs jupytext --from myst --pipe-fmt ipynb --pipe "ruff format --line-length 85 --stdin-filename python/docs/src/examples/notebook.ipynb -" $(grep -l '^kernelspec:' python/docs/src/examples/*.md)

# open the docs notebooks in JupyterLab; open one with Open With → Jupytext Notebook
# `--with jupyterlab` runs Jupyter from a separate environment, which doesn't see the Jupytext extensions installed in
# .venv, so the Jupyter paths point there too.
notebook *args:
    JUPYTER_PATH="{{ justfile_directory() }}/.venv/share/jupyter" \
    JUPYTER_CONFIG_PATH="{{ justfile_directory() }}/.venv/etc/jupyter" \
        uv run --all-packages --all-extras --group docs --with jupyterlab jupyter lab python/docs/src/examples "$@"

# Verify the Python SDK and extension packages.
verify-python: install test check

# Verify all workspace crates. Video requires the GStreamer development libraries.
verify-rust:
    cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
    cargo test --locked --workspace --all-targets
    cargo test --locked --workspace --doc

# Verify both SDKs and the Python consumer against a locally built streaming wheel.
verify: verify-python verify-rust test-streaming-integration

# run all tests and checks, including e2e tests
verify-e2e profile: install check test (test-e2e profile)

# build all workspace packages
build:
    uv build --all-packages

# clean up uv environments
clean:
    uv cache clean

# Build one documentation site (python, rust, streaming) or all three.
[arg("site", pattern="python|rust|streaming|all")]
build-docs site="python":
    @just _build-{{site}}-docs

# Preview one site at http://127.0.0.1:8000 or choose a different port.
[arg("site", pattern="python|rust|streaming")]
[arg("port", pattern="[0-9]+")]
serve-docs site="python" port="8000":
    @just _serve-{{site}}-docs {{port}}

_build-all-docs: _build-python-docs _build-rust-docs _build-streaming-docs

_build-rust-docs:
    just --justfile rust/client/justfile build-docs

_build-streaming-docs:
    just --justfile streaming/justfile build-docs

_serve-rust-docs port:
    just --justfile rust/client/justfile serve-docs {{quote(port)}}

_serve-streaming-docs port:
    just --justfile streaming/justfile serve-docs {{quote(port)}}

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

# Run affected checks locally. Pass --explain to see path decisions or --base REF for a stacked PR.
verify-changed *args:
    uv run --no-project --python '>=3.11' python ci/affected.py --run "$@"
