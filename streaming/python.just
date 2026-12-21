set windows-shell := ["powershell.exe", "-NoLogo", "-Command"]

# Keep the checkout's native module out of the SDK's environment.
export UV_PROJECT_ENVIRONMENT := source_directory() / ".venv"
run := "uv run --project .. --no-sync"
tools := "uv run --directory py-nominal-streaming --project ../.. --only-group dev --locked"
mypy := tools + " --only-group streaming mypy"

[private]
default:
    @just --list python

# Install the SDK and local binding together.
install: dev

# Build the source archive and wheel from the Maturin package.
build:
    uv build --out-dir dist py-nominal-streaming

# Rebuild native code incrementally and install the local binding.
dev profile="dev":
    uv sync --project .. --locked --no-group sdk --group streaming --no-install-package nominal-streaming
    {{run}} maturin develop --uv --locked --profile {{quote(profile)}} --manifest-path py-nominal-streaming/Cargo.toml

# Start Python with the local SDK and native binding.
repl: dev
    {{run}} python

# Type-check the binding source and stubs.
check-types:
    {{mypy}}

# Check all supported Python versions.
check-types-all:
    {{mypy}} --python-version 3.15
    {{mypy}} --python-version 3.14
    {{mypy}} --python-version 3.13
    {{mypy}} --python-version 3.12
    {{mypy}} --python-version 3.11

# Check formatting without changing files.
check-format:
    {{tools}} ruff format --check

# Check imports and lint the binding with Ruff.
check-imports:
    {{tools}} ruff check

# Check formatting, types and lint rules.
check: check-format check-types check-imports

# Apply Ruff fixes, including import sorting.
fix-imports:
    {{tools}} ruff check --fix

# Format the binding with Ruff.
fix-format:
    {{tools}} ruff format

# Apply formatting and lint fixes.
fix: fix-format fix-imports

# Run the binding suite against a fresh build of this checkout.
test: dev
    {{run}} python -m unittest discover -s py-nominal-streaming/tests -v

# Test the SDK stream adapter with this checkout's extension.
test-sdk: dev
    {{run}} python -m pytest --no-cov ../python/tests/test_write_stream.py ../python/tests/core/test_write_stream_implementation.py

# Clear only cached builds of the binding.
clean:
    uv cache clean nominal-streaming

# Build a candidate stable-ABI wheel using the workspace's locked Maturin.
build-wheel output="dist":
    uv run --isolated --project .. --locked --only-group bindings --python 3.11 maturin build \
        --release --locked --out {{quote(output)}} --manifest-path py-nominal-streaming/Cargo.toml -i python

# Exercise an exact wheel without using the editable development binding.
[no-cd, positional-arguments]
test-wheel wheel version="3.11":
    #!/usr/bin/env bash
    set -euo pipefail
    scratch=$(mktemp -d)
    trap 'rm -rf "$scratch"' EXIT
    export UV_PROJECT_ENVIRONMENT="$scratch/venv"
    python="$UV_PROJECT_ENVIRONMENT/bin/python"
    uv venv --python "$2" "$UV_PROJECT_ENVIRONMENT"
    uv pip install --python "$python" "$1"
    cd {{quote(source_directory())}}/py-nominal-streaming
    "$python" -I tests/check_wheel.py

    # Add the locked test tools without replacing the installed wheel.
    uv sync --project ../.. --locked --inexact --only-group dev --only-group streaming --python "$2"
    "$python" -I -m unittest discover -s tests -v
    "$python" -I -m mypy
    "$python" -I -m mypy --strict tests/typing/batch_inputs.py
