set windows-shell := ["powershell.exe", "-NoLogo", "-Command"]

# TODO(drake): switch away from nightly when stable rustfmt supports group_imports and imports_granularity.
fmt-toolchain := "nightly-2026-01-05"
machete-version := "0.9.1"

[private]
default:
    @just --list rust

# Install all necessary dependencies for building / running rust code
install: install-machete
    @echo "Running 'install' for Rust code"
    rustup toolchain install {{fmt-toolchain}} --profile minimal --component rustfmt
    cargo fetch

# Install the pinned Cargo subcommand used by the dependency check.
install-machete:
    cargo install cargo-machete --version {{machete-version}} --locked

# Lint the streaming library and Python binding with all targets and features enabled.
lint:
    cargo clippy -p nominal-streaming -p py-nominal-streaming --all-targets --all-features --locked -- -D warnings

# Check the streaming crates for unused dependencies.
check-dependencies:
    cargo machete

# Build the streaming library.
build:
    @echo "Running 'build' for Rust code"
    cargo build -p nominal-streaming --locked

# Check formatting for both streaming crates.
check:
    @echo "Running 'check' for Rust code"
    cargo +{{fmt-toolchain}} fmt -p nominal-streaming -p py-nominal-streaming --check

# Format both streaming crates.
fix:
    @echo "Running 'fix' for Rust code"
    cargo +{{fmt-toolchain}} fmt -p nominal-streaming -p py-nominal-streaming

# Clean rust-based build artifacts
clean:
    @echo "Running 'clean' for Rust code"
    cargo clean -p nominal-streaming -p py-nominal-streaming

# Run both Rust test suites.
test: test-core test-binding

# Exercise the library, examples and doctests without a Python toolchain.
test-core:
    cargo test --locked -p nominal-streaming --all-targets --all-features
    cargo test --locked -p nominal-streaming --doc --all-features

# Run the PyO3 crate's Rust tests.
test-binding:
    cargo test --locked -p py-nominal-streaming --all-features
