# Streaming development

Run the commands below at the repository root. Use `just --list streaming` for the
library and binding, `just --list streaming rust` for Cargo tasks, and
`just --list streaming python` for Python tasks.

Run `just streaming::install` to install Taplo, cargo-machete, the pinned nightly
rustfmt and the local Python binding. For Rust-only work, `just streaming::rust::install`
skips the binding and Taplo.

- `just streaming::test` tests both crates, the local extension and its Python SDK adapter.
- `just streaming::verify` also runs rustfmt, Clippy, Taplo, Ruff and mypy.
- `just streaming::fix` applies Rust, Python and TOML formatting fixes.
- `just streaming::rust::check-dependencies` checks for unused dependencies with cargo-machete.

The [root contributor guide](../CONTRIBUTING.md#rust) covers shared dependencies and
commands that exercise the Rust SDK and CLI as well.

## Nix shell

The optional Nix shell lives in `streaming/`. Run the following commands there.

Use `nix develop` to open the shell. If you use direnv, review `.envrc` before
running `direnv allow`.

## Python bindings

The root `uv.lock` pins development tools for the SDK and the binding. Keep runtime
dependencies in [the binding manifest](py-nominal-streaming/pyproject.toml). Add a
binding test dependency from the repository root with `uv add --group streaming PACKAGE`.

Run these commands from the repository root.

```sh
just streaming::python::test
just streaming::python::check
just streaming::python::build
```

The test recipe builds the extension with Maturin and runs the binding tests in
`streaming/.venv`. This environment uses the SDK from the checkout. The root
`.venv` keeps the SDK's published wheel on supported platforms.
The build recipe writes the source archive and release wheel to `streaming/dist/`.

For an interactive session, use `just streaming::python::repl`.
To run a file against the local extension, build it first. Repeat the first command
after editing Rust.

```sh
just streaming::python::dev
uv run --no-project --python streaming/.venv python streaming/py-nominal-streaming/examples/test_file_only.py
```

Keep exported PyO3 signatures and defaults in sync with
[the type stub](py-nominal-streaming/python/nominal_streaming/_nominal_streaming.pyi)
and the Python wrappers.

### Check the SDK with the local binding

Run `just streaming::python::test-sdk` to rebuild the extension and run the SDK stream
tests against it. This is also part of `just streaming::test`. To confirm which build
is active, check that the import points into `streaming/py-nominal-streaming/python/`.

```sh
uv run --no-project --python streaming/.venv python -c "import nominal_streaming; print(nominal_streaming.__file__)"
```

Run `just verify` to compare with the published wheel on supported platforms.

### Test an installed wheel

On Linux or macOS, use the same commands as CI. Build once, then pass the exact
wheel path under `streaming/dist/` and a Python version (3.11–3.15).

```sh
just streaming::python::build-wheel
just streaming::python::test-wheel WHEEL 3.11
```

Each run checks the installed module without NumPy, adds the locked test dependencies
and runs the binding tests and type checks in a temporary environment. It leaves both
development environments alone.

### Smoke-test a release wheel

For packaging changes, use the wheel from the build recipe above. Replace `WHEEL`
with the exact path under `streaming/dist/` and `VENV` with a fresh environment path.
Run the check before installing NumPy.

```sh
uv venv --python 3.11 VENV
uv pip install --python VENV WHEEL
uv run --no-project --python VENV python -I streaming/py-nominal-streaming/tests/check_wheel.py
```

The check verifies the import comes from the installed wheel and writes points
using both integer and string timestamps.
