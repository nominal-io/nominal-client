
# Contributing

## Justfile Setup

See the [root contributor guide](../CONTRIBUTING.md#rust) for shared Rust dependencies and workspace checks.
The [`just`](https://github.com/casey/just) recipes below cover the streaming library and its Python binding.
Run them from `streaming/` or use `just --justfile streaming/justfile <recipe>` from the repository root.
You can use `just -l` to list commands, or view the `justfile` for the specific commands.

Some common commands are as follows:

- `just install`: Installs relevant dependencies for rust and python bindings.
  - `just rust::install` or `just python::install` for language specific versions.
- `just build`: Builds rust crate and python bindings wheel.
  - `just rust::build` or `just python::build` for language specific versions
  - `just dev`: Builds rust crate and builds / installs python bindings in developer mode instead.
- `just check`: Check Rust formatting and Python linting and formatting.
  - `just rust::check` or `just python::check` for language specific versions.
- `just rust::check-dependencies` checks the two streaming crates for unused dependencies with cargo-machete 0.9.1.
- `just rust::lint` runs Clippy on both streaming crates with all targets and features enabled. Warnings fail the check.
- `just fix`: Automatically format across rust and python bindings.
  - `just rust::fix` or `just python::fix` for language specific versions.

## Rust formatting

Rust formatting uses the nightly version pinned by `fmt-toolchain` in `rust.just`.
`just install` installs it automatically; use `just rust::install` for Rust-only setup.
Then run `just rust::check` or `just rust::fix`.

## Nix Setup

A dev shell for the Rust crate is also available via nix. 

If it is your first time developing against this repo, make sure you have direnv installed and run:

```shell
direnv allow
```

Then, to get a Rust dev shell:

```shell
nix develop
```

This will spin up a minimal dev environment with some Rust utilities.

## Python bindings

The root `uv.lock` pins development tools for the SDK and the binding. Keep runtime
dependencies in [the binding manifest](py-nominal-streaming/pyproject.toml). Add a
binding test dependency from the repository root with `uv add --group streaming PACKAGE`.

Run these commands from the repository root.

```sh
just --justfile streaming/justfile python::test
just --justfile streaming/justfile python::check
just --justfile streaming/justfile python::build
```

The test recipe builds the local extension with Maturin and runs the binding tests
in `streaming/.venv`. That environment uses the SDK from this checkout. The SDK in
the root `.venv` still uses its pinned, published wheel on supported platforms.
The build recipe writes the source archive and release wheel to `streaming/dist/`.

For an interactive session, use `just --justfile streaming/justfile python::repl`.
To run a file against the local extension, build it first. Repeat the first command
after editing Rust.

```sh
just --justfile streaming/justfile python::dev
uv run --no-project --python streaming/.venv python streaming/py-nominal-streaming/examples/test_file_only.py
```

Keep exported PyO3 signatures and defaults in sync with
[the type stub](py-nominal-streaming/python/nominal_streaming/_nominal_streaming.pyi)
and the Python wrappers.

### Check the SDK with the local binding

After the binding test recipe above, use its environment to run the SDK stream tests
from the repository root. Check the import path if you are unsure which build is active.

```sh
uv run --no-project --python streaming/.venv python -c "import nominal_streaming; print(nominal_streaming.__file__)"
uv run --no-project --python streaming/.venv python -m pytest --no-cov python/tests/test_write_stream.py python/tests/core/test_write_stream_implementation.py
```

The import should point into `streaming/py-nominal-streaming/python/`.
Rebuild after Rust changes. Run `just verify-python` to check the SDK with the released wheel.
Run `just test-streaming-integration` from the root to build a candidate wheel and test
the SDK against it, or pass a wheel path to reuse an existing build.

### Check a release wheel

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
