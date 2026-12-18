# Shared by rust/client and streaming. Both resolve their docs group from the root lock.
docs := 'uv run --locked --isolated --only-group ' + docs-group + ' --python ">=3.12"'
sphinx := 'python -m sphinx -E -W --keep-going -b dirhtml docs docs/_build/dirhtml'

# sphinx-rustdoc reads Rust 1.98 JSON. Sphinx starts Cargo and rustdoc via PATH.

# Build the site with the locked tools.
[env("PATH", parent_directory(`rustup which --toolchain 1.98.1 cargo`) + PATH_VAR_SEP + env_var("PATH"))]
build-docs:
    {{docs}} {{sphinx}}

# Preview local changes, including edits to the API sources.
[env("PATH", parent_directory(`rustup which --toolchain 1.98.1 cargo`) + PATH_VAR_SEP + env_var("PATH"))]
[arg("port", pattern="[0-9]+")]
serve-docs port="8000":
    {{docs}} sphinx-autobuild -E -b dirhtml --port {{port}} docs docs/_build/dirhtml \
        {{docs-watch}} --ignore docs/ref/rust --ignore docs/ref/cli --ignore docs/ref/python

# Keep the opt-in build against upstream main separate from the default locked build.
newest := '--with "nominal-sphinx-theme @ git+https://github.com/nominal-io/nominal-sphinx-theme@main" --with "sphinx-rustdoc @ git+https://github.com/nominal-io/sphinx-rustdoc@main" --refresh-package nominal-sphinx-theme --refresh-package sphinx-rustdoc'
fallback := "Building with the newest theme and sphinx-rustdoc failed; building with the ones uv.lock pins"

# Try the latest theme and renderer, falling back to the lockfile.
[unix]
build-docs-newest:
    {{docs}} {{newest}} {{sphinx}} || { echo "{{fallback}}"; {{docs}} {{sphinx}}; }

# Try the latest theme and renderer, falling back to the lockfile.
[windows]
build-docs-newest:
    {{docs}} {{newest}} {{sphinx}}; if (-not $?) { Write-Host "{{fallback}}"; {{docs}} {{sphinx}} }
