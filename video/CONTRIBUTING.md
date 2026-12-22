# Developing nominal-video

Run these commands from the repository root. Install Rust, uv, and the
[GStreamer runtime and plugins](README.md#prerequisites-gstreamer). You also need
`pkg-config` and GStreamer development headers. On Ubuntu, install them with

```sh
sudo apt install pkg-config libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev libgstreamer-plugins-bad1.0-dev libssl-dev
```

Run `just video::verify` for lint and tests together. Use `just video::check` for
Ruff, Rust formatting and Clippy, or `just video::check-python` for the Python
files alone. Only the Python lint command works without the native prerequisites.
See the [root lint setup](../CONTRIBUTING.md#linting) for the pinned Rust tools.

## Rust

`nominal_video` inherits dependencies from the root Cargo workspace. Run the
following checks for video alone. The default `cargo build` skips video.

```sh
cargo test --locked -p nominal_video
cargo clippy --locked -p nominal_video --all-targets --all-features -- -D warnings
```

Run `just video::package-crate` from a clean checkout to build the Rust archive.
Cargo resolves the package without workspace paths and compiles the archive
under `target/package/`. To also rehearse the registry checks without uploading,
run `cargo publish --dry-run --locked --registry crates-io -p nominal_video`.

## Python

Run `just video::test` to rebuild the extension and run the Rust, Python and SDK
video tests. The recipe uses the root `uv.lock` and `Cargo.lock` and installs the
SDK and local binding into `video/.venv`. To include the local binding in the root SDK
environment, run `just install-video`.

To run one test file, rebuild after editing Rust and use the same environment.
`--no-sync` keeps uv from removing the local binding.

```sh
just video::dev
UV_PROJECT_ENVIRONMENT=video/.venv uv run --no-sync python -m pytest -c video/pyproject.toml -rs video/tests/test_options.py
```

The [test fixtures](tests/conftest.py) use a local media server such as MediaMTX
for WHIP and RTSP tests. They default to `http://127.0.0.1:8889/mystream/whip` and
`rtsp://127.0.0.1:8554/rtsp-source`. Set `NV_TEST_WHIP_ENDPOINT` and
`NV_TEST_RTSP_URL` to override them. Check the skip summary for missing servers,
plugins, or camera hardware. Set `NV_TEST_REQUIRE_MEDIA=1` to fail if the
media server is unavailable or the RTSP source cannot start.

## Building wheels

Run `just video::build` from the repository root to build a source archive and
a wheel for the current platform in `video/dist/`. Both wheel commands use
the `video-release` Cargo profile selected in [pyproject.toml](pyproject.toml)
for link-time optimization and symbol stripping.

For a Linux release wheel, run `just video::build-linux-wheel` on Ubuntu 22.04
with the development libraries above. The recipe uses the locked Maturin
version and writes a `manylinux_2_35` wheel to `video/dist/`. It skips auditwheel
repair because the host provides GStreamer. Build on the glibc 2.35 baseline
so the wheel does not require a newer glibc than its tag promises.

With Maturin already on `PATH`, you can also run
`bash video/packaging/build-linux-wheel.sh` from the repository root or
`bash packaging/build-linux-wheel.sh` from `video/`.

### Candidate checks

On pull requests to main and pushes to main, SDK checks select a single Linux
x86-64 wheel for changes to video, the SDK video adapter, the shared SDK
exceptions module or shared build inputs. Changes affecting the Rust crate
also run `just video::test-rust` in parallel. Python SDK jobs install the same Linux wheel
alongside the streaming wheel from this checkout.

Ubuntu 22.04 and 24.04 download the same wheel and run their tests in parallel.
Both verify the installed wheel and run the SDK adapter tests. On PRs, Ubuntu
22.04 checks imports, a timestamped frame round trip, file encoding and the
GStreamer 1.20 overlay fallback. Main pushes and manual rehearsals run the
full binding suite on 22.04. Ubuntu 24.04 always runs the full suite with a
required WHIP publisher and RTSP reader. Physical camera tests still need
a runner with `/dev/video0`.

To check a local build, keep exactly one wheel in `video/dist/` and run
`just video::test-wheel manylinux_2_35_x86_64` with its platform tag.
Append `smoke` to run the shorter compatibility suite. The default is `full`.
The recipe uses a temporary Python 3.11 environment outside the checkout.
It compares the installed extension, Python wrappers and type stubs with the
wheel before running pytest. Both recipes ignore `PYTEST_ADDOPTS` so local
test filters cannot silently narrow CI coverage.
Set `NV_TEST_REQUIRE_MEDIA=1` to require both endpoints described above.

For coordinated releases, first install the staged SDK with its video extra
and the staged wheels using normal dependency resolution. Activate that test
environment with pytest and pytest-cov available. From the root, run
`just video::test-installed PLATFORM_TAG WHEEL_PATH` to test the installed
packages without modifying the environment. The standalone `test-wheel` recipe allows
a version ahead of the SDK pin. Shared SDK checks enforce the pin.

### Rehearsing the four wheels

In GitHub Actions, select **Video wheel rehearsal** and run it on the branch
you want to test. From the repository root, the equivalent command is
`gh workflow run video-wheels.yml --ref BRANCH`.

The manual run tests the installed SDK and wheel on Python 3.11 for Linux
x86-64 and ARM64, macOS ARM64 and Windows x86-64. Ubuntu 24.04 downloads the
wheels built on 22.04 and exercises WHIP and RTSP with a local MediaMTX server.
The desktop builds use `just video::build-desktop-wheel` with the locked
Maturin and Cargo dependencies. Check all build and test jobs before using
the four Actions artifacts for validation.
The rehearsal does not publish packages or create releases.

### Staging for a coordinated release

The shared coordinator can call [video-package.yml](../.github/workflows/video-package.yml)
with its full main commit and planned Cargo version. The workflow checks the
five `video-input-*` artifacts and returns a single `video-packages-<sha>`
bundle. It contains the crate, four wheels and `manifest.json`. The outputs
are `artifact-id`, `artifact-name`, `manifest` and `manifest-sha256`.

Each producer records its checkout SHA and package digest. Both Linux test
jobs verify the record before installing a wheel. The collector checks all
five records against the planned revision and downloaded files.
The inline manifest and `manifest.json` contain identical UTF-8 bytes with
no trailing newline. Verify those bytes against `manifest-sha256` and check
each filename, size and digest before installation.

For promotion retries, download the original bundle by artifact ID. The
coordinator owns staged dependency installation, approval and publishing.

### Rehearse the release handoff

Use **Rehearse video release** on `main` after the SDK video extra and
`video/Cargo.toml` agree. From a checkout of that revision, run

```sh
version=$(uv run --no-project --python 3.11 python -c '
import tomllib
from pathlib import Path
print(tomllib.loads(Path("video/Cargo.toml").read_text())["package"]["version"])
')
gh workflow run video-release.yml --ref main -f version="$version"
```

The version is an assertion, not an override. The run packages the exact
main commit, tests the four wheels and downloads the resulting bundle by
artifact ID. It checks the manifest digest, package identities and archived
Cargo lock before installing the Linux x86-64 wheel with a non-editable SDK.
Streaming builds from the same checkout. This checks the video handoff only.
A coordinated release must also test all selected SDK and native wheels together.

Two optional inputs add checks to the same run.

- `-f live=true` uses the staging credentials to send a test pattern in two
  sessions. It requires WHIP credential refresh and verifies that the segments
  land in one series. The fixture archives its temporary dataset. This does
  not exercise a physical camera or an unexpected network disconnect.
- `-f registries=true` compares the bundle with crates.io and PyPI. Use it for
  a new version or an exact retry. A rebuild of a version already published by
  the legacy repository can legitimately differ and will fail this check.
  A missing version may reflect registry lag. Recheck before promotion.

Save the run URL, artifact ID, main SHA and manifest digest from the summary.
To repeat acceptance, rerun only **Verify and install the staged bundle** in
the original run. A new dispatch rebuilds the packages. Stop if the original
artifact is unavailable or any hash differs.

The rehearsal cannot push tags, publish files or create GitHub Releases.
Keep the legacy publisher active until the coordinator verifies the exact
main commit and the staged SDK installation, establishes ownership of
`nominal_video` on crates.io and transfers PyPI trust for `nominal-video`.
Only the coordinator should create `video-vX.Y.Z` and attach the verified
assets after confirming both registries.
