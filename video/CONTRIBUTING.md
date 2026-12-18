# Developing nominal-video

Run these commands from the repository root. Install Rust, uv, and the
[GStreamer runtime and plugins](README.md#prerequisites-gstreamer). You also need
`pkg-config` and GStreamer development headers. On Ubuntu, install them with

```sh
sudo apt install pkg-config libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev libgstreamer-plugins-bad1.0-dev libssl-dev
```

## Rust

`nominal_video` inherits dependencies from the root Cargo workspace. Run the
following checks for video alone. The default `cargo build` skips video.

```sh
cargo test --locked -p nominal_video
cargo clippy --locked -p nominal_video --all-targets --all-features -- -D warnings
```

## Python

Run `just video::test` to rebuild the extension and run the Rust, Python and SDK
video tests. The recipe uses the root `uv.lock` and `Cargo.lock` and installs the
SDK and local binding into `video/.venv`. The root SDK environment keeps its
published wheel.

To run one test file, rebuild after editing Rust and use the same environment.
`--no-sync` keeps uv from removing the local binding.

```sh
just video::dev
UV_PROJECT_ENVIRONMENT=video/.venv uv run --no-sync python -m pytest -c video/pyproject.toml -rs video/tests/test_options.py
```

Run `just video::build` to create the source archive and release wheel under
`video/dist/`. The `video-release` Cargo profile enables link-time optimization
and strips symbols for this wheel.

The [test fixtures](tests/conftest.py) use a local media server such as MediaMTX
for WHIP and RTSP tests. They default to `http://127.0.0.1:8889/mystream/whip` and
`rtsp://127.0.0.1:8554/rtsp-source`. Set `NV_TEST_WHIP_ENDPOINT` and
`NV_TEST_RTSP_URL` to override them. Check the skip summary for missing servers,
plugins, or camera hardware.
