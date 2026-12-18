# Developing nominal-video

Run these commands from the repository root. Install Rust, uv, and the
[GStreamer runtime and plugins](README.md#prerequisites-gstreamer). You also need
`pkg-config` and GStreamer development headers. On Ubuntu, install them with

```sh
sudo apt install pkg-config libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev libgstreamer-plugins-bad1.0-dev libssl-dev
```

## Rust

```sh
cargo test --manifest-path video/Cargo.toml
cargo clippy --manifest-path video/Cargo.toml --all-targets --all-features -- -D warnings
```

## Python

Use a separate environment for the SDK and the local video extension. This keeps
the published wheel in the root environment intact.

```sh
UV_PROJECT_ENVIRONMENT=video/.venv uv sync --locked --python 3.11 --no-install-package nominal-video
uv pip install --python video/.venv --reinstall-package nominal-video ./video
uv run --no-project --python video/.venv python -m pytest -c video/pyproject.toml -rs video/tests
uv run --no-project --python video/.venv python -m pytest --no-cov python/tests/experimental/test_video_stream.py
```

Repeat the install and test commands after editing the binding. To inspect the
wheel and source distribution, run `uv build --python 3.11 --out-dir video/dist video`.

The [test fixtures](tests/conftest.py) use a local media server such as MediaMTX
for WHIP and RTSP tests. They default to `http://127.0.0.1:8889/mystream/whip` and
`rtsp://127.0.0.1:8554/rtsp-source`. Set `NV_TEST_WHIP_ENDPOINT` and
`NV_TEST_RTSP_URL` to override them. Check the skip summary for missing servers,
plugins, or camera hardware.
