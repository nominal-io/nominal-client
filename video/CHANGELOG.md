# Changelog for nominal-video

> **Experimental** — this library is under active development. APIs may change between releases.

Stream, proxy, and route video from any source to any sink.

```
pip install nominal-video
```

On Apple silicon, the macOS wheel requires macOS 15 or later.

For documentation, visit [docs.nominal.io](https://docs.nominal.io).

## [0.2.3](https://pypi.org/project/nominal-video/0.2.3/) - 2026-12-07

### Added

- require Python 3.11 or newer

## [0.2.2](https://pypi.org/project/nominal-video/0.2.2/) - 2026-12-07

### Added

- expose Python video bindings under nominal.video

## [0.2.1](https://pypi.org/project/nominal-video/0.2.1/) - 2026-12-07

### Fixed

- handle stream and sink failures during frame sends
- display release notes on the PyPI release page

## [0.2.0](https://pypi.org/project/nominal-video/0.2.0/) - 2026-12-07

- Released `nominal-video` under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
  The previous PyPI release (0.1.11) was marked proprietary.
- Declared `Apache-2.0` in the Rust crate and Python wheel metadata. Each wheel
  includes the full `LICENSE` and Nominal’s `NOTICE` file. GStreamer and its
  plugins retain their respective licenses.

## [0.1.11](https://pypi.org/project/nominal-video/0.1.11/) - 2026-11-24

- Added `refresh_credentials` to `Sink.whip()`. After an HTTP 401 or 403, the
  stream can request a new endpoint and token and retry the offer once. Without
  a callback, or if the new credentials are rejected, the stream reports the error.
- Rust callers can create camera sources from GStreamer device handles, customize
  pipeline construction with `CreatePipeline`, and pass owned byte buffers
  implementing `AsRef<[u8]>` to `send_frame` and `send_encoded`.

## [0.1.10](https://pypi.org/project/nominal-video/0.1.10/) - 2026-05-19

- Added low-latency, balanced, and high-quality H.264 encoder profiles.
  Low latency is the default.
- Added platform-specific H.264 encoder fallbacks when `x264enc` is unavailable.
- Image-sequence sources now stage files using hard links, removing the need
  for permission to create symbolic links on Windows.

## [0.1.9](https://pypi.org/project/nominal-video/0.1.9/) - 2026-04-03

- Added screen capture with `Src.display(monitor_index=0)`. On Linux it uses
  X11. On macOS the calling application needs Screen Recording permission.

## [0.1.8](https://pypi.org/project/nominal-video/0.1.8/) - 2026-04-02

- A stream can send one source to multiple sinks, such as a WHIP endpoint and
  a recording. Sinks share an encoder, and a failed branch can reconnect while
  the other sinks keep running.
- Added `Sink.app_encoded()` and `recv_encoded()` to read encoded frames and
  their capture timestamps in Python.

## [0.1.7](https://pypi.org/project/nominal-video/0.1.7/) - 2026-03-21

- Fixed frame-rate conversion with the `fps` option so it starts at the first
  input frame’s timestamp.

## [0.1.6](https://pypi.org/project/nominal-video/0.1.6/) - 2026-03-20

- WHIP streams detect lost peers sooner. The `disconnect_grace_s` reconnect
  option lets a brief disconnection recover before the pipeline is rebuilt.

## [0.1.5](https://pypi.org/project/nominal-video/0.1.5/) - 2026-03-16

- Replaced `Stream.start()` and `stop()` with `Stream(...)`, `open()`, and
  `close()`. Python callers can also use `with Stream(...) as stream` to open
  and close a stream automatically, or call `restart()` to reopen it.

## [0.1.4](https://pypi.org/project/nominal-video/0.1.4/) - 2026-03-15

- Added `transcode=True` so encoded sources can be decoded, resized, cropped,
  or overlaid before re-encoding.
- Added WHIP congestion control to adjust the video bitrate in response to
  receiver feedback.

## [0.1.3](https://pypi.org/project/nominal-video/0.1.3/) - 2026-03-14

- Packaged Python type stubs alongside the extension so editors can discover
  its API and provide autocomplete.

## [0.1.2](https://pypi.org/project/nominal-video/0.1.2/) - 2026-03-14

- Added support for GStreamer 1.20 on Ubuntu 22.04. Wheel users can install
  the runtime packages listed in the installation instructions.

## [0.1.1](https://pypi.org/project/nominal-video/0.1.1/) - 2026-03-13

- Added a PyPI project description with the install command and a link to
  the documentation.

## [0.1.0](https://pypi.org/project/nominal-video/0.1.0/) - 2026-03-13

- First PyPI release. Python callers could capture video from cameras, files,
  RTSP, UDP, or application buffers and stream it over WHIP, send it over UDP,
  or record it to a file.
- Published wheels for Linux x86-64 and ARM64, Apple silicon, and Windows x86-64.
