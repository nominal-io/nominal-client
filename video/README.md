# nominal-video

Stream, proxy, and route video from any source to any sink.

## Prerequisites: GStreamer

**macOS 15+ (Apple silicon):**
```bash
brew install gstreamer gst-plugins-base gst-plugins-good gst-plugins-bad gst-plugins-ugly libnice-gstreamer
```

**Linux (Debian/Ubuntu 22.04+):**

```bash
sudo apt install \
  gstreamer1.0-plugins-base gstreamer1.0-plugins-good \
  gstreamer1.0-plugins-bad gstreamer1.0-plugins-ugly \
  gstreamer1.0-libav gstreamer1.0-nice gstreamer1.0-x libssl3
```

## Install

The Python package requires Python 3.11 or later.

```bash
pip install nominal-video
```

The public Python package is `nominal.video`. If you use `import nominal_video as nv`,
change it to `import nominal.video as nv`. The legacy import emits a warning and will
be removed by **March 7, 2027**. VS Code with Pylance marks every legacy class and
`nominal_video.h264_encoder` as deprecated. Both import paths return the same objects
at runtime. Use `nominal.video` in type annotations too, since type checkers treat
the legacy class names as distinct subclasses. To flag the import line in an editor
that runs Ruff, add this to your project's `pyproject.toml`:

```toml
[tool.ruff.lint]
extend-select = ["TID251"]

[tool.ruff.lint.flake8-tidy-imports.banned-api]
"nominal_video".msg = "Use nominal.video. The old import will be removed by March 7, 2027."
```

## Quick start

```python
import nominal.video as nv

stream = nv.Stream(
    nv.Src.camera(),
    nv.Sink.whip(endpoint="https://...", token="..."),
)
stream.open()
stream.run(seconds=30)
stream.close()
```

`stream.open()` builds and starts the pipeline. `stream.run()` blocks until the stream ends or is interrupted. `stream.run(seconds=10)` blocks for at most 10 seconds. `stream.close()` sends EOS, waits for the pipeline to flush, then tears down.

`Stream` is also a context manager — `__enter__` calls `open()` and `__exit__` calls `close()`:

```python
with nv.Stream(nv.Src.camera(), nv.Sink.whip(endpoint="https://...", token="...")) as stream:
    stream.run(seconds=30)
```

## How it works

nominal-video connects a source to a sink and handles everything in between. The key concept is whether the source delivers **raw** or **encoded** video:

- **Raw sources** (`Src.camera`, `Src.test`, `Src.app`, `Src.app_image`, `Src.file`, `Src.images`) — nominal-video encodes the video using the codec and options you specify.
- **Encoded sources** (`Src.udp_rtp`, `Src.udp_mpegts`, `Src.rtsp`, `Src.custom`, `Src.app_encoded`) — the video is already compressed. nominal-video passes it through without re-encoding, so `resolution`, `overlay`, `fps`, and `bitrate` in `StreamOptions` have no effect. Set `transcode=True` in `StreamOptions` to decode and re-encode the video with those options.

Absolute wall-clock timestamps (`ReferenceTimestampMeta`, nanoseconds) are attached to every buffer and forwarded through the entire pipeline. On the UDP/RTP path they are carried as an NTP-64 header extension. `recv_frame()` exposes this as `frame.timestamp_ns`.

## Sources

| Constructor | Description |
|---|---|
| `Src.test()` | GStreamer test pattern |
| `Src.camera(device_index=0, resolution=None)` | Local camera (`/dev/video0` on Linux, AVFoundation on macOS) |
| `Src.udp_rtp(port)` | Receive RTP over UDP |
| `Src.udp_mpegts(port)` | Receive MPEG-TS over UDP |
| `Src.rtsp(url)` | Pull from RTSP stream |
| `Src.file(location, start_ns=None)` | Play from a video file (MP4, MKV, etc.) |
| `Src.images(path, fps, start_ns=None)` | Stream a directory of PNG/JPEG images at the given framerate |
| `Src.app(width, height, format="RGB", auto_timestamp=True)` | Push raw pixel frames from Python |
| `Src.app_encoded(codec=Codec.H264)` | Push pre-encoded frames from Python (H.264, H.265, or AV1) — skips encoding |
| `Src.app_image(format)` | Push JPEG or PNG image bytes from Python (`ImageFormat.Jpeg` or `ImageFormat.Png`) — decoded automatically |
| `Src.display(monitor_index=0)` | Capture the screen (see [note on macOS permissions](#srcdisplay-on-macos)) |
| `Src.custom(description)` | Arbitrary GStreamer bin ending with a parser (e.g. `h264parse`) |

### `Src.display` platform notes

**macOS:** Screen capture requires **Screen Recording** permission. Grant this to whatever application is running your Python script (e.g. Terminal, iTerm2, VS Code, PyCharm) in **System Settings → Privacy & Security → Screen Recording**. Without this, the pipeline will fail to capture the screen.

**Linux:** Only X11 sessions are supported. Wayland is not yet supported and will raise an error.

## Sinks

| Constructor | Description |
|---|---|
| `Sink.whip(endpoint, token=None, stun_server=None, refresh_credentials=None)` | Stream via WebRTC (WHIP) |
| `Sink.udp_rtp(host, port)` | Send RTP over UDP |
| `Sink.udp_mpegts(host, port)` | Send MPEG-TS over UDP |
| `Sink.file(location)` | Record to MP4 file |
| `Sink.display()` | Show video in a window |
| `Sink.app(format="RGB")` | Pull raw frames into Python |
| `Sink.app_encoded()` | Pull encoded frames (H.264/H.265/AV1 NAL units) into Python |
| `Sink.fake()` | Discard output (testing) |

## StreamOptions

```python
stream = nv.Stream(
    src,
    sink,
    nv.StreamOptions(
        codec=nv.Codec.H264,          # H264 (default), H265, or AV1
        bitrate=4000,                 # encoding bitrate in kbps
        resolution=None,              # e.g. "1280x720" — rescale before encoding
        overlay=False,                # draw a timestamp overlay on the video
        fps=None,                     # cap framerate, e.g. 30
        keyframe_interval=30,         # frames between keyframes
        encoder_profile=nv.EncoderProfile.LowLatency,  # LowLatency (default), Balanced, or HighQuality
        flip=None,                    # FlipMode.Horizontal/Vertical/Rotate90/Rotate180/Rotate270
        crop=None,                    # Crop(top=0, bottom=0, left=0, right=0) — pixels to remove
        reconnect=nv.ReconnectOptions(
            retry_delay_s=2.0,        # seconds to wait between rebuild attempts
            max_retries=None,         # max attempts before giving up; None = retry forever
            disconnect_grace_s=2.0,   # (WHIP only) seconds WHIP may stay disconnected before rebuild
        ),
        transcode=False,              # decode + re-encode encoded sources so options above take effect
        congestion_control=True,      # adjust bitrate on packet loss/PLI (WHIP only)
    ),
)
```

`bitrate`, `resolution`, `overlay`, `fps`, `flip`, and `crop` only apply to raw sources. For encoded sources (`Src.udp_rtp`, `Src.udp_mpegts`, `Src.rtsp`, `Src.custom`, `Src.app_encoded`) set `transcode=True` to decode and re-encode so these options take effect.

Use `udp_rtp` when both ends are nominal-video. Use `udp_mpegts` to interoperate with external systems (ffmpeg, VLC, hardware encoders, GoPros).

### Encoder profile

`encoder_profile` tunes the H.264 encoder for a different point on the latency/quality curve. All three profiles produce frames with `PTS == DTS` (no B-frames / no reordering), so timestamps and HLS-style playback stay correct.

| Profile | Use case |
|---|---|
| `EncoderProfile.LowLatency` (default) | Live streaming — minimum end-to-end delay |
| `EncoderProfile.Balanced` | Recording or non-realtime streaming — better quality at the same bitrate |
| `EncoderProfile.HighQuality` | Archival recording — slowest, best quality at the same bitrate |

## Multi-sink

Pass a list of sinks to fan out one source to multiple destinations simultaneously:

```python
with nv.Stream(
    nv.Src.camera(),
    [nv.Sink.whip(endpoint="https://..."), nv.Sink.file("recording.mp4")],
) as stream:
    stream.run()
```

All sinks share a single encoder — no CPU overhead per additional sink. Each sink runs in its own isolated branch: if one fails (e.g. WHIP endpoint goes down), the others keep running.

You can mix raw and encoded sinks:

```python
with nv.Stream(
    nv.Src.camera(),
    [nv.Sink.display(), nv.Sink.whip(endpoint="https://..."), nv.Sink.file("out.mp4")],
    nv.StreamOptions(overlay=True, resolution="1280x720"),
) as stream:
    stream.run()
```

`StreamOptions` (resolution, fps, overlay, etc.) are applied once at the source before fan-out. With `reconnect` configured, failed branches automatically rebuild and reattach without interrupting the other sinks.

**Constraints:** at most one `Sink.app()` or `Sink.app_encoded()` (not both), and at most one `Sink.display()`.

## Reconnect

Pass `reconnect=nv.ReconnectOptions(...)` to automatically rebuild the pipeline on error:

```python
opts = nv.StreamOptions(
    reconnect=nv.ReconnectOptions(
        retry_delay_s=2.0,   # wait this long before each rebuild attempt
        max_retries=None,    # None = retry forever; set e.g. 10 to give up after 10 attempts
        disconnect_grace_s=2.0,  # (WHIP only) tolerate brief disconnects for this long before rebuilding
    )
)

with nv.Stream(nv.Src.camera(), nv.Sink.whip(endpoint="https://...", token="..."), opts) as stream:
    stream.run()  # reconnects automatically on pipeline error
```

When a pipeline error occurs, nominal-video waits `retry_delay_s`, then rebuilds and reconnects. If `max_retries` is set and all attempts are exhausted, `run()` raises `RuntimeError`. If `max_retries` is `None` (the default), it retries forever until stopped. A 401 or 403 from the WHIP server is not retried: `run()` raises `RuntimeError` at once, whatever `max_retries` is set to. To recover from an expired token, pass `refresh_credentials` (below).

With multi-sink, reconnect is per-branch: if one sink fails (e.g. WHIP endpoint drops), only that branch is torn down and rebuilt. The source and other sinks keep running uninterrupted. The exception is a WHIP 401 or 403: it stops the whole stream and `run()` raises.

`disconnect_grace_s` is WHIP-specific: it controls how long a WHIP connection may remain in a disconnected state before nominal-video treats it as a hard failure and triggers a rebuild. This handles brief network interruptions that self-recover without needing a full pipeline restart.

### Refreshing WHIP credentials

`refresh_credentials` lets a stream recover from an expired WHIP token instead of raising:

```python
def refresh() -> tuple[str, str | None]:
    resp = fetch_new_whip_stream()  # your call to the service that issues WHIP endpoints
    return resp.endpoint, resp.token

sink = nv.Sink.whip(endpoint, token=token, refresh_credentials=refresh)
```

When the WHIP server answers an offer with 401 or 403, nominal-video calls `refresh_credentials()` and sends the same offer again with the endpoint and token it returns. This happens at most once per connection attempt, on `open()`, `restart()` and every reconnect. If the new credentials are rejected too, the 401 or 403 is not retried, as above. If the hook raises, the error is treated like any other failed connection and retried after `retry_delay_s`. The sink keeps the newest credentials, so later reconnects start from them.

The hook runs on a nominal-video background thread. It must not call methods on the `Stream` it belongs to, and it should time out its own network calls. It only helps when the token has expired: if the server rejects valid tokens, the refreshed ones are rejected as well.

## Logging

nominal-video uses Python's standard `logging` module. To enable debug output:

```python
import logging
logging.basicConfig(level=logging.DEBUG, format="%(asctime)s %(levelname)s:%(name)s:%(message)s")
logging.getLogger("nominal_video").setLevel(logging.DEBUG)
```

## Stream lifecycle

| Method | Description |
|---|---|
| `stream.open()` | Build and start the pipeline. Idempotent. |
| `stream.run(seconds=None)` | Block until the stream ends, errors, or the timeout elapses. Handles Ctrl+C cleanly. |
| `stream.close()` | Gracefully stop the pipeline (sends EOS for file sinks, waits for flush). Idempotent. Stream can be reopened with `open()`. |
| `stream.restart()` | Close and reopen the pipeline. Useful to apply config changes. |

## Examples

### Camera to WHIP
```python
with nv.Stream(nv.Src.camera(), nv.Sink.whip(endpoint="https://...", token="...")) as stream:
    stream.run()
```

### Camera to file
```python
with nv.Stream(nv.Src.camera(), nv.Sink.file("/tmp/recording.mp4")) as stream:
    stream.run(seconds=60)
```

### File to WHIP
```python
with nv.Stream(nv.Src.file("/path/to/recording.mp4"), nv.Sink.whip(endpoint="https://...", token="...")) as stream:
    stream.run()
```

### UDP relay across machines
```python
# Machine 1: camera → UDP
stream = nv.Stream(nv.Src.camera(), nv.Sink.udp_rtp("192.168.1.2", 5000))
stream.open()

# Machine 2: UDP → WHIP
stream = nv.Stream(nv.Src.udp_rtp(5000), nv.Sink.whip(endpoint="https://...", token="..."))
stream.open()
```

### Camera to WHIP with reconnect
```python
opts = nv.StreamOptions(reconnect=nv.ReconnectOptions(retry_delay_s=3.0))
with nv.Stream(nv.Src.camera(), nv.Sink.whip(endpoint="https://...", token="..."), opts) as stream:
    stream.run()
```

### Frame processing (appsink + appsrc)

Pull frames into Python, process them, and push them back out:

```python
import numpy as np

camera  = nv.Stream(nv.Src.camera(), nv.Sink.udp_rtp("127.0.0.1", 5000), nv.StreamOptions(resolution="640x480"))
decoded = nv.Stream(nv.Src.udp_rtp(5000), nv.Sink.app())
output  = nv.Stream(nv.Src.app(640, 480), nv.Sink.whip(endpoint="https://...", token="..."))
camera.open()
decoded.open()
output.open()

while True:
    frame = decoded.recv_frame()
    if frame is None:
        break
    arr = np.frombuffer(frame.data, dtype=np.uint8).reshape(frame.height, frame.width, 3)
    arr = 255 - arr  # your processing here
    output.send_frame(arr.tobytes(), timestamp_ns=frame.timestamp_ns)
```

`recv_frame(timeout_ms=None)` blocks until the next frame is available. Returns a `Frame` with `.width`, `.height`, `.format`, `.data` (bytes), and `.timestamp_ns` (int or None). Returns `None` on EOS or timeout.

`send_frame(data, timestamp_ns=None)` pushes raw bytes into the pipeline. Pass `timestamp_ns` to preserve the original capture timestamp.

### Pull encoded frames into Python

Pull H.264 NAL units out of a pipeline — useful for recording, forwarding, or inspection without re-encoding:

```python
stream = nv.Stream(nv.Src.camera(), nv.Sink.app_encoded())
stream.open()

while True:
    frame = stream.recv_encoded()
    if frame is None:
        break
    # frame.data — raw H.264 NAL unit bytes
    # frame.timestamp_ns — capture timestamp, or None
    with open("output.h264", "ab") as f:
        f.write(frame.data)
```

`recv_encoded(timeout_ms=None)` blocks until the next encoded frame is available. Returns an `EncodedFrame` with `.data` (bytes) and `.timestamp_ns` (int or None). Returns `None` on EOS or timeout.

### ROS2 CompressedImage (H.264) to WHIP

Push pre-encoded H.264 frames directly — no re-encoding:

```python
stream = nv.Stream(nv.Src.app_encoded(), nv.Sink.whip(endpoint="https://...", token="..."))
stream.open()

def on_compressed_image(msg):
    pts_ns = msg.header.stamp.sec * 1_000_000_000 + msg.header.stamp.nanosec
    stream.send_encoded(bytes(msg.data), timestamp_ns=pts_ns)
```

Use `Src.app_encoded(nv.Codec.H265)` for H.265 sources.

### ROS2 CompressedImage (JPEG) to WHIP

Push JPEG frames — decoded and re-encoded automatically:

```python
stream = nv.Stream(nv.Src.app_image(nv.ImageFormat.Jpeg), nv.Sink.whip(endpoint="https://...", token="..."))
stream.open()

def on_compressed_image(msg):
    pts_ns = msg.header.stamp.sec * 1_000_000_000 + msg.header.stamp.nanosec
    stream.send_frame(bytes(msg.data), timestamp_ns=pts_ns)
```

### Custom GStreamer source
```python
with nv.Stream(
    nv.Src.custom("videotestsrc is-live=true ! x264enc speed-preset=ultrafast tune=zerolatency ! h264parse"),
    nv.Sink.display(),
) as stream:
    stream.run(seconds=5)
```

## Supporting GoPros

GoPro cameras can stream H.264 MPEG-TS over UDP to your machine. Connect via USB or WiFi, put the camera in webcam mode, then use nominal-video to receive the stream.

**USB:** Plug the GoPro in via USB. It will appear as a USB network interface.

**WiFi:** Connect your machine to the GoPro's WiFi access point.

Once connected, start the webcam stream via the GoPro's HTTP control API (set `GOPRO_IP` to your GoPro's address):

```bash
curl "http://${GOPRO_IP}/gopro/webcam/start"
```

The GoPro will begin sending H.264 MPEG-TS packets to UDP port 8554 on your machine:

```python
with nv.Stream(nv.Src.udp_mpegts(8554), nv.Sink.whip(endpoint="https://...", token="...")) as stream:
    stream.run()
```

## Rust API

The same functionality is available directly from Rust:

```rust
use nominal_video::args::StreamOptions;
use nominal_video::{DefaultPipeline, Sink, Src, Stream};

let stream = Stream::start(
    &Src::Camera { device_index: 0, resolution: None },
    &Sink::UdpRtp { host: "127.0.0.1".into(), port: 5000 },
    StreamOptions::default(),
    DefaultPipeline,
)?;

stream.run(Some(std::time::Duration::from_secs(30)))?;
stream.stop()?;
```

### Frame processing in Rust

```rust
use nominal_video::args::StreamOptions;
use nominal_video::{DefaultPipeline, Sink, Src, Stream};

let input = Stream::start(
    &Src::UdpRtp { port: 5000 },
    &Sink::App { format: "RGB".into() },
    StreamOptions::default(),
    DefaultPipeline,
)?;

let output = Stream::start(
    &Src::App { width: 640, height: 480, format: "RGB".into(), auto_timestamp: true },
    &Sink::WHIP { endpoint: "https://...".into(), token: None, stun_server: None, refresh: None },
    StreamOptions::default(),
    DefaultPipeline,
)?;

while let Some(frame) = input.recv_frame(None) {
    let data = frame.data().to_vec();
    // ... process data ...
    if !output.send_frame(data, frame.timestamp_ns()) {
        break;
    }
}
```

## License

Nominal licenses `nominal-video` under the [Apache License, Version 2.0](LICENSE).
GStreamer and its plugins are distributed under their respective licenses.
