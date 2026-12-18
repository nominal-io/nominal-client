"""Tests for StreamOptions processing: resolution, crop, flip, fps, keyframe_interval."""
import nominal.video as nv

W, H = 160, 120
TS = 1_000_000_000  # arbitrary non-zero timestamp


def _stream(opts):
    """appsrc → [processing] → appsink, Raw→Raw so no encode/decode involved."""
    s = nv.Stream(nv.Src.app(W, H, auto_timestamp=False), nv.Sink.app(), opts)
    s.open()
    return s


# ---------------------------------------------------------------------------
# resolution
# ---------------------------------------------------------------------------

def test_resolution_rescales():
    """resolution should produce frames at the requested dimensions."""
    stream = nv.Stream(
        nv.Src.app(320, 240, auto_timestamp=False),
        nv.Sink.app(),
        nv.StreamOptions(resolution="160x120"),
    )
    stream.open()
    stream.send_frame(bytes(320 * 240 * 3), timestamp_ns=TS)
    result = stream.recv_frame(timeout_ms=2000)
    stream.close()
    assert result is not None
    assert result.width == 160
    assert result.height == 120


# ---------------------------------------------------------------------------
# crop
# ---------------------------------------------------------------------------

def test_crop_reduces_height():
    """Cropping top and bottom should reduce frame height."""
    stream = _stream(nv.StreamOptions(crop=nv.Crop(top=20, bottom=20)))
    stream.send_frame(bytes(W * H * 3), timestamp_ns=TS)
    result = stream.recv_frame(timeout_ms=2000)
    stream.close()
    assert result is not None
    assert result.width == W
    assert result.height == H - 20 - 20


def test_crop_reduces_width():
    """Cropping left and right should reduce frame width."""
    stream = _stream(nv.StreamOptions(crop=nv.Crop(left=10, right=10)))
    stream.send_frame(bytes(W * H * 3), timestamp_ns=TS)
    result = stream.recv_frame(timeout_ms=2000)
    stream.close()
    assert result is not None
    assert result.width == W - 10 - 10
    assert result.height == H


# ---------------------------------------------------------------------------
# flip
# ---------------------------------------------------------------------------

def test_flip_vertical():
    """FlipMode.Vertical should swap the top and bottom halves."""
    # Top half white, bottom half black
    frame = bytes([255, 255, 255] * (W * (H // 2))) + bytes([0, 0, 0] * (W * (H // 2)))
    stream = _stream(nv.StreamOptions(flip=nv.FlipMode.Vertical))
    stream.send_frame(frame, timestamp_ns=TS)
    result = stream.recv_frame(timeout_ms=2000)
    stream.close()
    assert result is not None
    # After vertical flip: top-left was white, now should be black
    assert result.data[0] < 50,  "top-left should be dark after vertical flip"
    # Bottom-left was black, now should be white
    assert result.data[-3] > 200, "bottom-left should be bright after vertical flip"


def test_flip_horizontal():
    """FlipMode.Horizontal should swap the left and right halves."""
    # Left half white, right half black, repeated for every row
    row = bytes([255, 255, 255] * (W // 2)) + bytes([0, 0, 0] * (W // 2))
    frame = row * H
    stream = _stream(nv.StreamOptions(flip=nv.FlipMode.Horizontal))
    stream.send_frame(frame, timestamp_ns=TS)
    result = stream.recv_frame(timeout_ms=2000)
    stream.close()
    assert result is not None
    # After horizontal flip: top-left was white, now should be black
    assert result.data[0] < 50,          "top-left should be dark after horizontal flip"
    # Top-right was black, now should be white
    assert result.data[(W - 1) * 3] > 200, "top-right should be bright after horizontal flip"


def test_flip_rotate180():
    """FlipMode.Rotate180 should invert both axes."""
    # Top-left corner white, everything else black
    frame = bytearray([0, 0, 0] * W * H)
    frame[0] = frame[1] = frame[2] = 255  # top-left pixel = white
    stream = _stream(nv.StreamOptions(flip=nv.FlipMode.Rotate180))
    stream.send_frame(bytes(frame), timestamp_ns=TS)
    result = stream.recv_frame(timeout_ms=2000)
    stream.close()
    assert result is not None
    # After 180° rotation: top-left should be black (was white)
    assert result.data[0] < 50,   "top-left should be dark after rotate180"
    # Bottom-right should be white (was top-left)
    assert result.data[-3] > 200, "bottom-right should be bright after rotate180"


# ---------------------------------------------------------------------------
# fps
# ---------------------------------------------------------------------------

def test_fps_smoke():
    """fps option should build and run without error."""
    with nv.Stream(nv.Src.test(), nv.Sink.fake(), nv.StreamOptions(fps=15)) as s:
        s.run(2)


def test_reconnect_options_exposes_disconnect_grace():
    """ReconnectOptions should expose disconnect_grace_s to Python callers."""
    opts = nv.ReconnectOptions(retry_delay_s=0.5, max_retries=3, disconnect_grace_s=1.25)
    assert opts.retry_delay_s == 0.5
    assert opts.max_retries == 3
    assert opts.disconnect_grace_s == 1.25


# ---------------------------------------------------------------------------
# keyframe_interval (smoke — we can't inspect the bitstream easily)
# ---------------------------------------------------------------------------

def test_keyframe_interval_smoke():
    """Non-default keyframe_interval should not crash."""
    with nv.Stream(
        nv.Src.test(),
        nv.Sink.fake(),
        nv.StreamOptions(keyframe_interval=10),
    ) as s:
        s.run(2)
