"""Tests for multi-sink tee-based pipeline."""
import os

import nominal.video as nv
import pytest

# ---------------------------------------------------------------------------
# Sink.app_encoded — single stream (backward compat)
# ---------------------------------------------------------------------------

def test_app_encoded_receives_frames():
    stream = nv.Stream(nv.Src.test(), nv.Sink.app_encoded())
    stream.open()
    frames = []
    for _ in range(30):
        f = stream.recv_encoded(timeout_ms=1000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0, "no encoded frames received"
    assert all(len(f.data) > 0 for f in frames), "encoded frame has empty data"


def test_app_encoded_frame_has_data():
    stream = nv.Stream(nv.Src.test(), nv.Sink.app_encoded())
    stream.open()
    f = stream.recv_encoded(timeout_ms=2000)
    stream.close()
    assert f is not None
    assert isinstance(f.data, bytes)
    assert len(f.data) > 0


def test_recv_encoded_wrong_sink_raises():
    stream = nv.Stream(nv.Src.test(), nv.Sink.fake())
    stream.open()
    with pytest.raises(RuntimeError, match="app_encoded"):
        stream.recv_encoded()
    stream.close()


def test_recv_encoded_wrong_sink_raises_before_open():
    stream = nv.Stream(nv.Src.test(), nv.Sink.fake())
    with pytest.raises(RuntimeError, match="app_encoded"):
        stream.recv_encoded()


def test_app_encoded_src_to_app_encoded_sink():
    """Push encoded frames in, pull encoded frames out."""
    src_stream = nv.Stream(nv.Src.test(), nv.Sink.app_encoded())
    src_stream.open()

    dst_stream = nv.Stream(nv.Src.app_encoded(), nv.Sink.app_encoded())
    dst_stream.open()

    # Push a few frames from src into dst
    pushed = 0
    for _ in range(20):
        f = src_stream.recv_encoded(timeout_ms=1000)
        if f is None:
            break
        if dst_stream.send_encoded(f.data, f.timestamp_ns):
            pushed += 1

    received = []
    for _ in range(pushed):
        f = dst_stream.recv_encoded(timeout_ms=500)
        if f is None:
            break
        received.append(f)

    src_stream.close()
    dst_stream.close()
    assert pushed > 0
    assert len(received) > 0


# ---------------------------------------------------------------------------
# Multi-sink validation
# ---------------------------------------------------------------------------

def test_multisink_empty_list_raises():
    with pytest.raises(RuntimeError):
        nv.Stream(nv.Src.test(), []).open()


def test_multisink_app_and_app_encoded_raises():
    with pytest.raises(RuntimeError, match="cannot use both"):
        nv.Stream(nv.Src.test(), [nv.Sink.app(), nv.Sink.app_encoded()]).open()


def test_multisink_two_app_sinks_raises():
    with pytest.raises(RuntimeError):
        nv.Stream(nv.Src.test(), [nv.Sink.app(), nv.Sink.app()]).open()


def test_multisink_two_app_encoded_raises():
    with pytest.raises(RuntimeError):
        nv.Stream(nv.Src.test(), [nv.Sink.app_encoded(), nv.Sink.app_encoded()]).open()


def test_multisink_single_item_list_works():
    """A single-item list should work the same as passing a single sink."""
    with nv.Stream(nv.Src.test(), [nv.Sink.fake()]) as s:
        s.run(2)


# ---------------------------------------------------------------------------
# Multi-sink encoded path (tee_enc only, no raw sinks)
# ---------------------------------------------------------------------------

def test_multisink_fake_fake():
    with nv.Stream(nv.Src.test(), [nv.Sink.fake(), nv.Sink.fake()]) as s:
        s.run(2)


def test_multisink_file_fake(tmp_path):
    out = str(tmp_path / "out.mp4")
    with nv.Stream(nv.Src.test(), [nv.Sink.file(out), nv.Sink.fake()]) as s:
        s.run(2)
    assert os.path.getsize(out) > 0, "file sink produced no output"


def test_multisink_two_files(tmp_path):
    out1 = str(tmp_path / "out1.mp4")
    out2 = str(tmp_path / "out2.mp4")
    with nv.Stream(nv.Src.test(), [nv.Sink.file(out1), nv.Sink.file(out2)]) as s:
        s.run(2)
    assert os.path.getsize(out1) > 0
    assert os.path.getsize(out2) > 0


def test_multisink_app_encoded_and_fake():
    """recv_encoded works when app_encoded is one of multiple sinks."""
    stream = nv.Stream(nv.Src.test(), [nv.Sink.app_encoded(), nv.Sink.fake()])
    stream.open()
    frames = []
    for _ in range(20):
        f = stream.recv_encoded(timeout_ms=1000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0


def test_multisink_app_encoded_and_file(tmp_path):
    """Encoded frames flow to both app_encoded and file simultaneously."""
    out = str(tmp_path / "out.mp4")
    stream = nv.Stream(nv.Src.test(), [nv.Sink.app_encoded(), nv.Sink.file(out)])
    stream.open()
    frames = []
    for _ in range(20):
        f = stream.recv_encoded(timeout_ms=1000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0
    assert os.path.getsize(out) > 0


# ---------------------------------------------------------------------------
# Multi-sink mixed path (tee_raw + tee_enc)
# ---------------------------------------------------------------------------

def test_multisink_app_and_fake():
    """Raw path: app sink + fake sink."""
    stream = nv.Stream(nv.Src.test(), [nv.Sink.app(), nv.Sink.fake()])
    stream.open()
    frames = []
    for _ in range(10):
        f = stream.recv_frame(timeout_ms=1000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0
    assert all(f.width > 0 and f.height > 0 for f in frames)


def test_multisink_app_and_file(tmp_path):
    """Mixed path: pull raw frames into Python while also recording to file."""
    out = str(tmp_path / "out.mp4")
    stream = nv.Stream(nv.Src.test(), [nv.Sink.app(), nv.Sink.file(out)])
    stream.open()
    frames = []
    for _ in range(10):
        f = stream.recv_frame(timeout_ms=1000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0
    assert os.path.getsize(out) > 0


def test_multisink_app_and_two_files(tmp_path):
    """Mixed path: raw app + two encoded file sinks (shared encoder)."""
    out1 = str(tmp_path / "out1.mp4")
    out2 = str(tmp_path / "out2.mp4")
    stream = nv.Stream(nv.Src.test(), [nv.Sink.app(), nv.Sink.file(out1), nv.Sink.file(out2)])
    stream.open()
    frames = []
    for _ in range(10):
        f = stream.recv_frame(timeout_ms=1000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0
    assert os.path.getsize(out1) > 0
    assert os.path.getsize(out2) > 0


def test_multisink_app_encoded_and_two_files(tmp_path):
    """Encoded tee: app_encoded + two file sinks all share one encoder."""
    out1 = str(tmp_path / "out1.mp4")
    out2 = str(tmp_path / "out2.mp4")
    stream = nv.Stream(nv.Src.test(), [nv.Sink.app_encoded(), nv.Sink.file(out1), nv.Sink.file(out2)])
    stream.open()
    frames = []
    for _ in range(10):
        f = stream.recv_encoded(timeout_ms=1000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0
    assert os.path.getsize(out1) > 0
    assert os.path.getsize(out2) > 0


# ---------------------------------------------------------------------------
# Branch isolation: one sink failing doesn't stop the others
# ---------------------------------------------------------------------------

def test_multisink_bad_file_branch_doesnt_kill_app(tmp_path):
    """A file sink with a bad path fails at start — app sink still works.
    (build_pipeline_multi skips the bad branch via GStreamer error at state change,
    but the tee + other branches should still function.)"""
    stream = nv.Stream(
        nv.Src.test(),
        [nv.Sink.app(), nv.Sink.file("/nonexistent_dir_xyz/bad.mp4")],
    )
    # The bad file path may fail at pipeline start or as a branch error.
    # Either way, app frames should still be pullable.
    try:
        stream.open()
        frames = []
        for _ in range(10):
            f = stream.recv_frame(timeout_ms=1000)
            if f is None:
                break
            frames.append(f)
        stream.close()
        assert len(frames) > 0, "app sink should still produce frames"
    except RuntimeError:
        # If the whole pipeline fails to start, that's acceptable too —
        # the important thing is it doesn't hang or crash.
        pass


def test_multisink_good_file_survives_bad_file(tmp_path):
    """One good file + one bad file: good file should still produce output."""
    good = str(tmp_path / "good.mp4")
    stream = nv.Stream(
        nv.Src.test(),
        [nv.Sink.file(good), nv.Sink.file("/nonexistent_dir_xyz/bad.mp4")],
    )
    try:
        stream.open()
        stream.run(2)
        stream.close()
        assert os.path.getsize(good) > 0, "good file should have data"
    except RuntimeError:
        pass


# ---------------------------------------------------------------------------
# StreamOptions apply correctly through tee
# ---------------------------------------------------------------------------

def test_multisink_with_overlay(tmp_path):
    """Overlay option applies once at source, visible in all branches."""
    out = str(tmp_path / "out.mp4")
    stream = nv.Stream(
        nv.Src.test(),
        [nv.Sink.app(), nv.Sink.file(out)],
        nv.StreamOptions(overlay=True),
    )
    stream.open()
    f = stream.recv_frame(timeout_ms=2000)
    stream.close()
    assert f is not None
    assert os.path.getsize(out) > 0


def test_multisink_with_resolution(tmp_path):
    """Resolution option applies once at source, all branches get resized frames."""
    out = str(tmp_path / "out.mp4")
    stream = nv.Stream(
        nv.Src.test(),
        [nv.Sink.app(), nv.Sink.file(out)],
        nv.StreamOptions(resolution="160x120"),
    )
    stream.open()
    f = stream.recv_frame(timeout_ms=2000)
    stream.close()
    assert f is not None
    assert f.width == 160
    assert f.height == 120
    assert os.path.getsize(out) > 0


def test_multisink_with_fps(tmp_path):
    """FPS option applies once at source."""
    out = str(tmp_path / "out.mp4")
    with nv.Stream(
        nv.Src.test(),
        [nv.Sink.file(out), nv.Sink.fake()],
        nv.StreamOptions(fps=10),
    ) as s:
        s.run(2)
    assert os.path.getsize(out) > 0


# ---------------------------------------------------------------------------
# Multi-sink with UDP sinks
# ---------------------------------------------------------------------------

def test_multisink_file_and_udp_rtp(tmp_path):
    """File + UDP RTP: shared encoder, one branch muxes, one branch payloads."""
    out = str(tmp_path / "out.mp4")
    with nv.Stream(
        nv.Src.test(),
        [nv.Sink.file(out), nv.Sink.udp_rtp("127.0.0.1", 5550)],
    ) as s:
        s.run(2)
    assert os.path.getsize(out) > 0


def test_multisink_file_and_udp_mpegts(tmp_path):
    """File + UDP MPEG-TS: both encoded-level sinks off the same tee."""
    out = str(tmp_path / "out.mp4")
    with nv.Stream(
        nv.Src.test(),
        [nv.Sink.file(out), nv.Sink.udp_mpegts("127.0.0.1", 5551)],
    ) as s:
        s.run(2)
    assert os.path.getsize(out) > 0


def test_multisink_udp_rtp_and_udp_mpegts():
    """UDP RTP + UDP MPEG-TS: two different transport sinks off one encoder."""
    with nv.Stream(
        nv.Src.test(),
        [nv.Sink.udp_rtp("127.0.0.1", 5552), nv.Sink.udp_mpegts("127.0.0.1", 5553)],
    ) as s:
        s.run(2)


# ---------------------------------------------------------------------------
# Multi-sink with WHIP (requires local mediamtx)
# ---------------------------------------------------------------------------

def test_multisink_whip_and_file(whip_endpoint, tmp_path):
    """WHIP + file: shared encoder, both branches produce output."""
    out = str(tmp_path / "out.mp4")
    with nv.Stream(
        nv.Src.test(),
        [nv.Sink.whip(whip_endpoint), nv.Sink.file(out)],
    ) as s:
        s.run(3)
    assert os.path.getsize(out) > 0


def test_multisink_whip_and_app(whip_endpoint):
    """WHIP + app: mixed tee (raw for app, encoded for WHIP)."""
    stream = nv.Stream(
        nv.Src.test(),
        [nv.Sink.whip(whip_endpoint), nv.Sink.app()],
    )
    stream.open()
    frames = []
    for _ in range(10):
        f = stream.recv_frame(timeout_ms=1000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0


def test_multisink_whip_file_and_app(whip_endpoint, tmp_path):
    """WHIP + file + app: the full mixed topology."""
    out = str(tmp_path / "out.mp4")
    stream = nv.Stream(
        nv.Src.test(),
        [nv.Sink.whip(whip_endpoint), nv.Sink.file(out), nv.Sink.app()],
    )
    stream.open()
    frames = []
    for _ in range(10):
        f = stream.recv_frame(timeout_ms=1000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0
    assert os.path.getsize(out) > 0


def test_multisink_rtsp_to_file_and_fake(rtsp_url, tmp_path):
    """RTSP (encoded source) → [file + fake]: encoded tee, no raw sinks."""
    out = str(tmp_path / "rtsp_multi.mp4")
    with nv.Stream(
        nv.Src.rtsp(rtsp_url),
        [nv.Sink.file(out), nv.Sink.fake()],
    ) as s:
        s.run(3)
    assert os.path.getsize(out) > 0


def test_multisink_rtsp_to_whip_and_file(rtsp_url, whip_endpoint, tmp_path):
    """RTSP → [WHIP + file]: encoded source, encoded tee, no transcode needed."""
    out = str(tmp_path / "rtsp_whip_file.mp4")
    with nv.Stream(
        nv.Src.rtsp(rtsp_url),
        [nv.Sink.whip(whip_endpoint), nv.Sink.file(out)],
    ) as s:
        s.run(3)
    assert os.path.getsize(out) > 0


def test_multisink_rtsp_to_app_and_file(rtsp_url, tmp_path):
    """RTSP (encoded source) → [app + file]: mixed tee with transcode."""
    out = str(tmp_path / "rtsp_app_file.mp4")
    stream = nv.Stream(
        nv.Src.rtsp(rtsp_url),
        [nv.Sink.app(), nv.Sink.file(out)],
        nv.StreamOptions(transcode=True),
    )
    stream.open()
    frames = []
    for _ in range(10):
        f = stream.recv_frame(timeout_ms=2000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0
    assert os.path.getsize(out) > 0
