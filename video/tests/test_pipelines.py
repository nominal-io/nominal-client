"""Smoke tests — every src/sink combination."""
import os
import socket
import time

import nominal.video as nv
import pytest


@pytest.fixture
def udp_listener():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.settimeout(5)
        yield listener


# ---------------------------------------------------------------------------
# Test source
# ---------------------------------------------------------------------------

def test_test_to_fake():
    with nv.Stream(nv.Src.test(), nv.Sink.fake()) as s:
        s.run(2)

def test_test_to_file(tmp_path):
    with nv.Stream(nv.Src.test(), nv.Sink.file(str(tmp_path / "out.mp4"))) as s:
        s.run(2)

def test_test_to_udp(udp_listener):
    with nv.Stream(nv.Src.test(), nv.Sink.udp_rtp(*udp_listener.getsockname())):
        assert udp_listener.recv(65535)

def test_test_to_app():
    with nv.Stream(nv.Src.test(), nv.Sink.app()) as s:
        assert s.recv_frame(timeout_ms=5000) is not None


# ---------------------------------------------------------------------------
# App source
# ---------------------------------------------------------------------------

def test_app_to_fake():
    with nv.Stream(nv.Src.app(320, 240, auto_timestamp=False), nv.Sink.fake()) as s:
        s.run(2)

def test_app_to_file(tmp_path):
    with nv.Stream(nv.Src.app(320, 240, auto_timestamp=False), nv.Sink.file(str(tmp_path / "out.mp4"))) as s:
        s.run(2)

def test_app_to_udp():
    with nv.Stream(nv.Src.app(320, 240, auto_timestamp=False), nv.Sink.udp_rtp("127.0.0.1", 5501)) as s:
        s.run(2)

def test_app_to_app():
    with nv.Stream(nv.Src.app(320, 240, auto_timestamp=False), nv.Sink.app()) as s:
        assert s.send_frame(bytes(320 * 240 * 3), timestamp_ns=0)
        assert s.recv_frame(timeout_ms=5000) is not None


# ---------------------------------------------------------------------------
# Custom source
# ---------------------------------------------------------------------------

CUSTOM = "videotestsrc is-live=true ! x264enc speed-preset=ultrafast tune=zerolatency ! h264parse"

def test_custom_to_fake():
    with nv.Stream(nv.Src.custom(CUSTOM), nv.Sink.fake()) as s:
        s.run(2)

def test_custom_to_file(tmp_path):
    with nv.Stream(nv.Src.custom(CUSTOM), nv.Sink.file(str(tmp_path / "out.mp4"))) as s:
        s.run(2)

def test_custom_to_udp(udp_listener):
    with nv.Stream(nv.Src.custom(CUSTOM), nv.Sink.udp_rtp(*udp_listener.getsockname())):
        assert udp_listener.recv(65535)


# ---------------------------------------------------------------------------
# Camera source (skip if no device)
# ---------------------------------------------------------------------------

camera = pytest.mark.skipif(not os.path.exists("/dev/video0"), reason="no camera at /dev/video0")

@camera
def test_camera_to_fake():
    with nv.Stream(nv.Src.camera(), nv.Sink.fake()) as s:
        s.run(3)

@camera
def test_camera_to_udp():
    with nv.Stream(nv.Src.camera(), nv.Sink.udp_rtp("127.0.0.1", 5503)) as s:
        s.run(3)

@camera
def test_camera_to_file(tmp_path):
    with nv.Stream(nv.Src.camera(), nv.Sink.file(str(tmp_path / "out.mp4"))) as s:
        s.run(3)


# ---------------------------------------------------------------------------
# UDP input (uses shared sender fixture from conftest)
# ---------------------------------------------------------------------------

def test_udp_to_fake(udp_sender):
    with nv.Stream(nv.Src.udp_rtp(5510), nv.Sink.fake()) as s:
        s.run(3)

def test_udp_to_file(udp_sender, tmp_path):
    with nv.Stream(nv.Src.udp_rtp(5510), nv.Sink.file(str(tmp_path / "out.mp4"))) as s:
        s.run(3)

def test_udp_to_udp(udp_sender):
    with nv.Stream(nv.Src.udp_rtp(5510), nv.Sink.udp_rtp("127.0.0.1", 5511)) as s:
        s.run(3)

def test_udp_to_app(udp_sender):
    with nv.Stream(nv.Src.udp_rtp(5510), nv.Sink.app()) as s:
        s.run(3)


# ---------------------------------------------------------------------------
# RTSP input (skip if no server/stream)
# ---------------------------------------------------------------------------

def test_rtsp_to_fake(rtsp_url):
    with nv.Stream(nv.Src.rtsp(rtsp_url), nv.Sink.fake()) as s:
        s.run(5)

def test_rtsp_to_file(rtsp_url, tmp_path):
    with nv.Stream(nv.Src.rtsp(rtsp_url), nv.Sink.file(str(tmp_path / "out.mp4"))) as s:
        s.run(5)

def test_rtsp_to_app(rtsp_url):
    with nv.Stream(nv.Src.rtsp(rtsp_url), nv.Sink.app()) as s:
        assert s.recv_frame(timeout_ms=5000) is not None

def test_rtsp_to_udp(rtsp_url):
    with nv.Stream(nv.Src.rtsp(rtsp_url), nv.Sink.udp_rtp("127.0.0.1", 5530)) as s:
        s.run(5)

def test_rtsp_to_whip(rtsp_url, whip_endpoint):
    with nv.Stream(nv.Src.rtsp(rtsp_url), nv.Sink.whip(whip_endpoint)) as s:
        s.run(5)


# ---------------------------------------------------------------------------
# File source
# ---------------------------------------------------------------------------

def test_file_to_fake(video_file):
    t0 = time.time()
    with nv.Stream(nv.Src.file(video_file), nv.Sink.fake()) as s:
        s.run()
    assert time.time() - t0 >= 0.5, "file source finished too fast (not paced)"

def test_file_to_app(video_file):
    stream = nv.Stream(nv.Src.file(video_file), nv.Sink.app())
    stream.open()
    frames = []
    while True:
        f = stream.recv_frame(timeout_ms=2000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 30, f"expected >30 frames from 2s file, got {len(frames)}"

def test_file_to_udp(video_file):
    with nv.Stream(nv.Src.file(video_file), nv.Sink.udp_rtp("127.0.0.1", 5540)) as s:
        s.run()

def test_file_to_file(video_file, tmp_path):
    out = str(tmp_path / "out.mp4")
    with nv.Stream(nv.Src.file(video_file), nv.Sink.file(out)) as s:
        s.run()
    assert os.path.getsize(out) > 0


# ---------------------------------------------------------------------------
# Images source
# ---------------------------------------------------------------------------

def test_images_to_fake(images_dir):
    t0 = time.time()
    with nv.Stream(nv.Src.images(images_dir, fps=5), nv.Sink.fake()) as s:
        s.run()
    assert time.time() - t0 >= 0.5, "images source finished too fast (not paced)"

def test_images_to_app(images_dir):
    stream = nv.Stream(nv.Src.images(images_dir, fps=10), nv.Sink.app())
    stream.open()
    frames = []
    while True:
        f = stream.recv_frame(timeout_ms=3000)
        if f is None:
            break
        frames.append(f)
    stream.close()
    assert len(frames) > 0, "no frames received from images source"

def test_images_to_udp(images_dir):
    with nv.Stream(nv.Src.images(images_dir, fps=10), nv.Sink.udp_rtp("127.0.0.1", 5541)) as s:
        s.run()


# ---------------------------------------------------------------------------
# WHIP output (skip if no endpoint)
# ---------------------------------------------------------------------------

def test_whip(whip_endpoint):
    with nv.Stream(nv.Src.test(), nv.Sink.whip(whip_endpoint)) as s:
        s.run(5)


# ---------------------------------------------------------------------------
# UDP MPEG-TS output
# ---------------------------------------------------------------------------

def test_test_to_udp_mpegts(udp_listener):
    with nv.Stream(nv.Src.test(), nv.Sink.udp_mpegts(*udp_listener.getsockname())):
        assert udp_listener.recv(65535)

def test_rtsp_to_udp_mpegts(rtsp_url):
    with nv.Stream(nv.Src.rtsp(rtsp_url), nv.Sink.udp_mpegts("127.0.0.1", 5541)) as s:
        s.run(3)
