"""Timestamp round-trip and forwarding tests."""
import time

import nominal.video as nv
import pytest

KNOWN_NS = 1_600_000_000_000_000_000  # Jan 2020 — clearly distinct from "now"
FRAME = bytes(320 * 240 * 3)


def test_appsrc_appsink_round_trip():
    """Timestamps sent via appsrc survive encode→decode and arrive at appsink."""
    stream = nv.Stream(nv.Src.app(320, 240, auto_timestamp=False), nv.Sink.app())
    stream.open()

    sent = [KNOWN_NS + i * 33_333_333 for i in range(15)]
    received = set()

    # appsink is max_buffers=1 drop=true — consume each frame as it arrives
    # rather than batch-sending then batch-receiving (would drop 14/15)
    for ts in sent:
        stream.send_frame(FRAME, timestamp_ns=ts)
        time.sleep(0.033)
        r = stream.recv_frame(timeout_ms=100)
        if r and r.timestamp_ns is not None:
            received.add(r.timestamp_ns)

    stream.close()

    # H264 lookahead holds a few frames — require most to come through
    matched = set(sent) & received
    assert len(matched) >= 10, f"only {len(matched)}/15 timestamps survived round-trip"


def test_appsrc_appsink_monotonic():
    """Timestamps come out in monotonically increasing order."""
    stream = nv.Stream(nv.Src.app(160, 120, auto_timestamp=False), nv.Sink.app())
    stream.open()
    intervals_ms = [10, 50, 100, 33, 16, 200, 33, 33, 500, 1]
    ts = KNOWN_NS
    for dt in intervals_ms:
        stream.send_frame(bytes(160 * 120 * 3), timestamp_ns=ts)
        ts += dt * 1_000_000

    prev = None
    for _ in range(len(intervals_ms)):
        r = stream.recv_frame()
        if r and r.timestamp_ns is not None:
            if prev is not None:
                assert r.timestamp_ns > prev, "timestamps not monotonically increasing"
            prev = r.timestamp_ns
    stream.close()


def test_file_sink_finalized(tmp_path):
    """File sink must write a non-empty file (EOS flushes the muxer)."""
    path = str(tmp_path / "out.mp4")
    stream = nv.Stream(nv.Src.app(160, 120, auto_timestamp=False), nv.Sink.file(path))
    stream.open()
    for i in range(30):
        stream.send_frame(bytes(160 * 120 * 3), timestamp_ns=KNOWN_NS + i * 33_333_333)
        time.sleep(0.033)
    stream.close()

    import os
    assert os.path.getsize(path) > 0, "file is empty — EOS was not flushed"


# ---------------------------------------------------------------------------
# UDP timestamp forwarding (NTP-64 header extension probe)
# ---------------------------------------------------------------------------

def test_udp_timestamp_forwarding():
    """ReferenceTimestampMeta (KNOWN_NS, Jan 2020) survives NTP-64 encode→UDP→decode.
    If the probe is broken, received timestamps will be near wall clock instead."""
    sender = nv.Stream(nv.Src.app(320, 240), nv.Sink.udp_rtp("127.0.0.1", 5520))
    receiver = nv.Stream(nv.Src.udp_rtp(5520), nv.Sink.app())
    sender.open()
    receiver.open()
    time.sleep(1)  # let pipelines stabilize

    received = []
    for i in range(20):
        sender.send_frame(FRAME, timestamp_ns=KNOWN_NS + i * 33_333_333)
        time.sleep(0.033)
        r = receiver.recv_frame(timeout_ms=50)
        if r and r.timestamp_ns is not None:
            received.append(r.timestamp_ns)

    sender.close()
    receiver.close()

    assert received, "no frames received from UDP receiver"
    for ts in received:
        assert abs(ts - KNOWN_NS) < 60_000_000_000, (
            f"ts {ts / 1e9:.3f}s not near KNOWN_NS {KNOWN_NS / 1e9:.3f}s — probe not forwarding"
        )


def test_udp_timestamp_fallback():
    """Without explicit timestamps, NTP-64 falls back to wall clock."""
    sender = nv.Stream(nv.Src.app(320, 240), nv.Sink.udp_rtp("127.0.0.1", 5522))
    receiver = nv.Stream(nv.Src.udp_rtp(5522), nv.Sink.app())
    sender.open()
    receiver.open()
    time.sleep(1)

    received = []
    for _ in range(20):
        sender.send_frame(FRAME)  # no timestamp_ns → wall clock fallback
        time.sleep(0.033)
        r = receiver.recv_frame(timeout_ms=50)
        if r and r.timestamp_ns is not None:
            received.append(r.timestamp_ns)

    sender.close()
    receiver.close()

    assert received, "no frames received from UDP receiver"
    now_ns = int(time.time() * 1e9)
    for ts in received:
        assert abs(ts - now_ns) < 60_000_000_000, (
            f"ts {ts / 1e9:.3f}s not near wall clock {now_ns / 1e9:.3f}s"
        )


def test_udp_ntp64_precision():
    """NTP-64 round-trip error is sub-millisecond."""
    sent = [KNOWN_NS + i * 33_333_333 for i in range(20)]
    sender = nv.Stream(nv.Src.app(320, 240), nv.Sink.udp_rtp("127.0.0.1", 5524))
    receiver = nv.Stream(nv.Src.udp_rtp(5524), nv.Sink.app())
    sender.open()
    receiver.open()
    time.sleep(1)

    received = []
    for ts in sent:
        sender.send_frame(FRAME, timestamp_ns=ts)
        time.sleep(0.033)
        r = receiver.recv_frame(timeout_ms=50)
        if r and r.timestamp_ns is not None:
            received.append(r.timestamp_ns)

    sender.close()
    receiver.close()

    assert received, "no frames received from UDP receiver"
    for ts in received:
        nearest_error_ns = min(abs(ts - s) for s in sent)
        assert nearest_error_ns < 1_000_000, (  # < 1ms
            f"NTP-64 round-trip error {nearest_error_ns / 1000:.1f}µs ≥ 1ms"
        )


# ---------------------------------------------------------------------------
# File and images sources
# ---------------------------------------------------------------------------

def test_file_timestamps(video_file):
    """Src.file frames carry timestamps near wall clock."""
    stream = nv.Stream(nv.Src.file(video_file), nv.Sink.app())
    stream.open()
    frames = []
    while True:
        f = stream.recv_frame(timeout_ms=2000)
        if f is None:
            break
        frames.append(f)
    stream.close()

    ts_frames = [f for f in frames if f.timestamp_ns is not None]
    assert ts_frames, "no frames with timestamps from Src.file"
    now_ns = int(time.time() * 1e9)
    for f in ts_frames[:5]:
        assert abs(f.timestamp_ns - now_ns) < 30_000_000_000, (
            f"file ts {f.timestamp_ns / 1e9:.3f}s not near wall clock {now_ns / 1e9:.3f}s"
        )


def test_images_timestamps(images_dir):
    """Src.images frames carry timestamps near wall clock."""
    stream = nv.Stream(nv.Src.images(images_dir, fps=10), nv.Sink.app())
    stream.open()
    frames = []
    while True:
        f = stream.recv_frame(timeout_ms=3000)
        if f is None:
            break
        frames.append(f)
    stream.close()

    ts_frames = [f for f in frames if f.timestamp_ns is not None]
    assert ts_frames, "no frames with timestamps from Src.images"
    now_ns = int(time.time() * 1e9)
    for f in ts_frames[:3]:
        assert abs(f.timestamp_ns - now_ns) < 30_000_000_000, (
            f"images ts {f.timestamp_ns / 1e9:.3f}s not near wall clock {now_ns / 1e9:.3f}s"
        )


# ---------------------------------------------------------------------------
# Multi-sink timestamp forwarding through tee
# ---------------------------------------------------------------------------

def test_multisink_timestamps_raw_and_file(tmp_path):
    """Timestamps survive the tee fan-out: app (raw tee) and file (encoded tee).
    Verifies ReferenceTimestampMeta propagates through tee → encode → mux."""
    path = str(tmp_path / "out.mp4")
    stream = nv.Stream(
        nv.Src.app(160, 120, auto_timestamp=False),
        [nv.Sink.app(), nv.Sink.file(path)],
    )
    stream.open()

    sent = [KNOWN_NS + i * 33_333_333 for i in range(15)]
    received = []
    for ts in sent:
        stream.send_frame(bytes(160 * 120 * 3), timestamp_ns=ts)
        time.sleep(0.033)
        r = stream.recv_frame(timeout_ms=100)
        if r and r.timestamp_ns is not None:
            received.append(r.timestamp_ns)

    stream.close()

    # Timestamps should survive through the raw tee to appsink.
    matched = set(sent) & set(received)
    assert len(matched) >= 5, (
        f"only {len(matched)}/15 timestamps survived raw tee round-trip"
    )

    # File should also have been written (encoder got the same frames).
    import os
    assert os.path.getsize(path) > 0, "file sink empty — encoder branch broken"


def test_multisink_timestamps_encoded_tee():
    """Timestamps survive fan-out at the encoded level: app_encoded + fake.
    Verifies ReferenceTimestampMeta propagates through encode → tee_enc → appsink."""
    stream = nv.Stream(
        nv.Src.app(160, 120, auto_timestamp=False),
        [nv.Sink.app_encoded(), nv.Sink.fake()],
    )
    stream.open()

    sent = [KNOWN_NS + i * 33_333_333 for i in range(15)]
    for ts in sent:
        stream.send_frame(bytes(160 * 120 * 3), timestamp_ns=ts)
        time.sleep(0.033)

    received = []
    for _ in range(15):
        r = stream.recv_encoded(timeout_ms=200)
        if r and r.timestamp_ns is not None:
            received.append(r.timestamp_ns)

    stream.close()

    matched = set(sent) & set(received)
    assert len(matched) >= 5, (
        f"only {len(matched)}/15 timestamps survived encoded tee round-trip"
    )


def test_multisink_udp_timestamp_forwarding():
    """Timestamps survive: appsrc → encode → tee_enc → UDP RTP branch → NTP-64.
    Receiver decodes NTP-64 and checks the original KNOWN_NS timestamp arrives."""
    sender = nv.Stream(
        nv.Src.app(160, 120),
        [nv.Sink.udp_rtp("127.0.0.1", 5560), nv.Sink.fake()],
    )
    receiver = nv.Stream(nv.Src.udp_rtp(5560), nv.Sink.app())
    sender.open()
    receiver.open()
    time.sleep(1)

    received = []
    for i in range(20):
        sender.send_frame(FRAME, timestamp_ns=KNOWN_NS + i * 33_333_333)
        time.sleep(0.033)
        r = receiver.recv_frame(timeout_ms=50)
        if r and r.timestamp_ns is not None:
            received.append(r.timestamp_ns)

    sender.close()
    receiver.close()

    assert received, "no frames received from UDP receiver"
    for ts in received:
        assert abs(ts - KNOWN_NS) < 60_000_000_000, (
            f"ts {ts / 1e9:.3f}s not near KNOWN_NS — tee broke timestamp forwarding"
        )


# ---------------------------------------------------------------------------
# RTSP
# ---------------------------------------------------------------------------

@pytest.mark.xfail(reason="flaky: RTSP UDP→TCP fallback races the 10s source watchdog on loopback")
def test_rtsp_timestamps(rtsp_url):
    """RTSP timestamps (from RTCP SR) should be within 60s of wall clock."""
    stream = nv.Stream(nv.Src.rtsp(rtsp_url), nv.Sink.app())
    stream.open()

    # RTCP SR typically sent every 5s — poll for 2 full cycles before giving up
    got = False
    deadline = time.time() + 12.0
    while time.time() < deadline:
        r = stream.recv_frame()
        if r and r.timestamp_ns is not None:
            diff_s = abs(r.timestamp_ns / 1e9 - time.time())
            if diff_s < 60:
                got = True
                break
        else:
            time.sleep(0.01)
    stream.close()

    assert got, "no plausible RTCP SR timestamp received within 12s"
