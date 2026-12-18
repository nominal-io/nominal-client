"""End-to-end tests for the H.264 encoder fallbacks."""
import shutil
import subprocess
import sys

import nominal.video as nv
import pytest

if sys.platform == "darwin":
    ENCODERS = ["x264", "videotoolbox"]
elif sys.platform == "win32":
    ENCODERS = ["x264", "mfh264", "openh264"]
else:
    ENCODERS = ["x264", "openh264"]


@pytest.fixture
def force_encoder(monkeypatch):
    def _set(name):
        monkeypatch.setenv("NOMINAL_H264_ENCODER", name)
        actual = nv.h264_encoder()
        assert actual == name, (
            f"forced encoder={name!r} but h264_encoder() returned {actual!r}; "
            "is the corresponding gstreamer plugin installed?"
        )
    return _set


def _ffprobe_codec(path):
    if not shutil.which("ffprobe"):
        return None
    out = subprocess.check_output(
        ["ffprobe", "-v", "error", "-select_streams", "v:0",
         "-show_entries", "stream=codec_name", "-of", "csv=p=0", path],
        text=True,
    ).strip()
    return out or None


@pytest.mark.parametrize("encoder", ENCODERS)
def test_encoder_writes_h264_mp4(force_encoder, encoder, tmp_path):
    force_encoder(encoder)
    out = tmp_path / "out.mp4"
    with nv.Stream(nv.Src.test(), nv.Sink.file(str(out))) as s:
        s.run(2)
    assert out.exists() and out.stat().st_size > 0
    codec = _ffprobe_codec(str(out))
    if codec is not None:
        assert codec == "h264"


@pytest.mark.parametrize("encoder", ENCODERS)
def test_encoder_bitrate_units(force_encoder, encoder, tmp_path):
    """openh264enc takes bps but our API is kbps — make_encoder multiplies by
    1000. Without that multiplier 2000 kbps becomes 2000 bps and produces a
    tiny garbled file."""
    force_encoder(encoder)
    out = tmp_path / "out.mp4"
    opts = nv.StreamOptions(bitrate=2000, keyframe_interval=15)
    with nv.Stream(nv.Src.test(), nv.Sink.file(str(out)), opts) as s:
        s.run(2)
    assert out.stat().st_size > 50_000, (
        f"output suspiciously small ({out.stat().st_size} bytes) — possible "
        f"bps/kbps unit bug in {encoder} encoder configuration"
    )


@pytest.mark.parametrize("encoder", ENCODERS)
def test_encoder_with_raw_processing(force_encoder, encoder, tmp_path):
    """Resolution+fps+overlay enables the raw-processing path, which inserts an
    I420 capsfilter in front of the encoder. openh264enc only accepts I420 and
    vtenc_h264 is picky about caps."""
    force_encoder(encoder)
    out = tmp_path / "out.mp4"
    opts = nv.StreamOptions(
        resolution="320x240", fps=15, overlay=True, bitrate=1500, keyframe_interval=15
    )
    with nv.Stream(nv.Src.test(), nv.Sink.file(str(out)), opts) as s:
        s.run(2)
    assert out.exists() and out.stat().st_size > 0


def test_decoder_reads_h264_mp4(video_file, tmp_path):
    out = tmp_path / "out.mp4"
    with nv.Stream(nv.Src.file(video_file), nv.Sink.file(str(out))) as s:
        s.run(2)
    assert out.exists() and out.stat().st_size > 0


def _enc_test_to_file(video_file, tmp_path):
    out = tmp_path / "out.mp4"
    s = nv.Stream(nv.Src.test(), nv.Sink.file(str(out)))
    return s, lambda: out.stat().st_size > 0


def _enc_test_to_udp(video_file, tmp_path):
    return nv.Stream(nv.Src.test(), nv.Sink.udp_rtp("127.0.0.1", 5562)), None


def _enc_images_to_file(images_dir, tmp_path):
    out = tmp_path / "out.mp4"
    s = nv.Stream(nv.Src.images(images_dir, fps=10), nv.Sink.file(str(out)))
    return s, lambda: out.stat().st_size > 0


def _enc_file_to_file(video_file, tmp_path):
    out = tmp_path / "out.mp4"
    s = nv.Stream(nv.Src.file(video_file), nv.Sink.file(str(out)))
    return s, lambda: out.stat().st_size > 0


def _enc_file_to_udp(video_file, tmp_path):
    return nv.Stream(nv.Src.file(video_file), nv.Sink.udp_rtp("127.0.0.1", 5561)), None


ENC_PIPELINES = [
    ("test_to_file",   _enc_test_to_file,   None),
    ("test_to_udp",    _enc_test_to_udp,    None),
    ("images_to_file", _enc_images_to_file, "images_dir"),
    ("file_to_file",   _enc_file_to_file,   "video_file"),
    ("file_to_udp",    _enc_file_to_udp,    "video_file"),
]


@pytest.mark.parametrize("encoder", ENCODERS)
@pytest.mark.parametrize("desc,factory,needs", ENC_PIPELINES, ids=[p[0] for p in ENC_PIPELINES])
def test_encoder_matrix(request, force_encoder, encoder, desc, factory, needs, tmp_path):
    force_encoder(encoder)
    fixture_val = request.getfixturevalue(needs) if needs else None
    s, check = factory(fixture_val, tmp_path)
    with s:
        s.run(2)
    if check is not None:
        assert check(), "post-run check failed"


@pytest.mark.parametrize("encoder", ENCODERS)
def test_encoder_test_to_whip(force_encoder, encoder, whip_endpoint):
    force_encoder(encoder)
    with nv.Stream(nv.Src.test(), nv.Sink.whip(whip_endpoint)) as s:
        s.run(3)


def _dec_file_to_fake(video_file, tmp_path):
    return nv.Stream(nv.Src.file(video_file), nv.Sink.fake()), None


def _dec_file_to_app(video_file, tmp_path):
    return nv.Stream(nv.Src.file(video_file), nv.Sink.app()), None


def _dec_file_to_file(video_file, tmp_path):
    out = tmp_path / "out.mp4"
    s = nv.Stream(nv.Src.file(video_file), nv.Sink.file(str(out)))
    return s, lambda: out.stat().st_size > 0


def _dec_file_to_udp(video_file, tmp_path):
    return nv.Stream(nv.Src.file(video_file), nv.Sink.udp_rtp("127.0.0.1", 5570)), None


DEC_PIPELINES_FILE = [
    ("file_to_fake", _dec_file_to_fake),
    ("file_to_app",  _dec_file_to_app),
    ("file_to_file", _dec_file_to_file),
    ("file_to_udp",  _dec_file_to_udp),
]


@pytest.mark.parametrize("desc,factory", DEC_PIPELINES_FILE, ids=[p[0] for p in DEC_PIPELINES_FILE])
def test_decoder_matrix_file_src(desc, factory, video_file, tmp_path):
    s, check = factory(video_file, tmp_path)
    with s:
        s.run(2)
    if check is not None:
        assert check(), "post-run check failed"


def test_decoder_udp_to_app():
    port = 5580
    receiver = nv.Stream(nv.Src.udp_rtp(port), nv.Sink.app())
    receiver.open()
    sender = nv.Stream(nv.Src.test(), nv.Sink.udp_rtp("127.0.0.1", port))
    sender.open()
    try:
        got = 0
        for _ in range(30):
            if receiver.recv_frame(timeout_ms=2000) is not None:
                got += 1
                if got >= 3:
                    break
        assert got >= 3, f"got only {got} frames from UDP → decoder"
    finally:
        sender.close()
        receiver.close()


def test_decoder_rtsp_to_app(rtsp_url):
    stream = nv.Stream(nv.Src.rtsp(rtsp_url), nv.Sink.app())
    stream.open()
    try:
        got = 0
        for _ in range(60):
            if stream.recv_frame(timeout_ms=2000) is not None:
                got += 1
                if got >= 3:
                    break
        assert got >= 3, f"got only {got} frames from RTSP → decoder"
    finally:
        stream.close()


def test_decoder_rtsp_to_file(rtsp_url, tmp_path):
    out = tmp_path / "out.mp4"
    with nv.Stream(nv.Src.rtsp(rtsp_url), nv.Sink.file(str(out))) as s:
        s.run(3)
    assert out.stat().st_size > 0
