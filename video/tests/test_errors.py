"""Error message quality tests — verify GStreamer errors are readable."""
import nominal.video as nv
import pytest


def test_bad_camera_index():
    """A bad camera index should raise with the element name in the message."""
    with pytest.raises(RuntimeError, match=r"\[(?:v4l2src|avfvideosrc|mfvideosrc)"):
        nv.Stream(nv.Src.camera(device_index=99), nv.Sink.fake()).open()


def test_bad_file_path():
    """An unwritable path should raise with the element name in the message."""
    with pytest.raises(RuntimeError, match=r"\[filesink"):
        nv.Stream(nv.Src.test(), nv.Sink.file("/nonexistent_dir_xyz/out.mp4")).open()


def test_invalid_custom_element():
    """A bogus custom pipeline description should raise at build time."""
    with pytest.raises(RuntimeError):
        nv.Stream(nv.Src.custom("definitely_not_a_real_gst_element_xyz"), nv.Sink.fake()).open()


def test_bad_whip_endpoint():
    """A connection-refused WHIP endpoint should raise a clear RuntimeError."""
    with pytest.raises(RuntimeError, match="WHIP"):
        nv.Stream(
            nv.Src.test(),
            nv.Sink.whip("http://127.0.0.1:19999/nonexistent"),
        ).open()


@pytest.mark.parametrize("status", [401, 403])
def test_whip_auth_rejected(whip_stub, status):
    """A 401/403 from the WHIP server should raise a credentials error, not a generic one."""
    endpoint = whip_stub(status, '{"status":"error","error":"authentication error"}')
    with pytest.raises(RuntimeError, match=rf"WHIP server rejected credentials: {status}.*authentication error"):
        nv.Stream(nv.Src.test(), nv.Sink.whip(endpoint, token="expired")).open()


def test_whip_server_error_is_not_auth(whip_stub):
    """A 5xx from the WHIP server should raise the generic rejection, not the credentials error."""
    endpoint = whip_stub(500, "boom")
    with pytest.raises(RuntimeError, match=r"WHIP server rejected offer: 500"):
        nv.Stream(nv.Src.test(), nv.Sink.whip(endpoint)).open()


def test_run_then_close_is_safe():
    """Calling close() after run() should be a no-op, not crash."""
    stream = nv.Stream(nv.Src.test(), nv.Sink.fake())
    stream.open()
    stream.run(1)
    stream.close()  # already closed by run() — must not raise
