import os
import socket
import struct
import threading
import zlib
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import NoReturn
from urllib.parse import urlsplit

import nominal.video as nv
import pytest

RTSP_URL = os.environ.get("NV_TEST_RTSP_URL", "rtsp://127.0.0.1:8554/rtsp-source")
# CI gives each pytest worker its own MediaMTX publisher path.
WHIP_ENDPOINT = os.environ.get("NV_TEST_WHIP_ENDPOINT", "http://127.0.0.1:8889/mystream/whip").replace(
    "{worker}", os.environ.get("PYTEST_XDIST_WORKER", "local")
)


def _media_unavailable(reason: str) -> NoReturn:
    """Fail when the runner provides MediaMTX, but allow local tests without a server."""
    if os.environ.get("NV_TEST_REQUIRE_MEDIA") == "1":
        pytest.fail(reason)
    pytest.skip(reason)


def _port_open(host, port, timeout=0.5):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


@pytest.fixture(scope="session")
def rtsp_url(whip_endpoint):
    """Publish a test stream via WHIP so the RTSP URL is available, then yield the URL."""
    import time
    rtsp = urlsplit(RTSP_URL)
    if not _port_open(rtsp.hostname, rtsp.port or 554):
        _media_unavailable(f"no RTSP server at {rtsp.netloc}")
    if worker := os.environ.get("PYTEST_XDIST_WORKER"):
        rtsp = rtsp._replace(path=f"{rtsp.path.rstrip('/')}-{worker}")
    # Keep the session publisher on the RTSP input path so WHIP outputs cannot displace it.
    publisher = urlsplit(whip_endpoint)._replace(path=rtsp.path.rstrip("/") + "/whip").geturl()
    # Push a test pattern so the RTSP path exists. Use ReconnectOptions so
    # transient WHIP ICE drops during the session don't unpublish the stream
    # and leave later RTSP-consuming tests with a 404.
    sender = nv.Stream(
        nv.Src.test(),
        nv.Sink.whip(publisher),
        nv.StreamOptions(reconnect=nv.ReconnectOptions(retry_delay_s=1.0)),
    )
    try:
        sender.open()
    except RuntimeError as e:
        _media_unavailable(f"could not publish test stream via WHIP: {e}")
    time.sleep(2)  # let mediamtx register the stream
    yield rtsp.geturl()
    try:
        sender.close()
    except RuntimeError:
        pass


@pytest.fixture(scope="session")
def whip_endpoint():
    """Return the configured WHIP endpoint after checking reachability."""
    parsed = urlsplit(WHIP_ENDPOINT)
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if not _port_open(parsed.hostname, port):
        _media_unavailable(f"no WHIP server at {parsed.hostname}:{port}")
    return WHIP_ENDPOINT


class WhipStub:
    """Record WHIP offers and return the configured response after an optional first redirect."""

    def __init__(self):
        self.requests = []  # (endpoint, Authorization header) in arrival order
        self._servers = []

    def __call__(self, status, body, *, redirect_first_to=None):
        requests = self.requests

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                nonlocal redirect_first_to
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                requests.append((self.server.endpoint, self.headers.get("Authorization")))
                if redirect_first_to is not None:
                    self.send_response(307)
                    self.send_header("Location", redirect_first_to)
                    self.end_headers()
                    redirect_first_to = None
                    return
                payload = body.encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args):
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        server.endpoint = f"http://127.0.0.1:{server.server_port}/mystream/whip"
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self._servers.append(server)
        return server.endpoint

    def close(self):
        for server in self._servers:
            server.shutdown()
            server.server_close()


@pytest.fixture
def whip_stub():
    stub = WhipStub()
    yield stub
    stub.close()


def _make_png(width, height, gray=128):
    """Return bytes of a minimal valid single-channel PNG."""
    def chunk(tag, data):
        payload = tag + data
        return (struct.pack(">I", len(data)) + payload +
                struct.pack(">I", zlib.crc32(payload) & 0xFFFFFFFF))
    header = b"\x89PNG\r\n\x1a\n"
    ihdr = chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0))
    raw = b"".join(b"\x00" + bytes([gray] * width) for _ in range(height))
    idat = chunk(b"IDAT", zlib.compress(raw))
    iend = chunk(b"IEND", b"")
    return header + ihdr + idat + iend


@pytest.fixture(scope="session")
def video_file(tmp_path_factory):
    """A short H264 test-pattern MP4 file (2 s) shared across file-source tests."""
    path = str(tmp_path_factory.mktemp("video") / "test.mp4")
    with nv.Stream(nv.Src.test(), nv.Sink.file(path)) as s:
        s.run(seconds=2)
    return path


@pytest.fixture(scope="session")
def images_dir(tmp_path_factory):
    """A directory of 20 PNG frames (160×120) shared across image-source tests."""
    d = tmp_path_factory.mktemp("images")
    for i in range(20):
        (d / f"frame_{i:04d}.png").write_bytes(_make_png(160, 120, gray=i * 10))
    return str(d)


@pytest.fixture(scope="session")
def udp_sender():
    """A long-running test→UDP sender shared across UDP input tests."""
    import time
    stream = nv.Stream(nv.Src.test(), nv.Sink.udp_rtp("127.0.0.1", 5510))
    stream.open()
    time.sleep(1)  # let it start producing
    yield stream
    stream.close()
