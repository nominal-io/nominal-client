"""WHIP credential refresh — the refresh_credentials hook on Sink.whip."""
import subprocess
import sys
from pathlib import Path

import nominal.video as nv
import pytest

AUTH_ERROR = '{"status":"error","error":"authentication error"}'


def counting(fn):
    """Wrap a hook so tests can assert how often nominal-video called it."""
    def hook():
        hook.calls += 1
        return fn()
    hook.calls = 0
    return hook


@pytest.mark.parametrize("status", [401, 403])
def test_refresh_switches_and_reuses_credentials(whip_stub, status):
    """A rejected token is refreshed once. A second stream uses the new credentials directly."""
    stale = whip_stub(status, AUTH_ERROR)
    fresh = whip_stub(500, "boom")
    hook = counting(lambda: (fresh, "new"))
    sink = nv.Sink.whip(stale, token="old", refresh_credentials=hook)
    for _ in range(2):
        with pytest.raises(RuntimeError, match=r"WHIP server rejected offer: 500"):
            nv.Stream(nv.Src.test(), sink).open()
    assert hook.calls == 1
    assert whip_stub.requests == [(stale, "Bearer old"), (fresh, "Bearer new"), (fresh, "Bearer new")]


def test_refreshed_credentials_rejected(whip_stub):
    """If the refreshed credentials are rejected too, the credentials error is raised."""
    endpoint = whip_stub(401, AUTH_ERROR)
    hook = counting(lambda: (endpoint, "new"))
    with pytest.raises(RuntimeError, match=r"WHIP server rejected credentials: 401"):
        nv.Stream(nv.Src.test(), nv.Sink.whip(endpoint, token="old", refresh_credentials=hook)).open()
    assert hook.calls == 1
    assert whip_stub.requests == [(endpoint, "Bearer old"), (endpoint, "Bearer new")]


def test_refresh_hook_raises(whip_stub):
    """An exception from the hook is reported with its type and message."""
    endpoint = whip_stub(401, AUTH_ERROR)

    def hook():
        raise ValueError("boom")

    with pytest.raises(RuntimeError, match=r"credential refresh failed: ValueError: boom"):
        nv.Stream(nv.Src.test(), nv.Sink.whip(endpoint, token="old", refresh_credentials=hook)).open()
    assert len(whip_stub.requests) == 1


def test_refresh_hook_wrong_return_type(whip_stub):
    """A hook that doesn't return (endpoint, token) is reported as a TypeError."""
    endpoint = whip_stub(401, AUTH_ERROR)
    with pytest.raises(RuntimeError, match=r"credential refresh failed: TypeError"):
        nv.Stream(nv.Src.test(), nv.Sink.whip(endpoint, refresh_credentials=lambda: 42)).open()


def test_server_error_does_not_refresh(whip_stub):
    """Only 401/403 call the hook."""
    endpoint = whip_stub(500, "boom")
    hook = counting(lambda: (endpoint, "new"))
    with pytest.raises(RuntimeError, match=r"WHIP server rejected offer: 500"):
        nv.Stream(nv.Src.test(), nv.Sink.whip(endpoint, refresh_credentials=hook)).open()
    assert hook.calls == 0


def test_refresh_hook_must_be_callable():
    with pytest.raises(TypeError, match="refresh_credentials must be callable"):
        nv.Sink.whip("http://127.0.0.1:19999/whip", refresh_credentials=42)


def test_refresh_recovers_stream(whip_stub, whip_endpoint):
    """A stream whose first endpoint 401s connects to the endpoint the hook returns."""
    stale = whip_stub(401, AUTH_ERROR)
    hook = counting(lambda: (whip_endpoint, None))
    with nv.Stream(nv.Src.test(), nv.Sink.whip(stale, token="old", refresh_credentials=hook)) as stream:
        stream.run(1)
    assert hook.calls == 1


@pytest.mark.parametrize("method", ["send_frame", "send_encoded"])
@pytest.mark.parametrize("after_refresh", ["close", "keep_open", "overlap"])
def test_sender_refresh(whip_endpoint, whip_stub, tmp_path, method, after_refresh):
    """Sender recovery negotiates one replacement, including when close races the refresh."""
    stale = whip_stub(401, AUTH_ERROR, redirect_first_to=whip_endpoint)
    fresh = whip_stub(500, "unexpected offer", redirect_first_to=whip_endpoint)
    # A GIL deadlock freezes every Python thread, so the parent owns the timeout.
    child = subprocess.run(
        [sys.executable, str(Path(__file__).with_name("whip_send_child.py")), stale, fresh, method, after_refresh],
        cwd=tmp_path, capture_output=True, text=True, timeout=30, check=False,
    )
    assert child.returncode == 0, child.stderr
    assert child.stderr.count("[stream] reconnected") == 1, child.stderr
    assert whip_stub.requests == [
        (stale, "Bearer old"),  # open
        (stale, "Bearer old"),  # sender reconnect
        (fresh, "Bearer new"),  # sender retries after the refresh callback
    ]
