"""Format-3 composition and the existing Dagger replication boundary."""

from __future__ import annotations

import struct
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import uuid4

import pytest

from nominal.experimental.spatial._dagger_model import compose_models, publish_model

_HEADER = struct.Struct("<6dIQ")


def test_composition_unions_bounds_and_preserves_all_partition_records() -> None:
    """A frame can contain multiple partitions, and every opaque record survives."""
    first = _HEADER.pack(-2, 0, 1, 3, 4, 5, 2, 2) + b"first-and-second-partition"
    second = _HEADER.pack(0, -4, -1, 9, 3, 7, 2, 1) + b"third-partition"
    composed = compose_models([first, second])
    assert _HEADER.unpack_from(composed) == (-2, -4, -1, 9, 4, 7, 2, 3)
    assert composed[60:] == b"first-and-second-partitionthird-partition"


@pytest.mark.parametrize(
    "models",
    [
        [],
        [b"truncated"],
        [_HEADER.pack(0, 0, 0, 1, 1, 1, 2, 0) + b"x"],
        [_HEADER.pack(0, 0, 0, 1, 1, 1, 2, 1) + b"x", _HEADER.pack(0, 0, 0, 1, 1, 1, 1, 1) + b"y"],
    ],
)
def test_invalid_models_fail_before_upload(models: list[bytes]) -> None:
    """Empty, malformed, and mixed-geometry inputs cannot create a composite."""
    with pytest.raises(ValueError):
        compose_models(models)


@contextmanager
def _upload_server(
    *, missing_object: bool = False, reason: str = "upload complete"
) -> Iterator[tuple[str, list[bytes]]]:
    from websockets.sync.server import ServerConnection, serve

    received: list[bytes] = []

    def receive(socket: ServerConnection) -> None:
        payload = socket.recv()
        assert isinstance(payload, bytes)
        received.append(payload)
        if missing_object:
            socket.send(b"missing-object-key")
        else:
            socket.close(1000, reason)

    with serve(receive, "127.0.0.1", 0) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.socket.getsockname()[1]}", received
        finally:
            server.shutdown()
            thread.join(timeout=5)


def test_publisher_sends_real_binary_model_envelope_and_waits_for_commit() -> None:
    """The transport uses Dagger's LinearBvh enum envelope and commit close frame."""
    model = _HEADER.pack(0, 0, 0, 1, 1, 1, 2, 1) + b"partition"
    with _upload_server() as (url, received):
        publish_model(url, "Bearer test-only", str(uuid4()), str(uuid4()), str(uuid4()), model, timeout=5)
    assert received == [struct.pack("<I", 0) + model]


def test_publisher_rejects_missing_objects_instead_of_acknowledging_them() -> None:
    """References to unavailable source objects cannot produce a false success."""
    model = _HEADER.pack(0, 0, 0, 1, 1, 1, 2, 1) + b"partition"
    with _upload_server(missing_object=True) as (url, _received), pytest.raises(RuntimeError, match="missing objects"):
        publish_model(url, "Bearer test-only", str(uuid4()), str(uuid4()), str(uuid4()), model, timeout=5)


def test_normal_close_without_commit_confirmation_is_not_success() -> None:
    """A proxy shutdown cannot be mistaken for the server confirming a model commit."""
    model = _HEADER.pack(0, 0, 0, 1, 1, 1, 2, 1) + b"partition"
    with _upload_server(reason="going away") as (url, _received), pytest.raises(RuntimeError, match="confirming"):
        publish_model(url, "Bearer test-only", str(uuid4()), str(uuid4()), str(uuid4()), model, timeout=5)
