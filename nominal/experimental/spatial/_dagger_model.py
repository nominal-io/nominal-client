"""Compose existing frame partitions without rebuilding their spatial trees."""

from __future__ import annotations

import math
import ssl
import struct
import time
from collections.abc import Sequence
from urllib.parse import urlencode, urlsplit, urlunsplit
from uuid import UUID

# Dagger linear-BVH model format 3, bincode 1 fixed-width little-endian encoding:
# global AABB (mins, maxs), geometry enum, then the partition vector length.
# Partition records remain opaque, preserving their GUIDs, translations,
# archetypes, interners, and selected leaf ranges byte for byte.
_MODEL_HEADER = struct.Struct("<6dIQ")
_MODEL_FORMAT = 3
_LINEAR_BVH_VARIANT = struct.pack("<I", 0)


def compose_models(model_files: Sequence[bytes]) -> bytes:
    """Combine format-3 manifests whose partition objects already exist remotely."""
    if not model_files:
        raise ValueError("At least one frame model is required")
    minimum = [math.inf, math.inf, math.inf]
    maximum = [-math.inf, -math.inf, -math.inf]
    geometry: int | None = None
    partition_count = 0
    payloads: list[bytes] = []
    for model in model_files:
        if len(model) <= _MODEL_HEADER.size:
            raise ValueError("A frame model must contain a format-3 header and partition records")
        x0, y0, z0, x1, y1, z1, kind, count = _MODEL_HEADER.unpack_from(model)
        bounds = (x0, y0, z0, x1, y1, z1)
        if not all(math.isfinite(value) for value in bounds) or any(bounds[i] > bounds[i + 3] for i in range(3)):
            raise ValueError("Frame model has invalid spatial bounds")
        if kind not in (0, 1, 2) or count == 0:
            raise ValueError("Frame model has unsupported geometry or no partitions")
        if geometry is not None and kind != geometry:
            raise ValueError("Frame models must have the same geometry type")
        geometry = kind
        partition_count += count
        for axis in range(3):
            minimum[axis] = min(minimum[axis], bounds[axis])
            maximum[axis] = max(maximum[axis], bounds[axis + 3])
        payloads.append(model[_MODEL_HEADER.size :])
    header = _MODEL_HEADER.pack(*minimum, *maximum, geometry, partition_count)
    return b"".join((header, *payloads))


def publish_model(
    dagger_url: str,
    auth_header: str,
    tenant: str,
    object_space: str,
    model_uuid: str,
    model_file: bytes,
    *,
    timeout: float = 60.0,
    trust_store_path: str | None = None,
) -> None:
    """Publish a new manifest referencing already-imported objects in the same object space.

    The upload is successful only after Dagger confirms its commit. This does not
    append to or replace an existing UUID. A missing-object request aborts instead
    of pretending to upload data that the caller has not supplied.
    """
    try:
        from websockets.exceptions import ConnectionClosedOK
        from websockets.sync.client import connect
    except ImportError as error:
        raise ImportError("Frame composition requires the spatial extra: pip install 'nominal[spatial]'") from error

    if timeout <= 0 or not math.isfinite(timeout):
        raise ValueError("timeout must be finite and positive")
    if len(model_file) <= _MODEL_HEADER.size:
        raise ValueError("A composed format-3 model manifest is required")
    base = urlsplit(dagger_url)
    if base.scheme not in ("http", "https") or not base.netloc or base.query or base.fragment:
        raise ValueError("dagger_url must be an HTTP(S) service base URL without a query or fragment")
    query = urlencode(
        {"tenant": str(UUID(tenant)), "object-space": str(UUID(object_space)), "format-version": _MODEL_FORMAT}
    )
    endpoint = urlunsplit(
        (
            "wss" if base.scheme == "https" else "ws",
            base.netloc,
            base.path.rstrip("/") + "/v4/uploads/" + str(UUID(model_uuid)),
            query,
            "",
        )
    )
    deadline = time.monotonic() + timeout
    with connect(
        endpoint,
        ssl=ssl.create_default_context(cafile=trust_store_path) if base.scheme == "https" else None,
        additional_headers={"Authorization": auth_header},
        open_timeout=timeout,
        close_timeout=min(timeout, 5.0),
        max_size=64 * 1024 * 1024,
    ) as socket:
        socket.send(_LINEAR_BVH_VARIANT + model_file)
        try:
            socket.recv(timeout=max(0.0, deadline - time.monotonic()))
        except ConnectionClosedOK as closed:
            if closed.rcvd is not None and closed.rcvd.code == 1000 and closed.rcvd.reason == "upload complete":
                return
            raise RuntimeError("Dagger closed the connection without confirming the model commit") from closed
        raise RuntimeError(
            "Dagger requested missing objects: finish all source frame imports in the same object space "
            "before composing"
        )
