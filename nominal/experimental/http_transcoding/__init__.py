"""Experimental: run the client's gRPC services over HTTP/JSON transcoding.

For networks where gRPC is blocked but ordinary HTTPS works. `with_http_shim` returns a copy of a
client whose gRPC services send each call to its HTTP/JSON route:

```python
from nominal.core import NominalClient
from nominal.experimental.http_transcoding import with_http_shim

client = with_http_shim(NominalClient.from_profile("prod"))
```

The copy keeps the transport when it is rebuilt, so it composes with `nominal.experimental.as_user` in
either order.

Server-streaming calls yield protobuf messages. HTTP chunk boundaries can differ from those in
gRPC, so read the entire stream to reconstruct the payload.

This experimental API may change or be removed.
"""

from __future__ import annotations

import dataclasses
from functools import partial

from nominal.core.client import NominalClient
from nominal.experimental.http_transcoding._transcode import HttpTranscodeChannel, TranscodeError

__all__ = [
    "with_http_shim",
    "TranscodeError",
]


def with_http_shim(client: NominalClient, *, supports_nested_query_params: bool = False) -> NominalClient:
    """Return a copy of ``client`` whose gRPC services speak HTTP/JSON transcoding.

    The copy is built from the client's own configuration, so it keeps the client's auth, TLS, retry
    settings and extra headers. Its Conjure services are unaffected.

    If a method lacks a supported HTTP route, calling it raises ``TranscodeError`` before sending
    the request. You can still use other methods on the same client.

    Args:
        client: The client to copy, e.g. from `NominalClient.from_profile`.
        supports_nested_query_params: Enable dotted query parameters such as the folder path in a drive
            listing. Set this only after verifying the gateway honors them. Older gateways silently ignore
            them and can return a drive-wide listing. By default a call raises `TranscodeError` if every
            available route requires a dotted query parameter or otherwise cannot carry the request.

    Returns:
        A copy of ``client`` with its gRPC services routed over HTTP transcoding.

    Note:
        This API may change or be removed.
    """
    factory = partial(HttpTranscodeChannel, supports_nested_query_params=supports_nested_query_params)
    return dataclasses.replace(client, _clients=client._clients.rebuild(grpc_channel_factory=factory))
