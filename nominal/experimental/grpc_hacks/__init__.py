"""Experimental: run the client's gRPC services over HTTP/JSON transcoding.

For networks where gRPC is blocked but ordinary HTTPS works. `with_http_shim` returns a copy of a
client whose gRPC services send each call to its HTTP/JSON route:

```python
from nominal.core import NominalClient
from nominal.experimental.grpc_hacks import with_http_shim

client = with_http_shim(NominalClient.from_profile("prod"))
```

Apply the shim after `nominal.experimental.as_user`. ``as_user`` rebuilds the client on a gRPC
channel, which discards a shim applied before it:

```python
client = with_http_shim(as_user(NominalClient.from_profile("prod"), user_rid))
```

Server-streaming RPCs are unavailable over the shim, and this API may change or be removed.
"""

from __future__ import annotations

import dataclasses
import logging

from nominal.core._clientsbunch import NO_RETRY_METHODS
from nominal.core.client import NominalClient
from nominal.experimental.grpc_hacks._transcode import HttpTranscodeChannel, TranscodeError

__all__ = [
    "with_http_shim",
    "TranscodeError",
]

logger = logging.getLogger(__name__)


def _is_grpc_stub(value: object) -> bool:
    """True if `value` is a generated gRPC stub (`*ServiceStub` from a `*_pb2_grpc` module).

    Distinguishes gRPC stubs from conjure/HTTP service clients and plain fields on the ClientsBunch,
    so the shim can discover them without a hardcoded list.
    """
    cls = type(value)
    return cls.__name__.endswith("Stub") and "_pb2_grpc" in getattr(cls, "__module__", "")


def with_http_shim(client: NominalClient) -> NominalClient:
    """Return a copy of ``client`` whose gRPC services speak HTTP/JSON transcoding.

    Every gRPC service on the client is rebound onto an HTTP channel that reuses the client's auth, TLS,
    retry configuration, and header provider. Conjure services are left as they are.

    Args:
        client: The client to copy, e.g. from `NominalClient.from_profile`.

            **Note:** Apply `nominal.experimental.as_user` first. ``as_user(with_http_shim(client))``
            rebuilds the client on a gRPC channel and loses the shim.

    Returns:
        A copy of ``client`` with its gRPC services routed over HTTP transcoding.

    Raises:
        TranscodeError: If a gRPC service has a unary method without a ``google.api.http`` annotation
            (the installed ``nominal-api-protos`` may predate it), or the client has no gRPC services.

    Note:
        Server-streaming RPCs raise `TranscodeError` when called. This API may change or be removed.
    """
    cb = client._clients
    channel = HttpTranscodeChannel(
        api_base_url=cb._api_base_url,
        service_config=cb._service_config,
        user_agent=cb._user_agent,
        auth_header=cb.auth_header,
        header_provider=cb.header_provider,
        no_retry_methods=NO_RETRY_METHODS,
    )
    replacements = {}
    for f in dataclasses.fields(cb):
        stub = getattr(cb, f.name)
        if not _is_grpc_stub(stub):
            continue
        try:
            replacements[f.name] = type(stub)(channel)  # eager: validates every method's annotation
        except TranscodeError as e:
            raise TranscodeError(f"cannot HTTP-shim gRPC service {type(stub).__name__} (field {f.name!r}): {e}") from e

    if not replacements:
        raise TranscodeError("no gRPC services found on the client to shim")

    logger.info(
        "HTTP-transcode shim active for %s: %d gRPC service(s) [%s]",
        cb._api_base_url,
        len(replacements),
        ", ".join(sorted(replacements)),
    )
    rebound = dataclasses.replace(cb, **replacements)
    return dataclasses.replace(client, _clients=rebound)
