"""gRPC transport plumbing for the Nominal client.

This module is the gRPC analogue of the conjure transport in `_utils.networking`: it builds a single,
shared, fully-configured `grpc.Channel` (`create_grpc_channel`) that each backend gRPC service binds its
generated stub to, so every stub shares that one channel.

The channel is configured to track the conjure HTTP transport as closely as gRPC allows:

- HTTP URLs allow plaintext gRPC only for literal loopback IP addresses; HTTPS URLs select TLS.
- For TLS, roots combine the configured trust store and the OS trust store (`_grpc_root_certificates`).
- Retry mirrors conjure's `RetryWithJitter`, with explicit per-method opt-outs (`_service_config_json`).
- Per-call auth metadata and a default deadline are injected by client interceptors, so call sites never
  pass `metadata=` / `timeout=` themselves.
"""

from __future__ import annotations

import json
import ssl
import sys
from abc import abstractmethod
from collections import namedtuple
from collections.abc import Mapping
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterator, Protocol, TypeVar
from urllib.parse import urlparse

import grpc
from conjure_python_client import ServiceConfiguration

from nominal.core._utils.ai_agent import AI_AGENT_HEADER, ai_agent_header_value
from nominal.core._utils.networking import HeaderProvider, raise_header_conflict, validate_api_base_url
from nominal.exceptions import (
    NominalAlreadyExistsError,
    NominalAuthenticationError,
    NominalConflictError,
    NominalDeadlineExceededError,
    NominalError,
    NominalFailedPreconditionError,
    NominalInternalError,
    NominalInvalidArgumentError,
    NominalNotFoundError,
    NominalPermissionDeniedError,
    NominalResourceExhaustedError,
    NominalUnavailableError,
    NominalUnknownError,
)

TStub_co = TypeVar("TStub_co", covariant=True)


class GrpcChannelFactory(Protocol):
    """Builds the channel a client binds its gRPC services to. `create_grpc_channel` is the default one."""

    def __call__(
        self,
        *,
        api_base_url: str,
        service_config: ServiceConfiguration,
        user_agent: str,
        auth_header: str,
        header_provider: HeaderProvider | None,
        no_retry_methods: tuple[tuple[str, str], ...],
        minimum_timeouts: Mapping[str, float] | None = None,
    ) -> grpc.Channel: ...


class GRPCStub(Protocol[TStub_co]):
    """A generated gRPC stub class, viewed as a callable that binds itself to a channel.

    Generated ``*_pb2_grpc`` stub classes are constructed as ``StubClass(channel)``. Annotating a stub
    class as ``GRPCStub[StubClass]`` rather than ``type[StubClass]`` lets mypy see that channel-accepting
    constructor, so callers can build stubs without a ``# type: ignore[call-arg]``.
    """

    def __call__(self, channel: grpc.Channel) -> TStub_co: ...


# gRPC channel-arg ints are int32; 2**31 - 1 (~2 GiB) lifts the 4 MB default receive cap without overflowing.
_MAX_MESSAGE_LENGTH = 2**31 - 1
_AI_AGENT_METADATA_KEY = AI_AGENT_HEADER.lower()
# gRPC status codes we retry, mapped from conjure's retryable HTTP statuses (503 -> UNAVAILABLE,
# 429 -> RESOURCE_EXHAUSTED; 308 has no gRPC analogue). Connection/read failures also surface as UNAVAILABLE.
_RETRYABLE_STATUS = ("UNAVAILABLE", "RESOURCE_EXHAUSTED")
# Backoff ceiling; matches urllib3 Retry.DEFAULT_BACKOFF_MAX, the cap conjure's RetryWithJitter uses.
_MAX_BACKOFF_S = 120
# A channel with no call for this long closes its connection and opens a new one on the next call. A
# connection left idle for several minutes can die without notice, and a call sent on it then gets no answer
# until its deadline. gRPC's default of 30 minutes keeps idle connections far past that point.
# Keepalive pings are deliberately not used. They fail a waiting call as UNAVAILABLE, which the retry policy
# replays even when the server already ran it, and their ping timeout breaks large transfers on slow links.
_CLIENT_IDLE_TIMEOUT_MS = 60_000


def api_base_url_to_grpc_target(api_base_url: str) -> str:
    """Derive a gRPC target (``host:port``) from an API base URL, e.g. ``https://api.x/api`` -> ``api.x``."""
    parsed = urlparse(api_base_url)
    if not parsed.netloc:
        raise ValueError(f"Could not derive gRPC target from API base URL: {api_base_url}")
    return parsed.netloc


@lru_cache(maxsize=None)
def _grpc_root_certificates(trust_store_path: str | None) -> bytes | None:
    """Build the PEM trust bundle for the channel: the configured trust store UNION the OS trust store.

    This is the gRPC counterpart to the conjure path's `truststore` integration. gRPC (BoringSSL) cannot
    consult the OS trust store on demand, so it is materialised into a static PEM bundle using only the
    standard library (no subprocess, no FFI):

    - Windows: the ``ROOT``/``CA`` system stores via ``SSLContext.load_default_certs`` (which honours
      per-cert SERVER_AUTH trust, so GPO/MDM-pushed enterprise roots are included).
    - macOS: nothing extra — OpenSSL ignores the Keychain, so ``trust_store_path`` is the only source
      (corporate macOS users supply their CA via ``trust_store_path``).
    - Linux/other unix: the OS default CA bundle file (``ssl.get_default_verify_paths().cafile``).

    Returns ``None`` (not ``b""``) when no roots are found, so the caller falls back to gRPC's built-in
    defaults; an empty bundle would instead be an empty trust store that fails every handshake.

    Cached per process. The result also depends on ``sys.platform`` (constant per process), which is
    therefore intentionally omitted from the cache key.
    """
    parts: list[bytes] = []
    if trust_store_path is not None:
        parts.append(Path(trust_store_path).read_bytes())
    match sys.platform:
        case "win32":
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.load_default_certs(ssl.Purpose.SERVER_AUTH)
            parts += [ssl.DER_cert_to_PEM_cert(der).encode() for der in ctx.get_ca_certs(binary_form=True)]
        case "darwin":
            pass  # OpenSSL can't read the Keychain; trust_store_path is the only macOS source
        case _:  # linux and other unix-likes
            cafile = ssl.get_default_verify_paths().cafile
            if cafile and Path(cafile).exists():
                parts.append(Path(cafile).read_bytes())
    return b"\n".join(parts) if parts else None


def _service_config_json(
    service_config: ServiceConfiguration, no_retry_methods: tuple[tuple[str, str], ...] = ()
) -> str:
    """Build the gRPC service config JSON, with native retries and explicit per-method opt-outs.

    This mirrors the conjure HTTP path (`RetryWithJitter` in `_utils.networking`): the same attempt count
    (`max_num_retries`), the same status mapping (503 -> UNAVAILABLE, 429 -> RESOURCE_EXHAUSTED; 308 has no
    gRPC analogue), jittered exponential backoff (`initialBackoff = backoff_slot_size`, x2 per attempt,
    capped at 120s). ``no_retry_methods`` contains (fully-qualified service, method) pairs
    whose application-level replay is unsafe. More-specific entries override the wildcard policy.

    Two intentional divergences from conjure's `RetryWithJitter`:

    - First-retry backoff: conjure's first retry is immediate (0); gRPC requires `initialBackoff > 0`, so
      our first retry waits ~uniform(0, backoff_slot_size) instead.
    - Commit state: gRPC only retries *uncommitted* RPCs (it stops once any response has been received),
      whereas conjure (urllib3) retries the whole request regardless. This only changes behaviour for
      streaming RPCs (a partial response received mid-stream); for unary calls the two are equivalent.
      The experimental uploader recreates each UploadFile request stream in its own throttle/file retry
      loops when native retries are exhausted or the request has already committed.
    """
    return json.dumps(
        {
            "methodConfig": [
                {
                    "name": [{}],  # an empty name matches every method on the channel
                    "retryPolicy": {
                        "maxAttempts": service_config.max_num_retries + 1,  # gRPC counts the first try
                        "initialBackoff": f"{service_config.backoff_slot_size / 1000}s",
                        "maxBackoff": f"{_MAX_BACKOFF_S}s",
                        "backoffMultiplier": 2,
                        "retryableStatusCodes": list(_RETRYABLE_STATUS),
                    },
                },
                *({"name": [{"service": service, "method": method}]} for service, method in no_retry_methods),
            ]
        }
    )


# The 6-field shape of grpc.ClientCallDetails. Subclassing the namedtuple lets interceptors build an
# immutable, attribute-compatible copy of the call details; grpc.ClientCallDetails itself is abstract.
class _ClientCallDetails(
    namedtuple("_ClientCallDetails", ("method", "timeout", "metadata", "credentials", "wait_for_ready", "compression")),
    grpc.ClientCallDetails,
):
    pass


def _replace_call_details(details: grpc.ClientCallDetails, **changes: Any) -> _ClientCallDetails:
    """Return a `_ClientCallDetails` copy of `details` with the named fields overridden.

    Centralises the 6-field copy so each interceptor only states the single field it changes.
    """
    fields: dict[str, Any] = {
        "method": details.method,
        "timeout": details.timeout,
        "metadata": details.metadata,
        "credentials": details.credentials,
        "wait_for_ready": details.wait_for_ready,
        "compression": details.compression,
    }
    fields.update(changes)
    return _ClientCallDetails(**fields)


class _ClientCallDetailsInterceptor(
    grpc.UnaryUnaryClientInterceptor,
    grpc.UnaryStreamClientInterceptor,
    grpc.StreamUnaryClientInterceptor,
    grpc.StreamStreamClientInterceptor,
):
    """Base for interceptors that rewrite the outgoing `ClientCallDetails`.

    gRPC requires a separate ``intercept_*`` method per RPC kind (unary-unary, unary-stream, ...), but each
    does the same thing here: rewrite the call details, then continue. Subclasses implement only `_amend`
    and inherit all four methods, so an interceptor's intent lives in exactly one place.
    """

    @abstractmethod
    def _amend(self, details: grpc.ClientCallDetails) -> grpc.ClientCallDetails:
        """Return the call details to use (a `_ClientCallDetails`, or `details` unchanged to pass through)."""

    def intercept_unary_unary(self, continuation: Any, client_call_details: Any, request: Any) -> Any:
        return continuation(self._amend(client_call_details), request)

    def intercept_unary_stream(self, continuation: Any, client_call_details: Any, request: Any) -> Any:
        return continuation(self._amend(client_call_details), request)

    def intercept_stream_unary(self, continuation: Any, client_call_details: Any, request_iterator: Any) -> Any:
        return continuation(self._amend(client_call_details), request_iterator)

    def intercept_stream_stream(self, continuation: Any, client_call_details: Any, request_iterator: Any) -> Any:
        return continuation(self._amend(client_call_details), request_iterator)


class _AuthMetadataInterceptor(_ClientCallDetailsInterceptor):
    """Adds the bearer auth header, any HeaderProvider headers, and the AI agent header to every call's metadata.

    The gRPC equivalent of conjure's `HeaderProviderSession`: the token and extra headers are injected here
    so call sites never pass `metadata=`. A HeaderProvider header that collides with an already-set header
    (including ``authorization``) raises `HeaderConflictError`, matching the HTTP path. A HeaderProvider value for
    the AI agent header wins, as it does over the HTTP session default.
    """

    def __init__(self, auth_header: str, header_provider: HeaderProvider | None) -> None:
        self._auth_header = auth_header
        self._header_provider = header_provider
        self._ai_agent = ai_agent_header_value()

    def _amend(self, details: grpc.ClientCallDetails) -> _ClientCallDetails:
        # gRPC metadata keys must be lowercase ASCII, so keys are lowercased before comparison and use.
        metadata = list(details.metadata or [])
        existing = {key.lower() for key, _ in metadata}
        if "authorization" in existing:
            raise_header_conflict("authorization")
        metadata.append(("authorization", self._auth_header))
        existing.add("authorization")
        if self._header_provider is not None:
            for key, value in self._header_provider.headers().items():
                lowered = key.lower()
                if lowered in existing:
                    raise_header_conflict(key)
                metadata.append((lowered, value))
                existing.add(lowered)
        if _AI_AGENT_METADATA_KEY not in existing:
            metadata.append((_AI_AGENT_METADATA_KEY, self._ai_agent))
        return _replace_call_details(details, metadata=tuple(metadata))


class _DefaultDeadlineInterceptor(_ClientCallDetailsInterceptor):
    """Applies a default per-call deadline when the caller didn't set one.

    gRPC deadlines cover the entire call. Methods can have a longer minimum default. Explicit per-call
    deadlines take precedence.
    """

    def __init__(self, default_timeout_s: float, minimum_timeouts: Mapping[str, float] | None = None) -> None:
        self._default_timeout_s = default_timeout_s
        self._minimum_timeouts = minimum_timeouts or {}

    def _amend(self, details: grpc.ClientCallDetails) -> grpc.ClientCallDetails:
        if details.timeout is not None:
            return details
        timeout = max(self._default_timeout_s, self._minimum_timeouts.get(details.method, self._default_timeout_s))
        return _replace_call_details(details, timeout=timeout)


def create_grpc_channel(
    *,
    api_base_url: str,
    service_config: ServiceConfiguration,
    user_agent: str,
    auth_header: str,
    header_provider: HeaderProvider | None,
    no_retry_methods: tuple[tuple[str, str], ...] = (),
    minimum_timeouts: Mapping[str, float] | None = None,
) -> grpc.Channel:
    """Build the shared gRPC channel, allowing plaintext only for loopback HTTP URLs.

    Configures gzip compression, native retry, lifted message-size limits, a one-minute idle timeout, the SDK
    user-agent, and the auth-metadata + default-deadline interceptors. TLS channels use the union trust
    bundle; plaintext channels do not load TLS credentials. All of a client's gRPC stubs share this one channel.
    ``no_retry_methods`` disables application retries for the given (service, method) pairs.
    ``minimum_timeouts`` maps a full method path to its minimum default deadline in seconds.

    Raises:
        NominalConfigError: If the API URL is malformed, contains user information, or uses HTTP
            without a literal loopback address.
    """
    channel = _build_grpc_channel(api_base_url, service_config, user_agent, no_retry_methods)
    # The two interceptors are order-independent: one rewrites metadata, the other the deadline.
    return grpc.intercept_channel(
        channel,
        _AuthMetadataInterceptor(auth_header, header_provider),
        _DefaultDeadlineInterceptor(service_config.read_timeout, minimum_timeouts),
    )


def _build_grpc_channel(
    api_base_url: str,
    service_config: ServiceConfiguration,
    user_agent: str,
    no_retry_methods: tuple[tuple[str, str], ...],
) -> grpc.Channel:
    parsed = validate_api_base_url(api_base_url)
    options = [
        ("grpc.primary_user_agent", user_agent),
        ("grpc.enable_retries", 1),
        ("grpc.service_config", _service_config_json(service_config, no_retry_methods)),
        ("grpc.max_send_message_length", _MAX_MESSAGE_LENGTH),
        ("grpc.max_receive_message_length", _MAX_MESSAGE_LENGTH),
        ("grpc.client_idle_timeout_ms", _CLIENT_IDLE_TIMEOUT_MS),
    ]
    target = parsed.netloc
    if parsed.scheme == "http":
        return grpc.insecure_channel(target, options=options, compression=grpc.Compression.Gzip)
    credentials = grpc.ssl_channel_credentials(
        root_certificates=_grpc_root_certificates(
            None if service_config.security is None else service_config.security.trust_store_path
        )
    )
    return grpc.secure_channel(target, credentials, options=options, compression=grpc.Compression.Gzip)


_GRPC_STATUS_TO_EXCEPTION: dict[grpc.StatusCode, type[NominalError]] = {
    grpc.StatusCode.PERMISSION_DENIED: NominalPermissionDeniedError,
    grpc.StatusCode.UNAUTHENTICATED: NominalAuthenticationError,
    grpc.StatusCode.NOT_FOUND: NominalNotFoundError,
    grpc.StatusCode.ALREADY_EXISTS: NominalAlreadyExistsError,
    grpc.StatusCode.INVALID_ARGUMENT: NominalInvalidArgumentError,
    grpc.StatusCode.FAILED_PRECONDITION: NominalFailedPreconditionError,
    grpc.StatusCode.ABORTED: NominalConflictError,
    grpc.StatusCode.UNAVAILABLE: NominalUnavailableError,
    grpc.StatusCode.RESOURCE_EXHAUSTED: NominalResourceExhaustedError,
    grpc.StatusCode.DEADLINE_EXCEEDED: NominalDeadlineExceededError,
    grpc.StatusCode.INTERNAL: NominalInternalError,
    grpc.StatusCode.UNKNOWN: NominalUnknownError,
}


def rpc_status(error: BaseException) -> grpc.StatusCode | None:
    """Classify raw gRPC and translated SDK failures identically for retry decisions."""
    if isinstance(error, grpc.RpcError):
        return error.code()
    if isinstance(error, NominalError):
        for status, error_type in _GRPC_STATUS_TO_EXCEPTION.items():
            if isinstance(error, error_type):
                return status
    return None


def nominal_error(code: grpc.StatusCode, details: str | None) -> NominalError:
    """Build the `NominalError` the SDK raises for a call that failed with this status."""
    return _GRPC_STATUS_TO_EXCEPTION.get(code, NominalError)(f"{code}: {details}")


@contextmanager
def translate_grpc_errors() -> Iterator[None]:
    """Re-raise any ``grpc.RpcError`` raised in the block as a ``NominalError``.

    Maps the common status codes to dedicated ``NominalError`` subclasses and falls back to the base
    ``NominalError`` otherwise, preserving the gRPC status code/details in the message and chaining the
    original error. Wrap gRPC calls with this so callers never see ``grpc.RpcError``. A call site needing
    status-specific behavior catches the mapped subclass around this block.
    """
    try:
        yield
    except grpc.RpcError as e:
        raise nominal_error(e.code(), e.details()) from e
