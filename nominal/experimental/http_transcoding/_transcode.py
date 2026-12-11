"""A gRPC channel that sends each call to the backend's HTTP/JSON transcoding route (experimental).

For environments where gRPC/HTTP-2 does not survive the network path but ordinary HTTPS does.

The seam: generated stubs are built as ``StubClass(channel)`` and only ask the channel for a callable per
RPC. `HttpTranscodeChannel` answers with callables that issue the method's ``google.api.http`` route, so a
client whose services are bound to it speaks HTTP with no call-site changes. Routes are read at runtime from
the compiled proto descriptors (no codegen).

The module has three parts:

- Binding (`_bind` and its helpers) turns a request message and a route into an `_HttpRequest`. It is pure.
- `HttpTranscodeChannel` owns the transport: sessions, headers, timeouts, TLS and retries, built from the
  same pieces as the SDK's conjure clients.
- `_HttpRpc` is one RPC: it binds, sends through the channel, and parses the response.

Failures raise the same `NominalError` types `translate_grpc_errors` raises for a gRPC channel, so callers
handle both transports alike. `TranscodeError` marks what only this transport can fail on.

Scope: unary RPCs, client-streaming RPCs whose route takes each request message whole (sent as
newline-delimited JSON), and server-streaming RPCs whose response stream is raw bytes. Any other streaming
RPC raises `TranscodeError` when it is called. Field binding follows what the backend's gateway reads from a
``google.api.http`` route: path templates (including nested fields), body ``'*'``/``''``/named-field,
``response_body`` whole/named-field, and query parameters named by field path (``parentPath.path``;
repeated -> repeated key). A field with no query-string form, such as a map, raises `TranscodeError`. When
a method has ``additional_bindings``, the first route that can carry the request is used.

A gateway that predates nested query parameters silently ignores them. Routes that require a nested query
parameter are eligible only when the caller explicitly enables gateway support.

A response enum value the installed protos do not know is dropped, where a gRPC channel keeps its number.
"""

from __future__ import annotations

import inspect
import json
import logging
import re
from collections.abc import Generator, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Callable, NoReturn
from urllib.parse import quote

import grpc
import requests
from conjure_python_client import ConjureHTTPError, ServiceConfiguration
from conjure_python_client._http.requests_client import RetryWithJitter

# Importing annotations_pb2 registers the google.api.http extension on MethodOptions.
from google.api import annotations_pb2  # type: ignore[import-untyped]
from google.api.http_pb2 import HttpRule  # type: ignore[import-untyped]
from google.protobuf import descriptor_pool, json_format, message_factory
from google.protobuf.descriptor import Descriptor, MethodDescriptor
from google.protobuf.message import Message
from urllib3 import BaseHTTPResponse
from urllib3.connectionpool import ConnectionPool
from urllib3.exceptions import ReadTimeoutError
from urllib3.util.retry import Retry

from nominal.core._utils.ai_agent import AI_AGENT_HEADER, ai_agent_header_value
from nominal.core._utils.grpc_tools import nominal_error
from nominal.core._utils.networking import (
    SERVICE_SESSION_POOL_SIZE,
    HeaderProvider,
    HeaderProviderSession,
    SslBypassRequestsAdapter,
    create_retry_policy,
    validate_api_base_url,
)
from nominal.exceptions import NominalError
from nominal.protos.gen.v1 import error_pb2

logger = logging.getLogger(__name__)

# The gateway reports failures as conjure errorCodes, with ABORTED and ALREADY_EXISTS both as CONFLICT.
_ERROR_CODE_TO_STATUS: dict[str, grpc.StatusCode] = {
    "INVALID_ARGUMENT": grpc.StatusCode.INVALID_ARGUMENT,
    "UNAUTHORIZED": grpc.StatusCode.UNAUTHENTICATED,
    "PERMISSION_DENIED": grpc.StatusCode.PERMISSION_DENIED,
    "NOT_FOUND": grpc.StatusCode.NOT_FOUND,
    "CONFLICT": grpc.StatusCode.ALREADY_EXISTS,
    "FAILED_PRECONDITION": grpc.StatusCode.FAILED_PRECONDITION,
    "TIMEOUT": grpc.StatusCode.DEADLINE_EXCEEDED,
    "INTERNAL": grpc.StatusCode.INTERNAL,
}
# Bodies without an errorCode: the gateway's 429 and 503, and error pages from proxies in front of it.
_HTTP_STATUS_TO_STATUS: dict[int, grpc.StatusCode] = {
    400: grpc.StatusCode.INVALID_ARGUMENT,
    401: grpc.StatusCode.UNAUTHENTICATED,
    403: grpc.StatusCode.PERMISSION_DENIED,
    404: grpc.StatusCode.NOT_FOUND,
    409: grpc.StatusCode.ALREADY_EXISTS,
    429: grpc.StatusCode.RESOURCE_EXHAUSTED,
    502: grpc.StatusCode.UNAVAILABLE,
    503: grpc.StatusCode.UNAVAILABLE,
    504: grpc.StatusCode.DEADLINE_EXCEEDED,
}

_HTTP_BODY = "google.api.HttpBody"
_QUERY_ID_HEADER = "x-nominal-query-id"
# Bytes read per message of a raw response stream, the size the gateway chunks raw bodies to.
_STREAM_CHUNK_BYTES = 1024 * 1024

# Captures a path-template variable: group 1 = field path, group 2 = the "=pattern" part (if any),
# e.g. "{rid}" -> ("rid", None); "{name=**}" -> ("name", "=**").
_PATH_SEGMENT = re.compile(r"\{([^}=]+)(=[^}]*)?\}")


class TranscodeError(NominalError):
    """The call could not be made over HTTP: its route cannot carry the request, or nothing serves the route."""


# ---- Binding: request message + route -> HTTP request -------------------------------------------------


@dataclass(frozen=True)
class _HttpRequest:
    """One RPC as the gateway reads it. ``path`` is relative to the API base URL."""

    verb: str
    path: str
    params: list[tuple[str, str]]
    body: str | None


def _http_rule(method_desc: MethodDescriptor) -> HttpRule:
    rule = method_desc.GetOptions().Extensions[annotations_pb2.http]
    if not rule.WhichOneof("pattern"):
        raise TranscodeError(
            f"{method_desc.full_name} has no google.api.http annotation; cannot transcode. "
            "The installed nominal-api-protos may predate the annotations for this service "
            "(or the service is not allowlisted for the SDK)."
        )
    return rule


def _param_text(value: Any) -> str:
    """Spell a proto3-JSON scalar the way the gateway reads it from a URL."""
    if isinstance(value, bool):
        return "true" if value else "false"  # str(True) would be "True"
    return str(value)


def _fill_path(full_method: str, template: str, message_desc: Descriptor, as_dict: dict[str, Any]) -> str:
    """Substitute ``{field}`` / ``{field=**}`` path segments, moving each bound field out of ``as_dict``.

    Values come from the message's proto3-JSON dict, so an enum is sent by name, as it is in a query
    parameter or body. A ``=**`` pattern means the value may span multiple path segments, so its slashes
    are preserved; a plain ``{field}`` is a single segment and its slashes are percent-encoded. A
    template may bind a nested field (``{skill.skill_rid}``).

    Raises:
        TranscodeError: If a bound field is unset or holds its default value. The path would lose a
            segment and address a different route.
    """

    def sub(match: re.Match[str]) -> str:
        field_path = match.group(1)
        pattern = match.group(2) or ""
        *parents, leaf = field_path.split(".")
        holder, desc = as_dict, message_desc
        for parent in parents:
            parent_field = desc.fields_by_name[parent]
            holder, desc = holder.get(parent_field.json_name, {}), parent_field.message_type
        value = holder.pop(desc.fields_by_name[leaf].json_name, None)
        if value is None:
            raise TranscodeError(f"{full_method}: path field {field_path!r} is unset, so the request has no HTTP route")
        safe = "/" if "**" in pattern else ""
        return quote(_param_text(value), safe=safe)

    return _PATH_SEGMENT.sub(sub, template)


def _query_params(
    full_method: str, message_desc: Descriptor, as_dict: dict[str, Any], prefix: str = ""
) -> list[tuple[str, str]]:
    """Map a proto3-JSON dict onto query params named by field path: ``parentPath.path``, repeated -> repeated key.

    Raises:
        TranscodeError: If a field has no query-string form the gateway binds: a map, a repeated message,
            a free-form message such as ``google.protobuf.Struct``, or a message with no fields set.
    """
    fields = {field.json_name: field for field in message_desc.fields}
    params: list[tuple[str, str]] = []
    for key, value in as_dict.items():
        field, name = fields[key], f"{prefix}{key}"
        if isinstance(value, dict):
            # A well-known type with a string form, such as Timestamp, is already a string here.
            if field.is_repeated or field.message_type.full_name.startswith("google.protobuf.") or not value:
                raise TranscodeError(f"{full_method}: field {name!r} has no form a query parameter can carry")
            params += _query_params(full_method, field.message_type, value, f"{name}.")
            continue
        for item in value if isinstance(value, list) else [value]:
            if isinstance(item, (dict, list)):
                raise TranscodeError(f"{full_method}: field {name!r} has no form a query parameter can carry")
            params.append((name, _param_text(item)))
    return params


def _bind(rule: HttpRule, full_method: str, request: Message, *, supports_nested_query_params: bool) -> _HttpRequest:
    """Bind a request message to one route.

    Raises:
        TranscodeError: If the route cannot carry a field the request sets.
    """
    verb = rule.WhichOneof("pattern")
    as_dict = json_format.MessageToDict(request, preserving_proto_field_name=False)
    path = _fill_path(full_method, getattr(rule, verb), request.DESCRIPTOR, as_dict)
    params: list[tuple[str, str]] = []
    body: str | None = None
    if rule.body == "*":
        # Whole message is the body, minus fields already bound to the path.
        body = json.dumps(as_dict)
    elif rule.body:
        # A named field is the body ("subrequest"). Read it from the JSON dict so repeated/map/scalar
        # body fields work, not just messages.
        body_field = request.DESCRIPTOR.fields_by_name[rule.body]
        if body_field.json_name in as_dict:
            body = json.dumps(as_dict.pop(body_field.json_name))
        else:
            body = "[]" if body_field.is_repeated else "{}"
        if as_dict:
            # The gateway reads no query parameters on a route with a body.
            raise TranscodeError(
                f"{full_method}: fields {sorted(as_dict)} are outside the path and body of the HTTP route"
            )
    else:
        params = _query_params(full_method, request.DESCRIPTOR, as_dict)
        for name, _ in params:
            if "." in name and not supports_nested_query_params:
                raise TranscodeError(
                    f"{full_method}: older gateways ignore the nested query parameter {name!r}. "
                    "Use supports_nested_query_params=True only after verifying gateway support."
                )
    return _HttpRequest(verb.upper(), path, params, body)


def _carries_request_stream(method_desc: MethodDescriptor) -> bool:
    """True if the route takes every request message whole, leaving none to bind to a path or query."""
    rule = method_desc.GetOptions().Extensions[annotations_pb2.http]
    verb = rule.WhichOneof("pattern")
    return verb is not None and rule.body == "*" and "{" not in getattr(rule, verb)


def _raw_response_field(method_desc: MethodDescriptor) -> str | None:
    """Name the bytes field the gateway writes as the raw HTTP body of a response stream, if it does so.

    That is ``data`` of a ``google.api.HttpBody`` response, or a singular bytes field named by
    ``response_body``. The gateway writes any other response stream as JSON lines, which the shim does not read.
    """
    output_type = method_desc.output_type
    if output_type.full_name == _HTTP_BODY:
        return "data"
    field = output_type.fields_by_name.get(method_desc.GetOptions().Extensions[annotations_pb2.http].response_body)
    if field is not None and field.type == field.TYPE_BYTES and not field.is_repeated:
        return str(field.name)
    return None


# ---- Failures: HTTP response -> the error a gRPC channel's caller would see ---------------------------


def _declared_status(method_desc: MethodDescriptor, error_name: str) -> grpc.StatusCode | None:
    """Return the status a service error declares in the protos, found by the gateway's name for it.

    The gateway names a declared error ``<Package>:<EnumValue>`` in UpperCamel. Its errorCode alone cannot
    tell ABORTED from ALREADY_EXISTS.
    """
    reason = error_name.rpartition(":")[2]
    service_file = method_desc.containing_service.file
    for file in (service_file, *service_file.dependencies):
        for enum in file.enum_types_by_name.values():
            for value in enum.values:
                if "".join(word.capitalize() for word in value.name.split("_")) == reason:
                    return grpc.StatusCode.__members__.get(value.GetOptions().Extensions[error_pb2.error].code)
    return None


def _api_error(method_desc: MethodDescriptor, resp: requests.Response) -> NominalError:
    """Build the error for a response that is not a success."""
    is_json = "json" in resp.headers.get("content-type", "")
    # A non-JSON 404/405 means the transcoder didn't claim the route (deploy/config issue),
    # distinct from a real API not-found, which comes back as a structured JSON error.
    if not is_json and resp.status_code in (404, 405):
        logger.error(
            "transcode route not claimed for %s: %s %s -> HTTP %s "
            "(is transcoding deployed for this service and is the base URL correct?)",
            method_desc.full_name,
            resp.request.method,
            resp.url,
            resp.status_code,
        )
        return TranscodeError(
            f"route-level {resp.status_code} for {resp.request.method} {resp.url} "
            f"(transcoder did not claim this route; body[:120]={resp.text[:120]!r})"
        )
    error: dict[str, Any] = {}
    if is_json:
        try:
            payload = json.loads(resp.text)
        except ValueError:
            payload = None
        if isinstance(payload, dict):
            error = payload
    error_code = str(error.get("errorCode", ""))
    status = (
        _declared_status(method_desc, str(error.get("errorName", "")))
        or _ERROR_CODE_TO_STATUS.get(error_code)
        or _HTTP_STATUS_TO_STATUS.get(resp.status_code, grpc.StatusCode.UNKNOWN)
    )
    # 5xx are server-side failures worth flagging; 4xx are usually client/business errors the caller
    # handles (e.g. NOT_FOUND existence checks, ALREADY_EXISTS in idempotent flows), so log those at
    # debug to avoid warning-spam — the raised exception still carries the full detail either way.
    log = logger.warning if resp.status_code >= 500 else logger.debug
    log(
        "transcode call failed: %s -> HTTP %s (errorCode=%s) body=%s",
        method_desc.full_name,
        resp.status_code,
        error_code,
        resp.text[:200],
    )
    failure = nominal_error(status, f"HTTP {resp.status_code}: {resp.text[:500]}")
    if isinstance(error.get("errorName"), str):
        # Keep the full gateway error for callers that handle a service's declared errors.
        failure.__cause__ = ConjureHTTPError(requests.HTTPError(f"HTTP {resp.status_code}", response=resp))
    return failure


# ---- Transport ----------------------------------------------------------------------------------------


class _RetryLikeGrpc(RetryWithJitter):
    """The SDK's HTTP retry policy, minus replaying a call whose read timed out.

    The gRPC channel reports that failure as DEADLINE_EXCEEDED and does not retry it on any method, since
    the backend may still be running the call.
    """

    def increment(
        self,
        method: str | None = None,
        url: str | None = None,
        response: BaseHTTPResponse | None = None,
        error: Exception | None = None,
        _pool: ConnectionPool | None = None,
        _stacktrace: TracebackType | None = None,
    ) -> Retry:
        if isinstance(error, ReadTimeoutError):
            raise error.with_traceback(_stacktrace)
        policy: Retry = super().increment(method, url, response, error, _pool, _stacktrace)
        return policy


def _build_session(header_provider: HeaderProvider | None, max_retries: Retry | int) -> requests.Session:
    """Build a requests session with the SDK's canonical trust-store behavior.

    Reuses the conjure transport's `SslBypassRequestsAdapter` (OS/enterprise trust store via
    truststore), so TLS matches the rest of the client. (Uses the non-gzip adapter: the transcoding
    routes are not guaranteed to decode gzipped request bodies.)
    """
    session = HeaderProviderSession(header_provider)
    # A session default, as on the conjure sessions, so a header provider's value for it wins.
    session.headers[AI_AGENT_HEADER] = ai_agent_header_value()
    # With no auth handler, requests replaces the bearer token with a matching .netrc entry.
    session.auth = lambda request: request
    adapter = SslBypassRequestsAdapter(max_retries=max_retries, pool_maxsize=SERVICE_SESSION_POOL_SIZE)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _refuse_streaming(method: str) -> Callable[..., NoReturn]:
    def call(*args: Any, **kwargs: Any) -> NoReturn:
        raise TranscodeError(f"{method} is a streaming RPC the HTTP shim cannot send")

    return call


class _HttpResponseStream(Iterator[Message]):
    """A lazy response iterator that releases the HTTP response when the caller cancels the RPC."""

    def __init__(self, messages: Generator[Message, None, None]) -> None:
        self._messages = messages

    def __next__(self) -> Message:
        return next(self._messages)

    def cancel(self) -> bool:
        """Close between reads. An HTTP read already blocking in another thread cannot be interrupted."""
        if inspect.getgeneratorstate(self._messages) in (inspect.GEN_CLOSED, inspect.GEN_RUNNING):
            return False
        self._messages.close()
        return True


class _HttpRpc:
    """The transcoding replacement for a stub's MultiCallable.

    Calling it (``stub.Method(request)``) issues the annotated HTTP request and returns the parsed
    response proto — exactly what the blocking gRPC MultiCallable returns. ``send_stream`` and
    ``receive_stream`` do the same for client-streaming and server-streaming RPCs.
    """

    def __init__(self, channel: HttpTranscodeChannel, method_desc: MethodDescriptor, session: requests.Session) -> None:
        self._channel = channel
        self._method_desc = method_desc
        self._session = session
        rule = _http_rule(method_desc)
        # The primary route, then any others that answer in the same shape, tried in order per request.
        self._rules = [
            rule,
            *(extra for extra in rule.additional_bindings if extra.response_body == rule.response_body),
        ]
        self._response_cls = message_factory.GetMessageClass(method_desc.output_type)
        # '', '*', or the response field the HTTP body holds on its own.
        self._response_body_json_name: str | None = (
            method_desc.output_type.fields_by_name[rule.response_body].json_name
            if rule.response_body not in ("", "*")
            else None
        )
        self._raw_response_field = _raw_response_field(method_desc)

    def _bind_request(self, request: Message) -> _HttpRequest:
        """Use the first route that can carry every field on this gateway."""
        full_method = self._method_desc.full_name
        refusal: TranscodeError | None = None
        for rule in self._rules:
            try:
                return _bind(
                    rule, full_method, request, supports_nested_query_params=self._channel.supports_nested_query_params
                )
            except TranscodeError as e:
                refusal = refusal or e
        assert refusal is not None  # there is always a primary route
        raise refusal

    def __call__(self, request: Message, **_: Any) -> Message:
        http_request = self._bind_request(request)
        return self._parse(self._send(http_request, "application/json"))

    def send_stream(self, request_iterator: Iterable[Message], **_: Any) -> Message:
        """Send a client-streaming call, which the gateway reads as one JSON line per request message.

        The messages are buffered into a single body, so the request carries a length instead of using
        chunked transfer encoding.
        """
        lines = (json.dumps(json_format.MessageToDict(request)) for request in request_iterator)
        rule = self._rules[0]
        verb = rule.WhichOneof("pattern")
        http_request = _HttpRequest(verb.upper(), getattr(rule, verb), [], "".join(f"{line}\n" for line in lines))
        return self._parse(self._send(http_request, "application/x-ndjson"))

    def receive_stream(self, request: Message, **_: Any) -> _HttpResponseStream:
        return _HttpResponseStream(self._response_messages(request))

    def _response_messages(self, request: Message) -> Generator[Message, None, None]:
        """Send a server-streaming call whose response stream the gateway writes as raw bytes.

        Each chunk of bytes is yielded as a response message carrying it, so joining the chunks gives the
        same bytes as joining the gRPC messages. Message boundaries are lost. The first message carries
        what the gateway sends as headers: the content type of a ``google.api.HttpBody``, or a query id.
        """
        assert self._raw_response_field is not None  # the channel binds this only to routes that have one
        http_request = self._bind_request(request)
        with self._send(http_request, "application/json", stream=True) as resp:
            # What the gateway moves from the first gRPC message into response headers.
            first_only: dict[str, str] = {}
            if self._method_desc.output_type.full_name == _HTTP_BODY:
                first_only["content_type"] = resp.headers.get("content-type", "")
            elif "query_id" in self._method_desc.output_type.fields_by_name:
                first_only["query_id"] = resp.headers.get(_QUERY_ID_HEADER, "")
            with _transport_errors():
                for chunk in resp.iter_content(chunk_size=_STREAM_CHUNK_BYTES):
                    yield self._response_cls(**{self._raw_response_field: chunk}, **first_only)
                    first_only = {}

    def _send(self, http_request: _HttpRequest, content_type: str, *, stream: bool = False) -> requests.Response:
        logger.debug("transcode %s -> %s %s", self._method_desc.full_name, http_request.verb, http_request.path)
        resp = self._channel.send(self._session, http_request, content_type, stream=stream)
        if resp.status_code >= 300:
            with _transport_errors(), resp:
                raise _api_error(self._method_desc, resp)
        return resp

    def _parse(self, resp: requests.Response) -> Message:
        message = self._response_cls()
        text = resp.text.strip()
        # The gateway returns no content when a named response field is absent.
        if resp.status_code == 204 and self._response_body_json_name is not None and not text:
            return message
        try:
            if self._response_body_json_name is not None:
                # The HTTP body is a single response field ("subresponse"). Wrapping it under the field's
                # JSON name and using ParseDict handles singular, repeated, and map fields uniformly.
                wrapped = {self._response_body_json_name: json.loads(text)}
                json_format.ParseDict(wrapped, message, ignore_unknown_fields=True)
            else:
                json_format.Parse(text, message, ignore_unknown_fields=True)
        except (ValueError, json_format.ParseError) as e:
            # A proxy in front of the gateway can answer 200 with its own page, such as a WAF block page.
            raise TranscodeError(
                f"{resp.request.method} {resp.url} answered HTTP {resp.status_code} with a body that is not the JSON "
                f"response of {self._method_desc.full_name} (did something other than the gateway answer? "
                f"body[:120]={text[:120]!r})"
            ) from e
        return message


@contextmanager
def _transport_errors() -> Iterator[None]:
    """Re-raise a `requests` transport failure as the error a gRPC channel's caller sees for it."""
    try:
        yield
    # A connect timeout is both kinds; it counts as unreachable, since no request was sent.
    except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError) as e:
        # Requests wraps urllib3's read timeout in ConnectionError when consuming the response body.
        if e.args and isinstance(e.args[0], ReadTimeoutError):
            raise nominal_error(grpc.StatusCode.DEADLINE_EXCEEDED, str(e)) from e
        raise nominal_error(grpc.StatusCode.UNAVAILABLE, str(e)) from e
    except requests.Timeout as e:
        raise nominal_error(grpc.StatusCode.DEADLINE_EXCEEDED, str(e)) from e


class HttpTranscodeChannel(grpc.Channel):
    """A gRPC channel that speaks HTTP/JSON transcoding instead of gRPC/HTTP-2.

    Takes the same arguments as ``create_grpc_channel``, so it serves as a client's gRPC channel factory:
    every RPC of a stub bound to it that the shim can send uses the annotated REST route.
    """

    def __init__(
        self,
        *,
        api_base_url: str,
        service_config: ServiceConfiguration,
        user_agent: str,
        auth_header: str,
        header_provider: HeaderProvider | None = None,
        no_retry_methods: tuple[tuple[str, str], ...] = (),
        supports_nested_query_params: bool = False,
    ) -> None:
        """Build the transcoding channel.

        Args:
            api_base_url: Base URL of the Nominal API (e.g. ``https://api.example.com/api``). Annotated
                REST routes are resolved relative to it.
            service_config: Connection settings (timeouts, retries, TLS trust store), reused from the
                client so HTTP behavior matches the rest of the SDK.
            user_agent: Value sent as the ``User-Agent`` header on every request.
            auth_header: Value sent as the ``authorization`` header (e.g. ``"Bearer <token>"``).
            header_provider: Optional provider of extra headers added to every request. A call fails with
                ``HeaderConflictError`` if it returns ``authorization`` or ``user-agent``.
            no_retry_methods: (service, method) pairs whose requests are never retried, as on the gRPC
                channel.
            supports_nested_query_params: Whether this gateway binds dotted query parameters.

        Raises:
            NominalConfigError: If the API URL is malformed, contains user information, or uses HTTP
                without a literal loopback address.
        """
        validate_api_base_url(api_base_url)
        self.supports_nested_query_params = supports_nested_query_params
        self._base_url = api_base_url.rstrip("/")
        self._pool = descriptor_pool.Default()  # type: ignore[no-untyped-call]
        self._headers = {"authorization": auth_header, "User-Agent": user_agent}
        # The last 429 or 503 comes back as a response, so it keeps its own status and body.
        retry = create_retry_policy(service_config, retry_class=_RetryLikeGrpc).new(raise_on_status=False)
        self._session = _build_session(header_provider, retry)
        self._no_retry_session = _build_session(header_provider, 0)
        self._no_retry_methods = {f"/{service}/{method}" for service, method in no_retry_methods}
        self._timeout: tuple[float, float] = (service_config.connect_timeout, service_config.read_timeout)
        security = service_config.security
        self._verify: str | None = security.trust_store_path if security is not None else None

    def send(
        self, session: requests.Session, http_request: _HttpRequest, content_type: str, *, stream: bool = False
    ) -> requests.Response:
        """Issue one bound request and return whatever the server answered, success or not."""
        headers = self._headers if http_request.body is None else {**self._headers, "content-type": content_type}
        with _transport_errors():
            return session.request(
                http_request.verb,
                f"{self._base_url}{http_request.path}",
                params=http_request.params or None,
                data=http_request.body,
                # Per request, so HeaderProviderSession refuses a provider header that collides with these.
                headers=headers,
                timeout=self._timeout,
                # Per request, as the conjure clients do: REQUESTS_CA_BUNDLE overrides Session.verify.
                verify=self._verify,
                # A followed 307 or 308 resends the body, replaying a call the no-retry list protects.
                allow_redirects=False,
                stream=stream,
            )

    def _method_desc(self, method: str) -> MethodDescriptor:
        # method is "/pkg.Service/Method"
        _, service, meth = method.split("/")
        return self._pool.FindServiceByName(service).methods_by_name[meth]  # type: ignore[no-any-return]

    def unary_unary(  # type: ignore[override]
        self,
        method: str,
        request_serializer: Callable[[Message], bytes] | None = None,
        response_deserializer: Callable[[bytes], Message] | None = None,
        **_: Any,
    ) -> _HttpRpc:
        retried = method not in self._no_retry_methods
        return _HttpRpc(self, self._method_desc(method), self._session if retried else self._no_retry_session)

    def stream_unary(self, method: str, *args: Any, **kwargs: Any) -> Any:
        method_desc = self._method_desc(method)
        if not _carries_request_stream(method_desc):
            return _refuse_streaming(method)
        # Never retried, as on the gRPC channel: the caller owns replaying a request stream.
        return _HttpRpc(self, method_desc, self._no_retry_session).send_stream

    # Stubs call these while they are constructed, so an RPC the shim cannot send is refused when invoked.
    def unary_stream(self, method: str, *args: Any, **kwargs: Any) -> Any:
        method_desc = self._method_desc(method)
        rule = method_desc.GetOptions().Extensions[annotations_pb2.http]
        if not rule.WhichOneof("pattern") or _raw_response_field(method_desc) is None:
            return _refuse_streaming(method)
        return _HttpRpc(self, method_desc, self._session).receive_stream

    def stream_stream(self, method: str, *args: Any, **kwargs: Any) -> Any:
        return _refuse_streaming(method)

    # --- Channel lifecycle -----------------------------------------------------------------------
    def subscribe(self, callback: Any, try_to_connect: bool = False) -> None:
        pass

    def unsubscribe(self, callback: Any) -> None:
        pass

    def close(self) -> None:
        self._session.close()
        self._no_retry_session.close()

    def __enter__(self) -> HttpTranscodeChannel:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
