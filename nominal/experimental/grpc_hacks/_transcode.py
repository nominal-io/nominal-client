"""An HTTP/JSON-transcoding drop-in for a gRPC channel (experimental).

Routes gRPC calls over the backend's ``google.api.http``-annotated JSON transcoding surface,
for environments where gRPC/HTTP-2 does not survive the network path but ordinary HTTPS does.

The seam: generated stubs are built as ``StubClass(channel)`` and only call
``channel.unary_unary(method, request_serializer, response_deserializer)``. A channel whose
``unary_unary`` returns a callable that transcodes to HTTP makes the whole stub speak HTTP, with no
call-site changes. The route table is built at runtime from the compiled proto descriptors (no
codegen).

Transport parity: the session is built from the same canonical pieces as the conjure HTTP path
(``SslBypassRequestsAdapter`` = OS/enterprise trust-store union via truststore; plus the shared
``create_retry_policy``), so TLS and retry behavior match the rest of the SDK — important because this
transport exists for restrictive/corporate networks.

Failures are raised as ``grpc.RpcError`` carrying the status a gRPC channel reports for the same failure,
so ``translate_grpc_errors`` and callers that classify by status behave the same on both transports.

Scope: unary RPCs, and client-streaming RPCs whose route takes each request message whole (sent as
newline-delimited JSON), and server-streaming RPCs whose response stream is raw bytes. Any other
streaming RPC raises `TranscodeError` when it is called. Field binding
follows what the backend's gateway reads from a ``google.api.http`` route: path templates (including
nested fields), body ``'*'``/``''``/named-field, ``response_body`` whole/named-field, and
query parameters named by field path (``parentPath.path``; repeated -> repeated key). A field with no
query-string form, such as a map, raises `TranscodeError`. When a method has ``additional_bindings``, the
first route that can carry the request is used.

A gateway that predates nested query parameters ignores them without an error, so a request that sets
one must only be sent to a gateway that binds them.

A response enum value the installed protos do not know is dropped, where a gRPC channel keeps its number.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterable, Iterator
from types import TracebackType
from typing import Any, Callable, NoReturn
from urllib.parse import quote

import grpc
import requests
from conjure_python_client import ServiceConfiguration
from conjure_python_client._http.requests_client import RetryWithJitter

# Importing annotations_pb2 registers the google.api.http extension on MethodOptions.
from google.api import annotations_pb2  # type: ignore[import-untyped]
from google.protobuf import descriptor_pool, json_format, message_factory
from google.protobuf.descriptor import Descriptor, MethodDescriptor
from google.protobuf.message import Message
from urllib3 import BaseHTTPResponse
from urllib3.connectionpool import ConnectionPool
from urllib3.exceptions import ReadTimeoutError
from urllib3.util.retry import Retry

from nominal.core._utils.ai_agent import AI_AGENT_HEADER, ai_agent_header_value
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
    """A transcoding/route-level failure (the transcoder did not claim the route), as opposed to a
    real JSON API error.
    """


class _HttpRpcError(grpc.RpcError):
    """An HTTP failure in the shape callers classify gRPC failures by."""

    def __init__(self, code: grpc.StatusCode, details: str) -> None:
        super().__init__(f"{code}: {details}")
        self._code = code
        self._details = details

    def code(self) -> grpc.StatusCode:
        return self._code

    def details(self) -> str:
        return self._details

    def trailing_metadata(self) -> tuple[()]:
        return ()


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


def _http_rule(method_desc: MethodDescriptor) -> Any:
    rule = method_desc.GetOptions().Extensions[annotations_pb2.http]
    if not rule.WhichOneof("pattern"):
        raise TranscodeError(
            f"{method_desc.full_name} has no google.api.http annotation; cannot transcode. "
            "The installed nominal-api-protos may predate the annotations for this service "
            "(or the service is not allowlisted for the SDK)."
        )
    return rule


def _json_name(field_name: str) -> str:
    """Proto3 default JSON name (lowerCamelCase) for a snake_case field name.

    The API's fields all use default JSON names, so this matches what ``MessageToDict`` produces.
    """
    head, *tail = field_name.split("_")
    return head + "".join(word[:1].upper() + word[1:] for word in tail)


def _param_text(value: Any) -> str:
    """Spell a proto3-JSON scalar the way the gateway reads it from a URL."""
    if isinstance(value, bool):
        return "true" if value else "false"  # str(True) would be "True"
    return str(value)


def _fill_path(full_method: str, template: str, as_dict: dict[str, Any]) -> str:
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
        *parents, leaf = (_json_name(part) for part in field_path.split("."))
        holder = as_dict
        for parent in parents:
            holder = holder.get(parent, {})
        value = holder.pop(leaf, None)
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


class _HttpRpc:
    """The transcoding replacement for a stub's MultiCallable.

    Calling it (``stub.Method(request)``) issues the annotated HTTP request and returns the parsed
    response proto — exactly what the blocking gRPC MultiCallable returns. ``send_stream`` and
    ``receive_stream`` do the same for client-streaming and server-streaming RPCs.
    """

    def __init__(
        self,
        *,
        base_url: str,
        method_desc: MethodDescriptor,
        session: requests.Session,
        headers: dict[str, str],
        timeout: tuple[float, float] | float | None,
        verify: str | None,
    ) -> None:
        self._base_url = base_url
        self._session = session
        self._headers = headers
        self._timeout = timeout
        self._verify = verify
        self._method_desc = method_desc
        self._full_method = method_desc.full_name
        rule = _http_rule(method_desc)
        self._verb = rule.WhichOneof("pattern")
        self._path_template = getattr(rule, self._verb)
        self._response_body = rule.response_body  # '', '*', or a response field name
        # The primary route, then any others that answer in the same shape, tried in order per request.
        self._rules = [
            rule,
            *(extra for extra in rule.additional_bindings if extra.response_body == rule.response_body),
        ]
        # The response message class comes from the descriptor we already resolved — no reliance on the
        # serializer/deserializer the stub passes.
        self._response_cls = message_factory.GetMessageClass(method_desc.output_type)
        self._response_body_json_name = (
            _json_name(self._response_body) if self._response_body and self._response_body != "*" else None
        )
        self._raw_response_field = _raw_response_field(method_desc)

    def _build(self, request: Message) -> tuple[str, str, list[tuple[str, str]], str | None]:
        """Bind the request to the first of the method's routes that can carry it."""
        refusal: TranscodeError | None = None
        for rule in self._rules:
            try:
                return self._bind(rule, request)
            except TranscodeError as e:
                refusal = refusal or e
        assert refusal is not None  # there is always a primary route
        raise refusal

    def _bind(self, rule: Any, request: Message) -> tuple[str, str, list[tuple[str, str]], str | None]:
        verb = rule.WhichOneof("pattern")
        as_dict = json_format.MessageToDict(request, preserving_proto_field_name=False)
        url = f"{self._base_url}{_fill_path(self._full_method, getattr(rule, verb), as_dict)}"
        params: list[tuple[str, str]] = []
        body_json: str | None = None
        if rule.body == "*":
            # Whole message is the body, minus fields already bound to the path.
            body_json = json.dumps(as_dict)
        elif rule.body:
            # A named field is the body ("subrequest"). Read it from the JSON dict so repeated/map/scalar
            # body fields work, not just messages.
            body_field = request.DESCRIPTOR.fields_by_name[rule.body]
            if body_field.json_name in as_dict:
                body_json = json.dumps(as_dict.pop(body_field.json_name))
            else:
                body_json = "[]" if body_field.is_repeated else "{}"
            if as_dict:
                # The gateway reads no query parameters on a route with a body.
                raise TranscodeError(
                    f"{self._full_method}: fields {sorted(as_dict)} are outside the path and body of the HTTP route"
                )
        else:
            params = _query_params(self._full_method, request.DESCRIPTOR, as_dict)
        return verb.upper(), url, params, body_json

    def __call__(self, request: Message, **_: Any) -> Message:
        verb, url, params, body_json = self._build(request)
        return self._send(verb, url, params, body_json, "application/json")

    def receive_stream(self, request: Message, **_: Any) -> Iterator[Message]:
        """Send a server-streaming call whose response stream the gateway writes as raw bytes.

        Each chunk of bytes is yielded as a response message carrying it, so joining the chunks gives the
        same bytes as joining the gRPC messages. Message boundaries are lost. The first message carries
        what the gateway sends as headers: the content type of a ``google.api.HttpBody``, or a query id.
        """
        assert self._raw_response_field is not None  # the channel binds this only to routes that have one
        verb, url, params, body_json = self._build(request)
        with self._request(verb, url, params, body_json, "application/json", stream=True) as resp:
            # What the gateway moves from the first gRPC message into response headers.
            first_only: dict[str, str] = {}
            if self._method_desc.output_type.full_name == _HTTP_BODY:
                first_only["content_type"] = resp.headers.get("content-type", "")
            elif "query_id" in self._method_desc.output_type.fields_by_name:
                first_only["query_id"] = resp.headers.get(_QUERY_ID_HEADER, "")
            try:
                for chunk in resp.iter_content(chunk_size=_STREAM_CHUNK_BYTES):
                    yield self._response_cls(**{self._raw_response_field: chunk}, **first_only)
                    first_only = {}
            except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError) as e:
                raise _HttpRpcError(grpc.StatusCode.UNAVAILABLE, str(e)) from e
            except requests.Timeout as e:
                raise _HttpRpcError(grpc.StatusCode.DEADLINE_EXCEEDED, str(e)) from e

    def send_stream(self, request_iterator: Iterable[Message], **_: Any) -> Message:
        """Send a client-streaming call, which the gateway reads as one JSON line per request message.

        The messages are buffered into a single body, so the request carries a length instead of using
        chunked transfer encoding.
        """
        lines = (json.dumps(json_format.MessageToDict(request)) for request in request_iterator)
        body = "".join(f"{line}\n" for line in lines)
        return self._send(
            self._verb.upper(), f"{self._base_url}{self._path_template}", [], body, "application/x-ndjson"
        )

    def _send(self, verb: str, url: str, params: list[tuple[str, str]], body: str | None, content_type: str) -> Message:
        resp = self._request(verb, url, params, body, content_type)
        message = self._response_cls()
        text = resp.text.strip()
        if not text:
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
                f"{verb} {resp.url} answered HTTP {resp.status_code} with a body that is not the JSON response "
                f"of {self._full_method} (did something other than the gateway answer? body[:120]={text[:120]!r})"
            ) from e
        return message

    def _request(
        self,
        verb: str,
        url: str,
        params: list[tuple[str, str]],
        body: str | None,
        content_type: str,
        *,
        stream: bool = False,
    ) -> requests.Response:
        logger.debug("transcode %s -> %s %s", self._full_method, verb, url)
        headers = self._headers if body is None else {**self._headers, "content-type": content_type}
        try:
            resp = self._session.request(
                verb,
                url,
                params=params or None,
                data=body,
                # Per request, so HeaderProviderSession refuses a provider header that collides with these.
                headers=headers,
                timeout=self._timeout,
                # Per request, as the conjure clients do: REQUESTS_CA_BUNDLE overrides Session.verify.
                verify=self._verify,
                # A followed 307 or 308 resends the body, replaying a call the no-retry list protects.
                allow_redirects=False,
                stream=stream,
            )
        except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError) as e:
            raise _HttpRpcError(grpc.StatusCode.UNAVAILABLE, str(e)) from e
        except requests.Timeout as e:
            raise _HttpRpcError(grpc.StatusCode.DEADLINE_EXCEEDED, str(e)) from e
        if resp.status_code >= 300:
            self._raise(resp)
        return resp

    def _raise(self, resp: requests.Response) -> NoReturn:
        is_json = "json" in resp.headers.get("content-type", "")
        # A non-JSON 404/405 means the transcoder didn't claim the route (deploy/config issue),
        # distinct from a real API not-found, which comes back as a structured JSON error.
        if not is_json and resp.status_code in (404, 405):
            logger.error(
                "transcode route not claimed for %s: %s %s -> HTTP %s "
                "(is transcoding deployed for this service and is the base URL correct?)",
                self._full_method,
                resp.request.method,
                resp.url,
                resp.status_code,
            )
            raise TranscodeError(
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
            _declared_status(self._method_desc, str(error.get("errorName", "")))
            or _ERROR_CODE_TO_STATUS.get(error_code)
            or _HTTP_STATUS_TO_STATUS.get(resp.status_code, grpc.StatusCode.UNKNOWN)
        )
        # 5xx are server-side failures worth flagging; 4xx are usually client/business errors the caller
        # handles (e.g. NOT_FOUND existence checks, ALREADY_EXISTS in idempotent flows), so log those at
        # debug to avoid warning-spam — the raised exception still carries the full detail either way.
        log = logger.warning if resp.status_code >= 500 else logger.debug
        log(
            "transcode call failed: %s -> HTTP %s (errorCode=%s) body=%s",
            self._full_method,
            resp.status_code,
            error_code,
            resp.text[:200],
        )
        raise _HttpRpcError(status, f"HTTP {resp.status_code}: {resp.text[:500]}")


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


def _refuse_streaming(method: str) -> Callable[..., NoReturn]:
    def call(*args: Any, **kwargs: Any) -> NoReturn:
        raise TranscodeError(f"{method} is a streaming RPC the HTTP shim cannot send")

    return call


class HttpTranscodeChannel(grpc.Channel):
    """A gRPC channel that speaks HTTP/JSON transcoding instead of gRPC/HTTP-2.

    Mirrors ``create_grpc_channel``'s signature so it drops into the same place: bind any generated
    stub to it and every RPC the shim can send transparently uses the annotated REST route.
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

        Raises:
            NominalConfigError: If the API URL is malformed, contains user information, or uses HTTP
                without a literal loopback address.
        """
        validate_api_base_url(api_base_url)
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
        return self._rpc(self._method_desc(method), self._session if retried else self._no_retry_session)

    def _rpc(self, method_desc: MethodDescriptor, session: requests.Session) -> _HttpRpc:
        return _HttpRpc(
            base_url=self._base_url,
            method_desc=method_desc,
            session=session,
            headers=self._headers,
            timeout=self._timeout,
            verify=self._verify,
        )

    def stream_unary(self, method: str, *args: Any, **kwargs: Any) -> Any:
        method_desc = self._method_desc(method)
        if not _carries_request_stream(method_desc):
            return _refuse_streaming(method)
        # Never retried, as on the gRPC channel: the caller owns replaying a request stream.
        return self._rpc(method_desc, self._no_retry_session).send_stream

    # Stubs call these while they are constructed, so an RPC the shim cannot send is refused when invoked.
    def unary_stream(self, method: str, *args: Any, **kwargs: Any) -> Any:
        method_desc = self._method_desc(method)
        rule = method_desc.GetOptions().Extensions[annotations_pb2.http]
        if not rule.WhichOneof("pattern") or _raw_response_field(method_desc) is None:
            return _refuse_streaming(method)
        return self._rpc(method_desc, self._session).receive_stream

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
