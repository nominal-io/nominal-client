"""Bind generated gRPC stubs to their google.api.http routes for blocking SDK calls.

Validate at call time so a new unsupported method cannot break unrelated services.
ProtoJSON ignores unknown fields and drops unknown enum names.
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
from typing import Any, NoReturn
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
    408: grpc.StatusCode.DEADLINE_EXCEEDED,
    409: grpc.StatusCode.ALREADY_EXISTS,
    429: grpc.StatusCode.RESOURCE_EXHAUSTED,
    502: grpc.StatusCode.UNAVAILABLE,
    503: grpc.StatusCode.UNAVAILABLE,
    504: grpc.StatusCode.DEADLINE_EXCEEDED,
}

_HTTP_BODY = "google.api.HttpBody"
_QUERY_ID_HEADER = "x-nominal-query-id"
_STREAM_CHUNK_BYTES = 1024 * 1024

_PATH_SEGMENT = re.compile(r"\{([^}]+)\}")


class TranscodeError(NominalError):
    """The HTTP binding, request, or response is incompatible with the shim."""


@dataclass(frozen=True)
class _HttpRequest:
    """One RPC as the gateway reads it. ``path`` is relative to the API base URL."""

    verb: str
    path: str
    params: list[tuple[str, str]]
    body: str | None


def _validate_binding(method: MethodDescriptor, rule: HttpRule) -> None:
    """Check one candidate route before using it for a call."""
    name = method.full_name
    verb = rule.WhichOneof("pattern")
    if not verb:
        raise TranscodeError(f"{name} has no google.api.http annotation")
    if verb == "custom" or "=" in getattr(rule, verb):
        raise TranscodeError(f"{name} has an unsupported HTTP path template")
    if method.client_streaming and (rule.body != "*" or "{" in getattr(rule, verb)):
        raise TranscodeError(f"{name} must send whole request messages as NDJSON")
    if rule.body not in ("", "*"):
        field = method.input_type.fields_by_name.get(rule.body)
        if field is None or not (
            (field.is_repeated and field.type == field.TYPE_STRING)
            or (not field.is_repeated and field.message_type is not None)
        ):
            raise TranscodeError(f"{name} has unsupported request body {rule.body!r}")

    output = method.output_type
    if method.server_streaming:
        if output.full_name == _HTTP_BODY and not rule.response_body:
            return
        payload = output.fields_by_name.get(rule.response_body)
        if payload is None or payload.type != payload.TYPE_BYTES or payload.is_repeated:
            raise TranscodeError(f"{name} requires a raw byte stream")
        return

    if rule.response_body not in ("", "*"):
        field = output.fields_by_name.get(rule.response_body)
        if field is None or field.message_type is None or field.is_repeated or len(output.fields) != 1:
            raise TranscodeError(f"{name} must project a single message field, got {rule.response_body!r}")
        output = field.message_type
    if output.full_name.startswith("google.protobuf.") or output.full_name == _HTTP_BODY:
        raise TranscodeError(f"{name} has unsupported response type {output.full_name}")


def _param_text(value: Any) -> str:
    """Spell a proto3-JSON scalar the way the gateway reads it from a URL."""
    if isinstance(value, bool):
        return "true" if value else "false"  # str(True) would be "True"
    return str(value)


def _fill_path(full_method: str, template: str, message_desc: Descriptor, as_dict: dict[str, Any]) -> str:
    """Move each bound field, including nested fields such as skill.skill_rid, into one URL segment."""

    def sub(match: re.Match[str]) -> str:
        field_path = match.group(1)
        *parents, leaf = field_path.split(".")
        holder, desc = as_dict, message_desc
        for parent in parents:
            parent_field = desc.fields_by_name[parent]
            holder, desc = holder.get(parent_field.json_name, {}), parent_field.message_type
        value = holder.pop(desc.fields_by_name[leaf].json_name, None)
        if value is None:
            raise TranscodeError(f"{full_method}: path field {field_path!r} is unset, so the request has no HTTP route")
        encoded = quote(_param_text(value), safe="")
        # Requests normalizes dot segments before sending, which can change the addressed resource.
        if encoded in ("", ".", ".."):
            raise TranscodeError(f"{full_method}: path field {field_path!r} would change the HTTP route")
        return encoded

    return _PATH_SEGMENT.sub(sub, template)


def _query_params(
    full_method: str, descriptor: Descriptor, values: dict[str, Any], prefix: str = ""
) -> Iterator[tuple[str, str]]:
    """Flatten nested messages to dotted names and repeat keys for repeated scalars."""
    fields = {field.json_name: field for field in descriptor.fields}
    for key, value in values.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            field = fields[key]
            if field.is_repeated or field.message_type.full_name.startswith("google.protobuf.") or not value:
                raise TranscodeError(f"{full_method}: field {name!r} has no form a query parameter can carry")
            yield from _query_params(full_method, field.message_type, value, f"{name}.")
            continue
        for item in value if isinstance(value, list) else [value]:
            if isinstance(item, (dict, list)):
                raise TranscodeError(f"{full_method}: field {name!r} has no form a query parameter can carry")
            yield name, _param_text(item)


def _bind(
    method: MethodDescriptor, rule: HttpRule, request: Message, *, supports_nested_query_params: bool
) -> _HttpRequest:
    """Reject any route that would drop fields from this request."""
    _validate_binding(method, rule)
    full_method = method.full_name
    verb = rule.WhichOneof("pattern")
    as_dict = json_format.MessageToDict(request)
    path = _fill_path(full_method, getattr(rule, verb), request.DESCRIPTOR, as_dict)
    params: list[tuple[str, str]] = []
    body: str | None = None
    if rule.body == "*":
        # Whole message is the body, minus fields already bound to the path.
        body = json.dumps(as_dict)
    elif rule.body:
        # Named request bodies are messages or repeated strings. Empty lists are omitted by ProtoJSON.
        field = request.DESCRIPTOR.fields_by_name[rule.body]
        body = json.dumps(as_dict.pop(field.json_name, [] if field.is_repeated else {}))
        if as_dict:
            # The gateway reads no query parameters on a route with a body.
            raise TranscodeError(
                f"{full_method}: fields {sorted(as_dict)} are outside the path and body of the HTTP route"
            )
    else:
        for name, value in _query_params(full_method, request.DESCRIPTOR, as_dict):
            if "." in name and not supports_nested_query_params:
                raise TranscodeError(
                    f"{full_method}: older gateways ignore the nested query parameter {name!r}. "
                    "Use supports_nested_query_params=True only after verifying gateway support."
                )
            params.append((name, value))
    return _HttpRequest(verb.upper(), path, params, body)


def _declared_status(method_desc: MethodDescriptor, error_name: str) -> grpc.StatusCode | None:
    """Disambiguate gateway codes like CONFLICT using the service's declared gRPC status."""
    if not error_name:
        return None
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
    # The uploader retries UNKNOWN failures. Replaying the same body cannot fix either response.
    if 300 <= resp.status_code < 400:
        return TranscodeError(f"{method_desc.full_name} refused HTTP {resp.status_code} redirect")
    if resp.status_code == 413:
        return TranscodeError(f"{method_desc.full_name} request too large (HTTP 413)")
    is_json = "json" in resp.headers.get("content-type", "").lower()
    # A non-JSON 404/405 means the transcoder didn't claim the route (deploy/config issue),
    # distinct from a real API not-found, which comes back as a structured JSON error.
    if not is_json and resp.status_code in (404, 405):
        return TranscodeError(
            f"route-level {resp.status_code} for {resp.request.method} {method_desc.full_name} "
            "(check that the gateway serves this route and the API base URL is correct)"
        )
    try:
        payload = resp.json() if is_json else None
    except ValueError:
        payload = None
    error = payload if isinstance(payload, dict) else {}
    status = (
        _declared_status(method_desc, str(error.get("errorName", "")))
        or _ERROR_CODE_TO_STATUS.get(str(error.get("errorCode", "")))
        or _HTTP_STATUS_TO_STATUS.get(resp.status_code, grpc.StatusCode.UNKNOWN)
    )
    if status == grpc.StatusCode.UNKNOWN and 400 <= resp.status_code < 500:
        return TranscodeError(f"{method_desc.full_name} rejected with HTTP {resp.status_code}")
    log = logger.warning if resp.status_code >= 500 else logger.debug
    log("transcode call failed: %s -> HTTP %s (%s)", method_desc.full_name, resp.status_code, status.name)
    failure = nominal_error(status, f"HTTP {resp.status_code}: {resp.text[:500]}")
    if isinstance(error.get("errorName"), str):
        # Keep the full gateway error for callers that handle a service's declared errors.
        failure.__cause__ = ConjureHTTPError(requests.HTTPError(f"HTTP {resp.status_code}", response=resp))
    return failure


class _RetryLikeGrpc(RetryWithJitter):
    """Match gRPC by never replaying a read timeout. The server may still commit the call."""

    # urllib3 would otherwise also retry a 413 carrying Retry-After.
    RETRY_AFTER_STATUS_CODES = frozenset({429, 503})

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
    """Use the SDK trust store without Conjure's request compression."""
    session = HeaderProviderSession(header_provider)
    # A session default, as on the conjure sessions, so a header provider's value for it wins.
    session.headers[AI_AGENT_HEADER] = ai_agent_header_value()
    # With no auth handler, requests replaces the bearer token with a matching .netrc entry.
    session.auth = lambda request: request
    adapter = SslBypassRequestsAdapter(max_retries=max_retries, pool_maxsize=SERVICE_SESSION_POOL_SIZE)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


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
    """Bind the SDK's blocking stub calls to the method's annotated HTTP routes."""

    def __init__(self, channel: HttpTranscodeChannel, method_desc: MethodDescriptor) -> None:
        self._channel = channel
        self._method_desc = method_desc
        rule = method_desc.GetOptions().Extensions[annotations_pb2.http]
        self._rules = [rule, *rule.additional_bindings]
        self._response_cls = message_factory.GetMessageClass(method_desc.output_type)
        self._response_field = rule.response_body if rule.response_body != "*" else ""

    def _bind_request(self, request: Message) -> _HttpRequest:
        """Use the first route that can carry every field on this gateway."""
        method = self._method_desc
        refusal: TranscodeError | None = None
        for rule in self._rules:
            try:
                if rule.response_body != self._rules[0].response_body:
                    raise TranscodeError(f"{method.full_name} has HTTP routes with different response bodies")
                return _bind(
                    method, rule, request, supports_nested_query_params=self._channel.supports_nested_query_params
                )
            except TranscodeError as e:
                refusal = refusal or e
        assert refusal is not None  # there is always a primary route
        raise refusal

    def __call__(self, request: Message) -> Message:
        return self._unary_response(self._bind_request(request))

    def send_stream(self, request_iterator: Iterable[Message]) -> Message:
        """Buffer NDJSON so Requests sends a content length. Validate before consuming input."""
        rule = self._rules[0]
        _validate_binding(self._method_desc, rule)
        verb = rule.WhichOneof("pattern")
        body = "".join(json.dumps(json_format.MessageToDict(request)) + "\n" for request in request_iterator)
        return self._unary_response(_HttpRequest(verb.upper(), getattr(rule, verb), [], body))

    def receive_stream(self, request: Message) -> _HttpResponseStream:
        return _HttpResponseStream(self._response_messages(self._bind_request(request)))

    def _response_messages(self, request: _HttpRequest) -> Generator[Message, None, None]:
        """The gateway streams raw bytes and sends first-message metadata as headers."""
        with self._channel.send(self._method_desc, request) as resp:
            field = self._response_field or "data"
            first_only: dict[str, str] = {}
            if self._method_desc.output_type.full_name == _HTTP_BODY:
                first_only["content_type"] = resp.headers.get("content-type", "")
            elif "query_id" in self._method_desc.output_type.fields_by_name:
                first_only["query_id"] = resp.headers.get(_QUERY_ID_HEADER, "")
            for chunk in resp.iter_content(chunk_size=_STREAM_CHUNK_BYTES):
                yield self._response_cls(**{field: chunk}, **first_only)
                first_only = {}

    def _unary_response(self, request: _HttpRequest) -> Message:
        with self._channel.send(self._method_desc, request) as resp:
            text = resp.text.strip()
        message = self._response_cls()
        target = message
        if self._response_field:
            if resp.status_code == 204 and not text:
                return message
            target = getattr(message, self._response_field)
            target.SetInParent()  # Even an empty object represents a present field.
        try:
            # With unknown fields ignored, protobuf can silently parse an array as an empty message.
            if not text.startswith("{"):
                raise ValueError("Expected a JSON object")
            json_format.Parse(text, target, ignore_unknown_fields=True)
        except (ValueError, json_format.ParseError) as e:
            raise TranscodeError(
                f"{self._method_desc.full_name} returned HTTP {resp.status_code} with an invalid JSON response "
                f"(body[:120]={text[:120]!r})"
            ) from e
        return message


class HttpTranscodeChannel(grpc.Channel):
    """Bind generated stubs using the same configuration as create_grpc_channel."""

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
        validate_api_base_url(api_base_url)
        self.supports_nested_query_params = supports_nested_query_params
        self._base_url = api_base_url.rstrip("/")
        self._pool = descriptor_pool.Default()  # type: ignore[no-untyped-call]
        self._headers = {"authorization": auth_header, "User-Agent": user_agent}
        retry = _RetryLikeGrpc(
            total=service_config.max_num_retries,
            backoff_factor=service_config.backoff_slot_size / 1000,
            status_forcelist=_RetryLikeGrpc.RETRY_AFTER_STATUS_CODES,
            raise_on_status=False,  # Preserve the last response for SDK error translation.
        )
        self._session = _build_session(header_provider, retry)
        self._no_retry_session = _build_session(header_provider, 0)
        self._no_retry_methods = {f"{service}.{method}" for service, method in no_retry_methods}
        self._timeout: tuple[float, float] = (service_config.connect_timeout, service_config.read_timeout)
        security = service_config.security
        self._verify: str | None = security.trust_store_path if security is not None else None

    def session_for(self, method: MethodDescriptor) -> requests.Session:
        # The uploader owns replaying request streams.
        if method.client_streaming or method.full_name in self._no_retry_methods:
            return self._no_retry_session
        return self._session

    @contextmanager
    def send(self, method: MethodDescriptor, request: _HttpRequest) -> Iterator[requests.Response]:
        """Keep HTTP error translation and cleanup active through the last stream read."""
        logger.debug("transcode %s -> %s %s", method.full_name, request.verb, request.path)
        headers = self._headers.copy()
        if request.body is not None:
            headers["content-type"] = "application/x-ndjson" if method.client_streaming else "application/json"
        try:
            with self.session_for(method).request(
                request.verb,
                self._base_url + request.path,
                params=request.params or None,
                data=request.body,
                headers=headers,  # Per request so the header provider cannot override credentials.
                timeout=self._timeout,
                verify=self._verify,
                allow_redirects=False,  # A 307 or 308 could otherwise replay a write.
                stream=method.server_streaming,
            ) as resp:
                if resp.status_code >= 300:
                    raise _api_error(method, resp)
                yield resp
        except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError) as e:
            # ConnectTimeout is a ConnectionError. Requests also wraps timeouts after headers here.
            if e.args and isinstance(e.args[0], ReadTimeoutError):
                raise nominal_error(grpc.StatusCode.DEADLINE_EXCEEDED, str(e)) from e
            raise nominal_error(grpc.StatusCode.UNAVAILABLE, str(e)) from e
        except requests.Timeout as e:
            raise nominal_error(grpc.StatusCode.DEADLINE_EXCEEDED, str(e)) from e
        except requests.exceptions.ContentDecodingError as e:
            raise TranscodeError("Could not decode the HTTP response body") from e

    def _rpc(self, method: str) -> _HttpRpc:
        # Generated stubs pass "/pkg.Service/Method". The protobuf pool uses "pkg.Service.Method".
        return _HttpRpc(self, self._pool.FindMethodByName(method[1:].replace("/", ".")))

    def unary_unary(self, method: str, *args: Any, **kwargs: Any) -> _HttpRpc:  # type: ignore[override]
        return self._rpc(method)

    def stream_unary(self, method: str, *args: Any, **kwargs: Any) -> Any:
        return self._rpc(method).send_stream

    def unary_stream(self, method: str, *args: Any, **kwargs: Any) -> Any:
        return self._rpc(method).receive_stream

    def stream_stream(self, method: str, *args: Any, **kwargs: Any) -> Any:
        def unsupported(*args: Any, **kwargs: Any) -> NoReturn:
            raise TranscodeError(f"{method} uses bidirectional streaming, which the HTTP shim cannot send")

        return unsupported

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
