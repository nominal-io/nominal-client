"""Bind generated gRPC stubs to their google.api.http routes for blocking SDK calls.

Validate at call time so a new unsupported method cannot break unrelated services.
ProtoJSON ignores unknown fields and drops unknown enum names.
"""

from __future__ import annotations

import inspect
import json
import logging
import re
from collections.abc import Generator, Iterable, Iterator, Mapping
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
_STREAM_EXPORT = "nominal.dataexports.v1.DataExportService.StreamExport"
_QUERY_ID_HEADER = "x-nominal-query-id"
_STREAM_CHUNK_BYTES = 1024 * 1024

_PATH_SEGMENT = re.compile(r"\{([\w.]+)\}")


class TranscodeError(NominalError):
    """The HTTP binding, request, or response is incompatible with the shim."""


@dataclass(frozen=True)
class _HttpRequest:
    """One RPC as the gateway reads it. ``path`` is relative to the API base URL."""

    verb: str
    path: str
    params: list[tuple[str, str]] | None = None
    body: str | None = None


def _validate_binding(method: MethodDescriptor, rule: HttpRule) -> tuple[str, str]:
    """Check one candidate route before using it for a call."""
    name = method.full_name
    verb = rule.WhichOneof("pattern")
    if not verb:
        raise TranscodeError(f"{name} has no google.api.http annotation")
    template = getattr(rule, verb)
    if verb == "custom" or not template.startswith("/") or re.search(r"[{}?#=]", _PATH_SEGMENT.sub("", template)):
        raise TranscodeError(f"{name} has an unsupported HTTP path template")
    if method.client_streaming and (rule.body != "*" or "{" in template):
        raise TranscodeError(f"{name} must send whole request messages as NDJSON")
    if rule.body not in ("", "*"):
        field = method.input_type.fields_by_name.get(rule.body)
        if field is None or not (
            (field.is_repeated and field.type == field.TYPE_STRING)
            or (not field.is_repeated and field.message_type is not None)
        ):
            raise TranscodeError(f"{name} has unsupported request body {rule.body!r}")

    _validate_response(method, rule.response_body)
    return verb.upper(), template


def _validate_response(method: MethodDescriptor, projection: str) -> None:
    """Reject projections that cannot reconstruct a complete response message."""
    name = method.full_name
    output = method.output_type
    if method.server_streaming:
        if not projection and (output.full_name == _HTTP_BODY or name == _STREAM_EXPORT):
            return
        payload = output.fields_by_name.get(projection)
        if payload is None or payload.type != payload.TYPE_BYTES or payload.is_repeated:
            raise TranscodeError(f"{name} requires a raw byte stream")
        return

    if projection not in ("", "*"):
        field = output.fields_by_name.get(projection)
        if field is None or field.message_type is None or field.is_repeated or len(output.fields) != 1:
            raise TranscodeError(f"{name} must project a single message field, got {projection!r}")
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
            field = desc.fields_by_name.get(parent)
            if field is None or field.is_repeated or field.message_type is None:
                raise TranscodeError(f"{full_method}: unsupported path field {field_path!r}")
            holder, desc = holder.get(field.json_name, {}), field.message_type
            if not isinstance(holder, dict):
                raise TranscodeError(f"{full_method}: cannot traverse path field {field_path!r}")
        field = desc.fields_by_name.get(leaf)
        if field is None or field.is_repeated or field.message_type is not None:
            raise TranscodeError(f"{full_method}: expected scalar path field {field_path!r}")
        value = holder.pop(field.json_name, None)
        if value is None:
            raise TranscodeError(f"{full_method}: path field {field_path!r} is unset")
        encoded = quote(_param_text(value), safe="")
        # Requests normalizes dot segments before sending, which can change the addressed resource.
        if encoded in ("", ".", ".."):
            raise TranscodeError(f"{full_method}: path field {field_path!r} would change the HTTP route")
        return encoded

    return _PATH_SEGMENT.sub(sub, template)


def _query_params(
    full_method: str, descriptor: Descriptor, values: dict[str, Any], *, allow_nested: bool, prefix: str = ""
) -> Iterator[tuple[str, str]]:
    """Flatten nested messages to dotted names and repeat keys for repeated scalars."""
    fields = {field.json_name: field for field in descriptor.fields}
    for key, value in values.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            field = fields[key]
            if field.is_repeated or field.message_type.full_name.startswith("google.protobuf.") or not value:
                raise TranscodeError(f"{full_method}: field {name!r} has no form a query parameter can carry")
            yield from _query_params(
                full_method, field.message_type, value, allow_nested=allow_nested, prefix=f"{name}."
            )
            continue
        if "." in name and not allow_nested:
            raise TranscodeError(
                f"{full_method}: older gateways ignore the nested query parameter {name!r}. "
                "Use supports_nested_query_params=True only after verifying gateway support."
            )
        for item in value if isinstance(value, list) else [value]:
            if isinstance(item, (dict, list)):
                raise TranscodeError(f"{full_method}: field {name!r} has no form a query parameter can carry")
            yield name, _param_text(item)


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
        refusal: TranscodeError | None = None
        for rule in self._rules:
            if rule.response_body != self._rules[0].response_body:
                continue  # Alternatives must use the same response decoder.
            try:
                return self._bind(rule, request)
            except TranscodeError as e:
                refusal = refusal or e
        assert refusal is not None  # The primary rule was always tried.
        raise refusal

    def _bind(self, rule: HttpRule, request: Message) -> _HttpRequest:
        method = self._method_desc
        verb, template = _validate_binding(method, rule)
        name = method.full_name
        values = json_format.MessageToDict(request)
        path = _fill_path(name, template, request.DESCRIPTOR, values)
        if rule.body == "*":
            return _HttpRequest(verb, path, body=json.dumps(values))
        if rule.body:
            # ProtoJSON omits empty lists. The gateway ignores query parameters on routes with bodies.
            field = request.DESCRIPTOR.fields_by_name[rule.body]
            body = values.pop(field.json_name, [] if field.is_repeated else {})
            if values:
                raise TranscodeError(f"{name}: fields {sorted(values)} are outside the path and body of the HTTP route")
            return _HttpRequest(verb, path, body=json.dumps(body))

        params = _query_params(
            name, request.DESCRIPTOR, values, allow_nested=self._channel.supports_nested_query_params
        )
        return _HttpRequest(verb, path, params=list(params))

    def __call__(self, request: Message) -> Message:
        return self._unary_response(self._bind_request(request))

    def send_stream(self, request_iterator: Iterable[Message]) -> Message:
        """Buffer NDJSON so Requests sends a content length. Validate before consuming input."""
        verb, path = _validate_binding(self._method_desc, self._rules[0])
        body = "".join(json.dumps(json_format.MessageToDict(request)) + "\n" for request in request_iterator)
        return self._unary_response(_HttpRequest(verb, path, body=body))

    def receive_stream(self, request: Message) -> _HttpResponseStream:
        return _HttpResponseStream(self._response_messages(self._bind_request(request)))

    def _response_messages(self, request: _HttpRequest) -> Generator[Message, None, None]:
        """Decode unprojected export messages as NDJSON and projected byte streams as raw chunks."""
        with self._channel.send(self._method_desc, request) as resp:
            if self._method_desc.full_name == _STREAM_EXPORT and not self._response_field:
                for line in resp.iter_lines(chunk_size=_STREAM_CHUNK_BYTES):
                    try:
                        yield json_format.Parse(line, self._response_cls(), ignore_unknown_fields=True)
                    except json_format.ParseError as error:
                        raise TranscodeError("Invalid export stream message") from error
                return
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
        minimum_timeouts: Mapping[str, float] | None = None,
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
        self._minimum_timeouts = minimum_timeouts or {}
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
        timeout = self._minimum_timeouts.get(f"/{method.containing_service.full_name}/{method.name}", 0.0)
        headers = self._headers.copy()
        if request.body is not None:
            headers["content-type"] = "application/x-ndjson" if method.client_streaming else "application/json"
        try:
            with self.session_for(method).request(
                request.verb,
                self._base_url + request.path,
                params=request.params,
                data=request.body,
                headers=headers,  # Per request so the header provider cannot override credentials.
                timeout=(self._timeout[0], max(self._timeout[1], timeout)),
                verify=self._verify,
                allow_redirects=False,  # A 307 or 308 could otherwise replay a write.
                stream=method.server_streaming,
            ) as resp:
                if resp.status_code >= 300:
                    raise _api_error(method, resp)
                yield resp
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as e:
            # ConnectTimeout is retryable. Requests wraps read timeouts after headers as ConnectionError.
            read_timeout = e.args and isinstance(e.args[0], ReadTimeoutError)
            if read_timeout or (isinstance(e, requests.Timeout) and not isinstance(e, requests.ConnectTimeout)):
                raise nominal_error(grpc.StatusCode.DEADLINE_EXCEEDED, f"{method.full_name} read timed out") from None
            # Requests errors can contain the entire query string, including page tokens.
            detail = f"{method.full_name} failed with {type(e).__name__}"
            raise nominal_error(grpc.StatusCode.UNAVAILABLE, detail) from None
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
