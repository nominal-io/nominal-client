"""Unit tests for the HTTP/JSON transcoding channel.

Each test drives a real generated stub bound to an `HttpTranscodeChannel` whose HTTP session is a
MagicMock, so it asserts transcoding behavior (proto -> HTTP request, HTTP response -> proto, failure
-> gRPC status) with no network.
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock

import grpc
import pytest
import requests
from conjure_python_client import ServiceConfiguration, SslConfiguration
from requests.adapters import BaseAdapter

from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core._utils.networking import HeaderProvider
from nominal.exceptions import HeaderConflictError, NominalAlreadyExistsError, NominalConfigError
from nominal.experimental.grpc_hacks import HttpTranscodeChannel, TranscodeError
from nominal.protos.attachments.v2 import attachments_pb2, attachments_pb2_grpc
from nominal.protos.authorization.markings.v1 import markings_pb2, markings_pb2_grpc
from nominal.protos.file_store.v1 import file_store_pb2, files_pb2, files_pb2_grpc
from nominal.protos.ingest.v2 import containerized_extractor_pb2 as ce_pb2
from nominal.protos.ingest.v2 import containerized_extractor_pb2_grpc
from nominal.protos.ingest.v2.internal import internal_ingest_service_pb2_grpc
from nominal.protos.registry.v2 import registry_pb2, registry_pb2_grpc
from nominal.protos.sql.v1 import sql_pb2, sql_pb2_grpc
from nominal.protos.uploads.v1 import uploads_pb2_grpc
from nominal.protos.workspaces.v1 import workspaces_pb2, workspaces_pb2_grpc

_BASE_URL = "https://api.example.test/api"


def _response(*, status: int = 200, text: str = "{}", content_type: str = "application/json") -> MagicMock:
    """Build a MagicMock standing in for a requests.Response."""
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status
    resp.text = text
    resp.headers = {"content-type": content_type}
    resp.url = f"{_BASE_URL}/x"
    resp.request = MagicMock(method="POST", url=f"{_BASE_URL}/x")
    return resp


def _channel(session: MagicMock) -> HttpTranscodeChannel:
    """Build a channel whose HTTP session is replaced by `session` (the transport seam)."""
    channel = HttpTranscodeChannel(
        api_base_url=_BASE_URL,
        service_config=ServiceConfiguration(uris=[_BASE_URL]),
        user_agent="test",
        auth_header="Bearer test",
    )
    channel._session = session
    return channel


def test_get_binds_path_field_and_maps_other_fields_to_query() -> None:
    """A GET request substitutes path fields into the URL and sends the rest as query params."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = registry_pb2_grpc.RegistryServiceStub(_channel(session))
    stub.GetImage(registry_pb2.GetImageRequest(rid="ri.image.1", workspace_rid="ri.ws.1"))
    verb, url = session.request.call_args.args
    assert verb == "GET"
    assert url == f"{_BASE_URL}/registry/v2/images/ri.image.1"
    assert session.request.call_args.kwargs["params"] == [("workspaceRid", "ri.ws.1")]
    assert session.request.call_args.kwargs["data"] is None


def test_star_body_excludes_path_bound_fields() -> None:
    """A body:'*' request serializes the whole message except fields already bound to the path."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = containerized_extractor_pb2_grpc.ContainerizedExtractorServiceStub(_channel(session))
    stub.UpdateContainerizedExtractor(ce_pb2.UpdateContainerizedExtractorRequest(rid="ri.ext.1", name="n"))
    verb, url = session.request.call_args.args
    assert verb == "PATCH"
    assert url == f"{_BASE_URL}/extractors/v2/ri.ext.1"
    assert json.loads(session.request.call_args.kwargs["data"]) == {"name": "n"}


def test_nested_path_field_is_bound_and_left_out_of_the_body() -> None:
    """A path template naming a nested field takes it from the sub-message and drops it from the body."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = attachments_pb2_grpc.AttachmentServiceStub(_channel(session))
    stub.UpdateAttachment(
        attachments_pb2.UpdateAttachmentRequest(attachment=attachments_pb2.Attachment(rid="ri.att.1", title="t"))
    )
    verb, url = session.request.call_args.args
    assert verb == "PATCH"
    assert url == f"{_BASE_URL}/attachments/v2/attachments/ri.att.1"
    assert json.loads(session.request.call_args.kwargs["data"]) == {"attachment": {"title": "t"}}


def test_named_body_sends_only_that_field() -> None:
    """A body:'<field>' request sends only that field as the body (repeated fields included)."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = markings_pb2_grpc.MarkingServiceStub(_channel(session))
    stub.ArchiveMarkings(markings_pb2.ArchiveMarkingsRequest(marking_rids=["ri.m.1", "ri.m.2"]))
    verb, url = session.request.call_args.args
    assert verb == "POST"
    assert url == f"{_BASE_URL}/authorization/markings/v1/archive-batch"
    assert json.loads(session.request.call_args.kwargs["data"]) == ["ri.m.1", "ri.m.2"]


def test_empty_repeated_named_body_sends_json_array() -> None:
    """An empty repeated named-body field is sent as [], not {}, matching its JSON type."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = markings_pb2_grpc.MarkingServiceStub(_channel(session))
    stub.ArchiveMarkings(markings_pb2.ArchiveMarkingsRequest())
    assert json.loads(session.request.call_args.kwargs["data"]) == []


def test_message_field_bound_to_query_raises_instead_of_being_dropped() -> None:
    """A message field on a body-less route fails the call, since the gateway would ignore it."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = files_pb2_grpc.FilesServiceStub(_channel(session))
    request = files_pb2.ListFilesRequest(drive_rid="ri.drive.1", parent_path=file_store_pb2.LogicalPath(path="/logs"))
    with pytest.raises(TranscodeError, match="parentPath"):
        stub.ListFiles(request)
    session.request.assert_not_called()


def test_response_body_wraps_singular_subfield() -> None:
    """A singular response_body field is wrapped back into the full response message."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response(text='{"rid": "ri.m.1"}')))
    stub = markings_pb2_grpc.MarkingServiceStub(_channel(session))
    resp = stub.GetMarking(markings_pb2.GetMarkingRequest(rid="ri.m.1"))
    assert resp.marking.rid == "ri.m.1"


@pytest.mark.parametrize(
    ("status", "error_code", "expected"),
    [
        (400, "INVALID_ARGUMENT", grpc.StatusCode.INVALID_ARGUMENT),
        (401, "UNAUTHORIZED", grpc.StatusCode.UNAUTHENTICATED),
        (403, "PERMISSION_DENIED", grpc.StatusCode.PERMISSION_DENIED),
        (404, "NOT_FOUND", grpc.StatusCode.NOT_FOUND),
        (409, "CONFLICT", grpc.StatusCode.ALREADY_EXISTS),
        (500, "FAILED_PRECONDITION", grpc.StatusCode.FAILED_PRECONDITION),
        (500, "TIMEOUT", grpc.StatusCode.DEADLINE_EXCEEDED),
        (500, "INTERNAL", grpc.StatusCode.INTERNAL),
    ],
)
def test_gateway_error_code_maps_to_grpc_status(status: int, error_code: str, expected: grpc.StatusCode) -> None:
    """A gateway error raises grpc.RpcError with the status the same failure has on a gRPC channel."""
    session = MagicMock(
        spec=requests.Session,
        request=MagicMock(return_value=_response(status=status, text=json.dumps({"errorCode": error_code}))),
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(grpc.RpcError) as exc_info:
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert exc_info.value.code() is expected


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (429, grpc.StatusCode.RESOURCE_EXHAUSTED),
        (503, grpc.StatusCode.UNAVAILABLE),
        (504, grpc.StatusCode.DEADLINE_EXCEEDED),
        (500, grpc.StatusCode.UNKNOWN),
    ],
)
def test_error_without_an_error_code_maps_by_http_status(status: int, expected: grpc.StatusCode) -> None:
    """The gateway's 429 and 503 and a proxy's error pages carry no errorCode, so the HTTP status decides."""
    session = MagicMock(
        spec=requests.Session,
        request=MagicMock(return_value=_response(status=status, text=json.dumps({"parameters": {}}))),
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(grpc.RpcError) as exc_info:
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert exc_info.value.code() is expected


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (requests.ConnectionError("connection refused"), grpc.StatusCode.UNAVAILABLE),
        (requests.ConnectTimeout("connect timed out"), grpc.StatusCode.UNAVAILABLE),
        (requests.exceptions.RetryError("too many 503 error responses"), grpc.StatusCode.UNAVAILABLE),
        (requests.ReadTimeout("read timed out"), grpc.StatusCode.DEADLINE_EXCEEDED),
    ],
)
def test_transport_failure_maps_to_grpc_status(failure: Exception, expected: grpc.StatusCode) -> None:
    """A request with no usable response raises grpc.RpcError, not a requests exception."""
    session = MagicMock(spec=requests.Session, request=MagicMock(side_effect=failure))
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(grpc.RpcError) as exc_info:
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert exc_info.value.code() is expected


def test_failure_translates_to_the_sdk_error_with_its_status_as_the_cause() -> None:
    """translate_grpc_errors gives the same NominalError as on gRPC, chained to an error callers can classify."""
    session = MagicMock(
        spec=requests.Session,
        request=MagicMock(return_value=_response(status=409, text=json.dumps({"errorCode": "CONFLICT"}))),
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(NominalAlreadyExistsError) as exc_info, translate_grpc_errors():
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    cause = exc_info.value.__cause__
    assert isinstance(cause, grpc.RpcError)
    assert cause.code() is grpc.StatusCode.ALREADY_EXISTS


def test_non_json_404_raises_route_level_transcode_error() -> None:
    """A non-JSON 404 means the transcoder didn't claim the route, so it raises TranscodeError."""
    session = MagicMock(
        spec=requests.Session,
        request=MagicMock(return_value=_response(status=404, text="<html>404</html>", content_type="text/html")),
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(TranscodeError):
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())


def test_remote_plaintext_url_is_rejected() -> None:
    """A plaintext URL for a remote host is refused, as on the gRPC channel, so the token never goes in clear."""
    with pytest.raises(NominalConfigError):
        HttpTranscodeChannel(
            api_base_url="http://api.example.test/api",
            service_config=ServiceConfiguration(uris=[_BASE_URL]),
            user_agent="test",
            auth_header="Bearer test",
        )


def test_binding_unannotated_service_fails_fast() -> None:
    """Binding a service whose methods lack http annotations fails when the stub is built."""
    channel = HttpTranscodeChannel(
        api_base_url=_BASE_URL,
        service_config=ServiceConfiguration(uris=[_BASE_URL]),
        user_agent="test",
        auth_header="Bearer test",
    )
    with pytest.raises(TranscodeError):
        internal_ingest_service_pb2_grpc.InternalIngestServiceStub(channel)


@pytest.mark.parametrize(
    ("stub_class", "rpc", "argument"),
    [
        pytest.param(uploads_pb2_grpc.UploadServiceStub, "UploadFile", iter(()), id="client-streaming"),
        pytest.param(sql_pb2_grpc.SqlServiceStub, "Query", sql_pb2.SqlServiceQueryRequest(), id="server-streaming"),
    ],
)
def test_streaming_rpc_is_refused_when_called_not_when_its_stub_is_built(
    stub_class: Any, rpc: str, argument: Any
) -> None:
    """A service with a streaming RPC still binds; only calling that RPC raises."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = stub_class(_channel(session))
    with pytest.raises(TranscodeError, match=rpc):
        getattr(stub, rpc)(argument)
    session.request.assert_not_called()


class _RecordingAdapter(BaseAdapter):
    """Answers every request with an empty JSON object and records what it was sent."""

    def send(
        self, request: requests.PreparedRequest, *args: Any, verify: Any = True, **kwargs: Any
    ) -> requests.Response:
        self.request = request
        self.verify = verify
        response = requests.Response()
        response.status_code = 200
        response._content = b"{}"
        response.request = request
        return response

    def close(self) -> None:
        pass


def _recorded_channel(
    adapter: _RecordingAdapter,
    *,
    security: SslConfiguration | None = None,
    header_provider: HeaderProvider | None = None,
) -> HttpTranscodeChannel:
    """Build a channel whose real session sends through `adapter` instead of the network."""
    channel = HttpTranscodeChannel(
        api_base_url=_BASE_URL,
        service_config=ServiceConfiguration(uris=[_BASE_URL], security=security),
        user_agent="test-agent",
        auth_header="Bearer test",
        header_provider=header_provider,
    )
    channel._session.mount("https://", adapter)
    return channel


def test_request_carries_the_clients_token_and_user_agent() -> None:
    """Each request is sent with the client's bearer token and user agent."""
    adapter = _RecordingAdapter()
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_recorded_channel(adapter))
    stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert adapter.request.headers["authorization"] == "Bearer test"
    assert adapter.request.headers["user-agent"] == "test-agent"


def test_header_provider_cannot_override_reserved_header() -> None:
    """A header_provider that returns authorization fails the call instead of replacing the token."""
    header_provider = MagicMock(spec=HeaderProvider)
    header_provider.headers.return_value = {"Authorization": "Bearer other"}
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(
        _recorded_channel(_RecordingAdapter(), header_provider=header_provider)
    )
    with pytest.raises(HeaderConflictError):
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())


def test_trust_store_wins_over_ca_bundle_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """The client's trust store verifies each request even when REQUESTS_CA_BUNDLE names another bundle."""
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", "/environment/bundle.pem")
    adapter = _RecordingAdapter()
    channel = _recorded_channel(adapter, security=SslConfiguration(trust_store_path="/client/trust-store.pem"))
    workspaces_pb2_grpc.WorkspaceServiceStub(channel).GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert adapter.verify == "/client/trust-store.pem"
