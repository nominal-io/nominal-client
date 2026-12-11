"""Unit tests for the HTTP/JSON transcoding channel.

Each test drives a real generated stub bound to an `HttpTranscodeChannel` whose HTTP session is a
MagicMock, so it asserts transcoding behavior (proto -> HTTP request, HTTP response -> proto, failure
-> gRPC status) with no network.
"""

from __future__ import annotations

import io
import json
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import requests
from conjure_python_client import ServiceConfiguration, SslConfiguration
from google.api import http_pb2  # type: ignore[import-untyped]
from requests.adapters import BaseAdapter
from urllib3.exceptions import ReadTimeoutError

from nominal.core._utils.ai_agent import AI_AGENT_HEADER, ai_agent_header_value
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core._utils.networking import HeaderProvider
from nominal.exceptions import (
    HeaderConflictError,
    NominalAlreadyExistsError,
    NominalAuthenticationError,
    NominalConfigError,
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
from nominal.experimental.http_transcoding import TranscodeError
from nominal.experimental.http_transcoding._transcode import HttpTranscodeChannel
from nominal.protos.attachments.v2 import attachments_pb2, attachments_pb2_grpc
from nominal.protos.authorization.markings.v1 import markings_pb2, markings_pb2_grpc
from nominal.protos.comments.v1 import comments_pb2, comments_pb2_grpc
from nominal.protos.file_store.v1 import file_store_pb2, files_pb2, files_pb2_grpc
from nominal.protos.ingest.v2 import containerized_extractor_pb2 as ce_pb2
from nominal.protos.ingest.v2 import containerized_extractor_pb2_grpc
from nominal.protos.ingest.v2.internal import internal_ingest_service_pb2_grpc
from nominal.protos.registry.v2 import registry_pb2, registry_pb2_grpc
from nominal.protos.skills.v1 import skills_pb2, skills_pb2_grpc
from nominal.protos.sql.v1 import sql_pb2, sql_pb2_grpc
from nominal.protos.uploads.v1 import uploads_pb2, uploads_pb2_grpc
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


def test_enum_path_field_is_sent_by_name() -> None:
    """An enum bound to the path is sent as its name, the spelling the route's other fields use."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = comments_pb2_grpc.CommentsServiceStub(_channel(session))
    stub.GetConversation(
        comments_pb2.GetConversationRequest(resource_type=comments_pb2.ResourceType.RUN, resource_rid="ri.run.1")
    )
    assert session.request.call_args.args == ("GET", f"{_BASE_URL}/comments/v2/conversations/RUN/ri.run.1")


def test_unset_path_field_fails_instead_of_addressing_another_route() -> None:
    """A request missing a path field is refused, since its URL would name the collection route."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = registry_pb2_grpc.RegistryServiceStub(_channel(session))
    with pytest.raises(TranscodeError, match="'rid' is unset"):
        stub.GetImage(registry_pb2.GetImageRequest(workspace_rid="ri.ws.1"))
    session.request.assert_not_called()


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


def test_nested_query_is_refused_before_an_older_gateway_can_list_the_root() -> None:
    """The default shim cannot return a drive-wide listing for a folder-scoped request."""
    entries = [{"directory": {"path": {"path": folder}}} for folder in ("left", "right")]
    root = _response(text=json.dumps({"entries": entries}))
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=root))
    stub = files_pb2_grpc.FilesServiceStub(_channel(session))
    for folder in ("left", "right"):
        request = files_pb2.ListFilesRequest(
            drive_rid="ri.drive.1", parent_path=file_store_pb2.LogicalPath(path=folder)
        )
        with pytest.raises(TranscodeError, match=r"parentPath.path.*supports_nested_query_params"):
            stub.ListFiles(request)
    session.request.assert_not_called()


def test_nested_fields_use_an_additional_body_binding_when_available() -> None:
    """A body binding carries the folder on gateways without dotted query support."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = files_pb2_grpc.FilesServiceStub(_channel(session))
    stub.ListFiles._rules.append(http_pb2.HttpRule(post="/list", body="*"))
    stub.ListFiles(
        files_pb2.ListFilesRequest(drive_rid="ri.drive.1", parent_path=file_store_pb2.LogicalPath(path="logs"))
    )
    assert session.request.call_args.args == ("POST", f"{_BASE_URL}/list")
    assert json.loads(session.request.call_args.kwargs["data"]) == {
        "driveRid": "ri.drive.1",
        "parentPath": {"path": "logs"},
    }


def test_message_with_no_fields_set_cannot_travel_in_the_query() -> None:
    """A set but empty message has no query parameter to carry its presence, so the call is refused."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = files_pb2_grpc.FilesServiceStub(_channel(session))
    with pytest.raises(TranscodeError, match="parentPath"):
        stub.ListFiles(files_pb2.ListFilesRequest(drive_rid="ri.drive.1", parent_path=file_store_pb2.LogicalPath()))
    session.request.assert_not_called()


def test_named_body_route_refuses_fields_outside_its_path_and_body() -> None:
    """A route with a named body takes no query parameters, so any other set field fails the call."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = registry_pb2_grpc.RegistryServiceStub(_channel(session))
    # No bound RPC has this shape today, so give one a named-body route.
    stub.GetImage._rules = [http_pb2.HttpRule(put="/registry/v2/images", body="rid")]
    with pytest.raises(TranscodeError, match="workspaceRid"):
        stub.GetImage(registry_pb2.GetImageRequest(rid="ri.image.1", workspace_rid="ri.ws.1"))
    session.request.assert_not_called()


def _virtual_download_request() -> files_pb2.GetDownloadUrlRequest:
    """A download request naming a revision by reference, which has no RID for the primary route's path."""
    request = files_pb2.GetDownloadUrlRequest()
    request.source_ref.virtual.s3.path = "a.csv"
    return request


def test_additional_binding_carries_a_request_the_primary_route_cannot() -> None:
    """A request the primary route cannot address is sent to the method's next route that can carry it."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = files_pb2_grpc.FilesServiceStub(_channel(session))
    # The installed protos predate this route.
    stub.GetDownloadUrl._rules.append(http_pb2.HttpRule(post="/file-store/v1/file-revisions/download-url", body="*"))

    stub.GetDownloadUrl(_virtual_download_request())

    assert session.request.call_args.args == ("POST", f"{_BASE_URL}/file-store/v1/file-revisions/download-url")
    assert json.loads(session.request.call_args.kwargs["data"]) == {"sourceRef": {"virtual": {"s3": {"path": "a.csv"}}}}


def test_request_no_route_can_carry_reports_the_primary_routes_refusal() -> None:
    """When no route can carry a request, the error names what the primary route was missing."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = files_pb2_grpc.FilesServiceStub(_channel(session))
    with pytest.raises(TranscodeError, match="'file_revision_rid' is unset"):
        stub.GetDownloadUrl(_virtual_download_request())
    session.request.assert_not_called()


def test_boolean_query_field_is_sent_in_json_spelling() -> None:
    """A boolean query parameter is sent as true or false, not as Python spells it."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response()))
    stub = files_pb2_grpc.FilesServiceStub(_channel(session))
    stub.ListFiles(files_pb2.ListFilesRequest(drive_rid="ri.drive.1", include_removed=True))
    assert session.request.call_args.kwargs["params"] == [("includeRemoved", "true")]


def test_response_body_wraps_singular_subfield() -> None:
    """A singular response_body field is wrapped back into the full response message."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response(text='{"rid": "ri.m.1"}')))
    stub = markings_pb2_grpc.MarkingServiceStub(_channel(session))
    resp = stub.GetMarking(markings_pb2.GetMarkingRequest(rid="ri.m.1"))
    assert resp.marking.rid == "ri.m.1"


@pytest.mark.parametrize(
    ("status", "error_code", "expected"),
    [
        (400, "INVALID_ARGUMENT", NominalInvalidArgumentError),
        (401, "UNAUTHORIZED", NominalAuthenticationError),
        (403, "PERMISSION_DENIED", NominalPermissionDeniedError),
        (404, "NOT_FOUND", NominalNotFoundError),
        (409, "CONFLICT", NominalAlreadyExistsError),
        (500, "FAILED_PRECONDITION", NominalFailedPreconditionError),
        (500, "TIMEOUT", NominalDeadlineExceededError),
        (500, "INTERNAL", NominalInternalError),
    ],
)
def test_gateway_error_code_raises_the_matching_sdk_error(
    status: int, error_code: str, expected: type[NominalError]
) -> None:
    """A gateway error raises the SDK error the same failure raises on a gRPC channel."""
    session = MagicMock(
        spec=requests.Session,
        request=MagicMock(return_value=_response(status=status, text=json.dumps({"errorCode": error_code}))),
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(NominalError) as exc_info:
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert type(exc_info.value) is expected


@pytest.mark.parametrize(
    ("error_name", "expected"),
    [
        ("NominalSkillsV1:SkillErrorVersionConflict", NominalConflictError),
        ("NominalSkillsV1:SkillErrorSkillAlreadyExists", NominalAlreadyExistsError),
    ],
)
def test_conflict_raises_the_error_its_service_error_declares(error_name: str, expected: type[NominalError]) -> None:
    """The gateway reports a stale update and a duplicate both as CONFLICT; the error each declares differs."""
    body = json.dumps({"errorCode": "CONFLICT", "errorName": error_name})
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response(status=409, text=body)))
    stub = skills_pb2_grpc.SkillsServiceStub(_channel(session))
    with pytest.raises(NominalError) as exc_info:
        stub.UpdateSkill(skills_pb2.UpdateSkillRequest(skill=skills_pb2.Skill(skill_rid="ri.skill.1")))
    assert type(exc_info.value) is expected


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (429, NominalResourceExhaustedError),
        (503, NominalUnavailableError),
        (504, NominalDeadlineExceededError),
        (500, NominalUnknownError),
    ],
)
def test_error_without_an_error_code_is_named_by_http_status(status: int, expected: type[NominalError]) -> None:
    """The gateway's 429 and 503 and a proxy's error pages carry no errorCode, so the HTTP status decides."""
    session = MagicMock(
        spec=requests.Session,
        request=MagicMock(return_value=_response(status=status, text=json.dumps({"parameters": {}}))),
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(NominalError) as exc_info:
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert type(exc_info.value) is expected


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (requests.ConnectionError("connection refused"), NominalUnavailableError),
        (requests.ConnectTimeout("connect timed out"), NominalUnavailableError),
        (requests.ReadTimeout("read timed out"), NominalDeadlineExceededError),
    ],
)
def test_transport_failure_raises_an_sdk_error(failure: Exception, expected: type[NominalError]) -> None:
    """A request with no usable response raises an SDK error, not a requests exception."""
    session = MagicMock(spec=requests.Session, request=MagicMock(side_effect=failure))
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(NominalError) as exc_info:
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert type(exc_info.value) is expected


def test_failure_passes_through_grpc_error_translation_unchanged() -> None:
    """A call site's translate_grpc_errors block leaves the transport's SDK error as it is."""
    session = MagicMock(
        spec=requests.Session,
        request=MagicMock(return_value=_response(status=409, text=json.dumps({"errorCode": "CONFLICT"}))),
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(NominalAlreadyExistsError, match="HTTP 409"), translate_grpc_errors():
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())


def test_non_json_404_raises_route_level_transcode_error() -> None:
    """A non-JSON 404 means the transcoder didn't claim the route, so it raises TranscodeError."""
    session = MagicMock(
        spec=requests.Session,
        request=MagicMock(return_value=_response(status=404, text="<html>404</html>", content_type="text/html")),
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(TranscodeError):
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())


def test_non_json_success_body_raises_transcode_error() -> None:
    """A 200 carrying a proxy's own page, such as a WAF block page, fails as an SDK error."""
    page = _response(text="<html>Request Rejected</html>", content_type="text/html")
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=page))
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(TranscodeError, match="Request Rejected"):
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())


@pytest.mark.parametrize(("status", "text"), [(200, ""), (200, " \n"), (204, "")])
def test_whole_message_response_requires_json(status: int, text: str) -> None:
    """A missing whole-message response is a transcoding failure."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response(status=status, text=text)))
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_channel(session))
    with pytest.raises(TranscodeError, match=f"HTTP {status}"):
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())


def test_no_content_leaves_named_response_field_unset() -> None:
    """The gateway sends 204 when the named response field is absent."""
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=_response(status=204, text="")))
    stub = markings_pb2_grpc.MarkingServiceStub(_channel(session))
    response = stub.GetMarking(markings_pb2.GetMarkingRequest(rid="ri.m.1"))
    assert not response.HasField("marking")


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


def test_client_streaming_rpc_sends_its_messages_as_ndjson_without_retries() -> None:
    """A client-streaming call posts one JSON line per request message on the session that never retries."""
    uploaded = _response(text='{"file": {"objectPath": "s3://bucket/key"}}')
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=uploaded))
    channel = _channel(MagicMock(spec=requests.Session))
    channel._no_retry_session = session
    stub = uploads_pb2_grpc.UploadServiceStub(channel)

    response = stub.UploadFile(
        iter(
            [
                uploads_pb2.UploadFileRequest(metadata=uploads_pb2.UploadFileMetadata(file_name="a.csv", size_bytes=3)),
                uploads_pb2.UploadFileRequest(data=b"a,b"),
            ]
        )
    )

    assert response.file.object_path == "s3://bucket/key"
    assert session.request.call_args.args == ("POST", f"{_BASE_URL}/uploads/v1/files")
    assert session.request.call_args.kwargs["headers"]["content-type"] == "application/x-ndjson"
    lines = session.request.call_args.kwargs["data"].splitlines()
    assert [json.loads(line) for line in lines] == [
        {"metadata": {"fileName": "a.csv", "sizeBytes": "3"}},
        {"data": "YSxi"},
    ]


class _RecordingAdapter(BaseAdapter):
    """Answers every request with one canned response and records what it was sent."""

    def __init__(self, status: int = 200, headers: dict[str, str] | None = None, body: bytes = b"{}") -> None:
        super().__init__()
        self._status = status
        self._headers = headers or {}
        self._body = body
        self.requests: list[requests.PreparedRequest] = []

    def send(
        self, request: requests.PreparedRequest, *args: Any, verify: Any = True, **kwargs: Any
    ) -> requests.Response:
        self.requests.append(request)
        self.verify = verify
        response = requests.Response()
        response.status_code = self._status
        response.headers.update(self._headers)
        response.raw = io.BytesIO(self._body)
        response.request = request
        response.url = request.url or ""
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


def test_server_streaming_rpc_yields_the_raw_response_bytes() -> None:
    """A raw-byte response stream is yielded as messages whose payloads join to it, the first with the query id."""
    payload = bytes(range(256)) * 8192  # two chunks
    headers = {"content-type": "application/octet-stream", "x-nominal-query-id": "q-1"}
    adapter = _RecordingAdapter(headers=headers, body=payload)
    stub = sql_pb2_grpc.SqlServiceStub(_recorded_channel(adapter))

    responses = list(stub.Query(sql_pb2.SqlServiceQueryRequest(query="SELECT 1")))

    assert b"".join(response.payload for response in responses) == payload
    assert [response.query_id for response in responses[:2]] == ["q-1", ""]
    assert adapter.requests[0].method == "POST"
    assert adapter.requests[0].url == f"{_BASE_URL}/sql/v1/query"


def test_cancelling_a_partially_read_stream_closes_its_response() -> None:
    raw = io.BytesIO(b"partially read body")
    response = requests.Response()
    response.status_code = 200
    response.raw = raw
    stub = sql_pb2_grpc.SqlServiceStub(_channel(MagicMock(request=MagicMock(return_value=response))))
    call = stub.Query(sql_pb2.SqlServiceQueryRequest(query="SELECT 1"))
    assert next(call).payload
    assert not raw.closed
    assert call.cancel()
    assert raw.closed
    assert not call.cancel()


def test_server_streaming_http_body_rpc_yields_its_data() -> None:
    """A google.api.HttpBody response stream yields the body's bytes, with its content type on the first message."""
    adapter = _RecordingAdapter(headers={"content-type": "text/csv"}, body=b"a,b\n1,2\n")
    stub = attachments_pb2_grpc.AttachmentServiceStub(_recorded_channel(adapter))

    responses = list(stub.GetAttachmentContent(attachments_pb2.GetAttachmentContentRequest(attachment_rid="ri.a.1")))

    assert b"".join(response.data for response in responses) == b"a,b\n1,2\n"
    assert responses[0].content_type == "text/csv"
    assert adapter.requests[0].url == f"{_BASE_URL}/attachments/v2/attachments/ri.a.1/content"


def test_server_streaming_failure_raises_its_sdk_error_when_iterated() -> None:
    """A stream the gateway refuses raises its SDK error from the iterator, as a gRPC stream does."""
    body = json.dumps({"errorCode": "INVALID_ARGUMENT"}).encode()
    adapter = _RecordingAdapter(status=400, headers={"content-type": "application/json"}, body=body)
    stub = sql_pb2_grpc.SqlServiceStub(_recorded_channel(adapter))

    responses = stub.Query(sql_pb2.SqlServiceQueryRequest(query="SELEC"))

    with pytest.raises(NominalError) as exc_info:
        next(responses)
    assert type(exc_info.value) is NominalInvalidArgumentError


@pytest.mark.parametrize("status", [200, 400])
def test_stream_body_timeout_raises_deadline_exceeded_and_closes_response(status: int) -> None:
    """A timeout reading either the payload or the gateway error closes the stream and raises an SDK deadline."""
    response = requests.Response()
    response.status_code = status
    response.headers["Content-Type"] = "application/json"
    raw = MagicMock()
    raw.stream.side_effect = ReadTimeoutError(None, "/", "read timed out")
    response.raw = raw
    session = MagicMock(spec=requests.Session, request=MagicMock(return_value=response))
    stub = sql_pb2_grpc.SqlServiceStub(_channel(session))

    with pytest.raises(NominalDeadlineExceededError):
        next(stub.Query(sql_pb2.SqlServiceQueryRequest(query="SELECT 1")))
    raw.close.assert_called_once()


def test_request_carries_the_clients_token_user_agent_and_ai_agent() -> None:
    """Each request is sent with the client's bearer token, user agent and AI agent header."""
    adapter = _RecordingAdapter()
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_recorded_channel(adapter))
    stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert adapter.requests[0].headers["authorization"] == "Bearer test"
    assert adapter.requests[0].headers["user-agent"] == "test-agent"
    assert adapter.requests[0].headers[AI_AGENT_HEADER] == ai_agent_header_value()


def test_netrc_entry_does_not_replace_the_token(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A .netrc entry for the API host is ignored, so the request keeps the client's bearer token."""
    netrc = tmp_path / "netrc"
    netrc.write_text("machine api.example.test login someone password secret\n")
    monkeypatch.setenv("NETRC", str(netrc))
    adapter = _RecordingAdapter()
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(_recorded_channel(adapter))
    stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert adapter.requests[0].headers["authorization"] == "Bearer test"


def test_header_provider_cannot_override_reserved_header() -> None:
    """A header_provider that returns authorization fails the call instead of replacing the token."""
    header_provider = MagicMock(spec=HeaderProvider)
    header_provider.headers.return_value = {"Authorization": "Bearer other"}
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(
        _recorded_channel(_RecordingAdapter(), header_provider=header_provider)
    )
    with pytest.raises(HeaderConflictError):
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())


def test_redirect_fails_the_call_instead_of_being_followed() -> None:
    """A 307 is an error, not a second request, so a write's body is sent once."""
    adapter = _RecordingAdapter(status=307, headers={"location": f"{_BASE_URL}/elsewhere"})
    stub = skills_pb2_grpc.SkillsServiceStub(_recorded_channel(adapter))
    with pytest.raises(NominalError):
        stub.CreateSkill(skills_pb2.CreateSkillRequest(skill=skills_pb2.Skill(workspace_rid="ri.ws.1")))
    assert len(adapter.requests) == 1


class _ThrottlingGateway(HTTPServer):
    request_count = 0
    seconds_before_answering = 0.0


class _ThrottlingHandler(BaseHTTPRequestHandler):
    """Answers every request as the gateway answers a throttled one, and counts the requests."""

    server: _ThrottlingGateway

    def do_GET(self) -> None:
        self.server.request_count += 1
        time.sleep(self.server.seconds_before_answering)
        body = b'{"parameters": {}}'
        self.send_response(429)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def throttling_gateway() -> Iterator[_ThrottlingGateway]:
    server = _ThrottlingGateway(("127.0.0.1", 0), _ThrottlingHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()
    thread.join()


def test_exhausted_retries_surface_the_last_status(throttling_gateway: _ThrottlingGateway) -> None:
    """When every attempt is throttled, the call fails with the gateway's status, not a requests error."""
    url = f"http://127.0.0.1:{throttling_gateway.server_port}"
    channel = HttpTranscodeChannel(
        api_base_url=url,
        service_config=ServiceConfiguration(uris=[url], max_num_retries=1, backoff_slot_size=1),
        user_agent="test",
        auth_header="Bearer test",
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(channel)
    with pytest.raises(NominalError) as exc_info:
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert type(exc_info.value) is NominalResourceExhaustedError
    assert throttling_gateway.request_count == 2


def test_read_timeout_is_not_retried(throttling_gateway: _ThrottlingGateway) -> None:
    """A call whose read times out fails with DEADLINE_EXCEEDED after one attempt, as on the gRPC channel."""
    throttling_gateway.seconds_before_answering = 0.5
    url = f"http://127.0.0.1:{throttling_gateway.server_port}"
    channel = HttpTranscodeChannel(
        api_base_url=url,
        service_config=ServiceConfiguration(uris=[url], max_num_retries=2, backoff_slot_size=1, read_timeout=0.1),
        user_agent="test",
        auth_header="Bearer test",
    )
    stub = workspaces_pb2_grpc.WorkspaceServiceStub(channel)
    with pytest.raises(NominalError) as exc_info:
        stub.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert type(exc_info.value) is NominalDeadlineExceededError
    assert throttling_gateway.request_count == 1


def test_trust_store_wins_over_ca_bundle_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """The client's trust store verifies each request even when REQUESTS_CA_BUNDLE names another bundle."""
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", "/environment/bundle.pem")
    adapter = _RecordingAdapter()
    channel = _recorded_channel(adapter, security=SslConfiguration(trust_store_path="/client/trust-store.pem"))
    workspaces_pb2_grpc.WorkspaceServiceStub(channel).GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    assert adapter.verify == "/client/trust-store.pem"
