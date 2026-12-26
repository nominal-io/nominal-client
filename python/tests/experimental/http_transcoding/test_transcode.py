"""HTTP transcoding contracts exercised through the SDK's generated stubs."""

from __future__ import annotations

import dataclasses
import io
import json
import traceback
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests
from google.api import http_pb2  # type: ignore[import-untyped]
from urllib3.exceptions import ProtocolError, ReadTimeoutError

from nominal import exceptions
from nominal.core import NominalClient
from nominal.core._clientsbunch import ON_BEHALF_OF_USER_RID_HEADER, ClientsBunch
from nominal.core._utils.ai_agent import AI_AGENT_HEADER, ai_agent_header_value
from nominal.core._utils.networking import HeaderProvider, SslBypassRequestsAdapter
from nominal.experimental import as_user
from nominal.experimental.http_transcoding import TranscodeError, with_http_shim
from nominal.experimental.http_transcoding._transcode import _HttpRpc, _validate_binding
from nominal.protos.attachments.v2 import attachments_pb2
from nominal.protos.authorization.markings.v1 import markings_pb2
from nominal.protos.dataexports.v1 import data_exports_pb2
from nominal.protos.file_store.v1 import file_store_pb2, files_pb2
from nominal.protos.ingest.v2.internal import internal_ingest_service_pb2, internal_ingest_service_pb2_grpc
from nominal.protos.skills.v1 import skills_pb2
from nominal.protos.sql.v1 import sql_pb2
from nominal.protos.uploads.v1 import uploads_pb2
from nominal.protos.workspaces.v1 import workspaces_pb2

_URL = "https://api.example.test/api"


@pytest.fixture
def clients() -> ClientsBunch:
    return with_http_shim(NominalClient.from_token("test", _URL))._clients


@pytest.fixture
def response(monkeypatch: pytest.MonkeyPatch) -> requests.Response:
    """Keep request preparation and response streaming real, replacing only the network send."""
    reply = requests.Response()
    reply.status_code = 200
    reply.headers["Content-Type"] = "application/json"
    reply.raw = io.BytesIO(b"{}")

    def send(adapter: object, request: requests.PreparedRequest, **kwargs: object) -> requests.Response:
        reply.request = request
        reply.url = request.url
        return reply

    monkeypatch.setattr(SslBypassRequestsAdapter, "send", send)
    return reply


def test_installed_bindings(clients: ClientsBunch) -> None:
    """Catch unsupported protobuf upgrades even for RPCs the test suite never calls."""
    checked = set()
    for field in dataclasses.fields(clients):
        stub = getattr(clients, field.name)
        for call in getattr(stub, "__dict__", {}).values():
            rpc = getattr(call, "__self__", call)  # Streaming stubs bind methods of the RPC.
            if isinstance(rpc, _HttpRpc):
                checked.add(rpc._method_desc.full_name)
                for rule in rpc._rules:
                    _validate_binding(rpc._method_desc, rule)
                    assert rule.response_body == rpc._rules[0].response_body, rpc._method_desc.full_name
    assert checked


@pytest.mark.parametrize("shim_first", [True, False])
def test_impersonation_preserves_headers_and_nested_query_opt_in(shim_first: bool, response: requests.Response) -> None:
    """Both transform orders preserve dynamic headers and replace a prior identity."""
    provider = MagicMock(spec=HeaderProvider)
    provider.headers.side_effect = [{"X-Route": "a", ON_BEHALF_OF_USER_RID_HEADER.lower(): "old"}, {"X-Route": "b"}]
    original = NominalClient.from_token("test", _URL, extra_headers=provider)
    if shim_first:
        client = as_user(with_http_shim(original, supports_nested_query_params=True), "user")
    else:
        client = with_http_shim(as_user(original, "user"), supports_nested_query_params=True)
    assert not isinstance(original._clients.drive_files.ListFiles, _HttpRpc)
    for route in ("a", "b"):
        client._clients.drive_files.ListFiles(
            files_pb2.ListFilesRequest(drive_rid="drive", parent_path=file_store_pb2.LogicalPath(path="logs"))
        )
        assert response.request.url == f"{_URL}/file-store/v1/drives/drive/files?parentPath.path=logs"
        assert response.request.headers["X-Route"] == route
        assert response.request.headers[ON_BEHALF_OF_USER_RID_HEADER] == "user"


def test_client_credentials(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clients: ClientsBunch) -> None:
    """The SDK token and trust store take precedence over Requests environment defaults."""
    netrc = tmp_path / "netrc"
    netrc.write_text("machine api.example.test login someone password secret\n")
    monkeypatch.setenv("NETRC", str(netrc))
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", "/environment/bundle.pem")
    reply = requests.Response()
    reply.status_code = 200
    reply.raw = io.BytesIO(b"{}")
    with patch.object(SslBypassRequestsAdapter, "send", return_value=reply) as send:
        clients.workspace.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
    headers = send.call_args.args[0].headers
    assert headers["authorization"] == "Bearer test"
    assert headers[AI_AGENT_HEADER] == ai_agent_header_value()
    assert send.call_args.kwargs["verify"] == clients._service_config.security.trust_store_path


@pytest.mark.parametrize(
    "failure,expected",
    [
        (requests.ConnectTimeout, exceptions.NominalUnavailableError),
        (requests.ReadTimeout, exceptions.NominalDeadlineExceededError),
        (requests.exceptions.ContentDecodingError, TranscodeError),
    ],
)
def test_transport_errors(clients: ClientsBunch, failure: type[Exception], expected: type[Exception]) -> None:
    """Connect and read timeouts have different retry implications for writes."""
    with patch.object(SslBypassRequestsAdapter, "send", side_effect=failure), pytest.raises(expected):
        clients.workspace.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())


def test_connection_error_omits_query_parameters(clients: ClientsBunch) -> None:
    """Requests can include the full URL in connection failures and their tracebacks."""
    failure = requests.ConnectionError("Max retries exceeded with url: /files?pageToken=private-token")
    with (
        patch.object(SslBypassRequestsAdapter, "send", side_effect=failure),
        pytest.raises(exceptions.NominalUnavailableError, match="ListFiles") as error,
    ):
        clients.drive_files.ListFiles(files_pb2.ListFilesRequest(page_token="private-token", drive_rid="drive"))
    assert "pageToken=private-token" not in "".join(traceback.format_exception(error.value))


def test_retry_policy(clients: ClientsBunch) -> None:
    """Retry transient HTTP failures, never a redirect, oversized body, timed-out read or unsafe write."""
    channel = clients.skills.GetSkill._channel
    retry = channel.session_for(clients.skills.GetSkill._method_desc).get_adapter(_URL).max_retries
    assert retry.total > 0 and not retry.raise_on_status
    assert retry.is_retry("GET", 429) and retry.is_retry("GET", 503)
    assert not retry.is_retry("GET", 308)
    assert not retry.is_retry("GET", 413, has_retry_after=True)
    assert retry.increment(method="GET", error=ProtocolError("disconnect")).total == retry.total - 1
    with pytest.raises(ReadTimeoutError):
        retry.increment(error=ReadTimeoutError(None, "/", "timeout"))
    for rpc in (clients.run.CreateRun, clients.skills.UpdateSkill, clients.upload.UploadFile.__self__):
        assert channel.session_for(rpc._method_desc).get_adapter(_URL).max_retries.total == 0


def test_nested_path_excluded_from_body(clients: ClientsBunch, response: requests.Response) -> None:
    """A whole-message body omits just the nested field used in the path."""
    attachment = attachments_pb2.Attachment(rid="ri.att.1", title="title")
    clients.attachment.UpdateAttachment(attachments_pb2.UpdateAttachmentRequest(attachment=attachment))
    assert response.request.method == "PATCH"
    assert response.request.url == f"{_URL}/attachments/v2/attachments/ri.att.1"
    assert json.loads(response.request.body) == {"attachment": {"title": "title"}}


@pytest.mark.parametrize("rids", [[], ["a", "b"]])
def test_named_repeated_body(clients: ClientsBunch, response: requests.Response, rids: list[str]) -> None:
    """A projected list stays an array even when ProtoJSON would omit the empty field."""
    clients.markings.ArchiveMarkings(markings_pb2.ArchiveMarkingsRequest(marking_rids=rids))
    assert json.loads(response.request.body) == rids


@pytest.mark.parametrize("rid", ["", ".", ".."])
def test_invalid_path_is_never_sent(clients: ClientsBunch, response: requests.Response, rid: str) -> None:
    """Missing and normalized-away path segments must never target a different resource."""
    with pytest.raises(TranscodeError, match="drive_rid"):
        clients.drive_files.ListFiles(files_pb2.ListFilesRequest(drive_rid=rid))
    assert response.request is None


def test_nested_query_requires_a_safe_route(clients: ClientsBunch, response: requests.Response) -> None:
    """Older gateways ignore dotted queries, so only a body binding can safely scope the listing."""
    listing = clients.drive_files.ListFiles
    request = files_pb2.ListFilesRequest(drive_rid="drive", parent_path=file_store_pb2.LogicalPath(path="logs"))
    with pytest.raises(TranscodeError, match="parentPath.path.*supports_nested_query_params"):
        listing(request)
    assert response.request is None

    listing._rules.append(http_pb2.HttpRule(get="/files/{path=**}"))
    listing._rules.append(http_pb2.HttpRule(get="/files/{missing}"))
    listing._rules.append(http_pb2.HttpRule(post="/list", body="*"))
    listing(request)
    assert response.request.url == f"{_URL}/list"
    assert json.loads(response.request.body) == {"driveRid": "drive", "parentPath": {"path": "logs"}}


def test_unsupported_route_fails_only_when_called(clients: ClientsBunch, response: requests.Response) -> None:
    """An unannotated method leaves other methods on the same client usable."""
    channel = clients.drive_files.ListFiles._channel
    ingest = internal_ingest_service_pb2_grpc.InternalIngestServiceStub(channel)
    with pytest.raises(TranscodeError, match="IngestInternal.*no google.api.http"):
        ingest.IngestInternal(internal_ingest_service_pb2.IngestInternalRequest())
    stream = channel.stream_stream("/example.Service/Stream")
    with pytest.raises(TranscodeError, match="bidirectional"):
        stream(iter(()))
    assert response.request is None
    clients.drive_files.ListFiles(files_pb2.ListFilesRequest(drive_rid="drive", include_removed=True))
    assert response.request.url == f"{_URL}/file-store/v1/drives/drive/files?includeRemoved=true"


@pytest.mark.parametrize(
    "rule,reason",
    [
        (http_pb2.HttpRule(get="/drives/{drive_rid}/files"), "parentPath"),
        (http_pb2.HttpRule(post="/files/{parent_path}", body="*"), "parent_path"),
        (http_pb2.HttpRule(post="/files/{drive_rid.value}", body="*"), "drive_rid.value"),
        (http_pb2.HttpRule(post="/files/{missing}", body="*"), "missing"),
        (http_pb2.HttpRule(post="/files/{drive_rid", body="*"), "template"),
        (http_pb2.HttpRule(post="/files", body="parent_path"), "driveRid"),
        (http_pb2.HttpRule(get="/files", response_body="entries"), "single message"),
    ],
)
def test_lossy_bindings(
    clients: ClientsBunch, response: requests.Response, rule: http_pb2.HttpRule, reason: str
) -> None:
    """Reject malformed paths and bindings that lose request fields or pagination metadata."""
    listing = clients.drive_files.ListFiles
    listing._rules = [rule]
    with pytest.raises(TranscodeError, match=reason):
        listing(files_pb2.ListFilesRequest(drive_rid="drive", parent_path=file_store_pb2.LogicalPath()))
    assert response.request is None


@pytest.mark.parametrize("status,body,present", [(204, b"", False), (200, b"{}", True), (200, b'{"future":1}', True)])
def test_projected_presence(
    clients: ClientsBunch, response: requests.Response, status: int, body: bytes, present: bool
) -> None:
    """Only a 204 leaves a projected message absent."""
    response.status_code = status
    response.raw = io.BytesIO(body)
    result = clients.markings.GetMarking(markings_pb2.GetMarkingRequest(rid="a"))
    assert result.HasField("marking") is present


@pytest.mark.parametrize("body", [b"", b"[]", b"<html>blocked</html>", b'{"rid":"a","rid":"b"}'])
def test_invalid_response(clients: ClientsBunch, response: requests.Response, body: bytes) -> None:
    """Reject empty, non-object and ambiguous responses instead of silently returning an empty message."""
    response.raw = io.BytesIO(body)
    with pytest.raises(TranscodeError, match="GetMarking.*HTTP 200"):
        clients.markings.GetMarking(markings_pb2.GetMarkingRequest(rid="a"))


@pytest.mark.parametrize(
    "status,body,expected",
    [
        (308, b"", TranscodeError),
        (413, b"", TranscodeError),
        (415, b"", TranscodeError),
        (429, b"", exceptions.NominalResourceExhaustedError),
        (503, b"", exceptions.NominalUnavailableError),
        (500, b"{}", exceptions.NominalUnknownError),
        (500, b'{"errorCode":"TIMEOUT"}', exceptions.NominalDeadlineExceededError),
        (409, b'{"errorCode":"CONFLICT"}', exceptions.NominalAlreadyExistsError),
        (
            409,
            b'{"errorCode":"CONFLICT","errorName":"NominalSkillsV1:SkillErrorVersionConflict"}',
            exceptions.NominalConflictError,
        ),
    ],
)
def test_gateway_errors(
    clients: ClientsBunch, response: requests.Response, status: int, body: bytes, expected: type[Exception]
) -> None:
    """Declared errors take precedence over gateway codes, then the HTTP status decides."""
    response.status_code = status
    response.raw = io.BytesIO(body)
    if status == 308:
        response.headers["Location"] = f"{_URL}/elsewhere"
    with pytest.raises(expected):
        clients.skills.UpdateSkill(skills_pb2.UpdateSkillRequest(skill=skills_pb2.Skill(skill_rid="skill")))


def test_route_error_omits_query_parameters(
    clients: ClientsBunch, response: requests.Response, caplog: pytest.LogCaptureFixture
) -> None:
    """A proxy 404 must not disclose the page token in diagnostics."""
    response.status_code = 404
    response.headers["Content-Type"] = "text/html"
    with pytest.raises(TranscodeError, match="route-level 404") as error:
        clients.drive_files.ListFiles(files_pb2.ListFilesRequest(drive_rid="drive", page_token="private-token"))
    assert "private-token" not in caplog.text + str(error.value)


def test_upload_binding_checked_before_reading(clients: ClientsBunch, response: requests.Response) -> None:
    """An unsupported upload route leaves the caller's iterator untouched."""
    upload = clients.upload.UploadFile
    upload.__self__._rules = [http_pb2.HttpRule(post="/upload/{id}", body="*")]
    messages = iter([uploads_pb2.UploadFileRequest(data=b"first")])
    with pytest.raises(TranscodeError, match="UploadFile.*NDJSON"):
        upload(messages)
    assert next(messages).data == b"first"
    assert response.request is None


def test_upload_ndjson(clients: ClientsBunch, response: requests.Response) -> None:
    """Uploads send one ProtoJSON line per message, with base64 data and a string size."""
    metadata = uploads_pb2.UploadFileMetadata(file_name="a.csv", size_bytes=3)
    clients.upload.UploadFile(
        iter([uploads_pb2.UploadFileRequest(metadata=metadata), uploads_pb2.UploadFileRequest(data=b"a,b")])
    )
    assert response.request.headers["content-type"] == "application/x-ndjson"
    assert [json.loads(line) for line in response.request.body.splitlines()] == [
        {"metadata": {"fileName": "a.csv", "sizeBytes": "3"}},
        {"data": "YSxi"},
    ]


def test_export_stream(clients: ClientsBunch, response: requests.Response) -> None:
    """An unprojected export stream delivers each JSON message as a decoded chunk."""
    response.raw = io.BytesIO(b'{"data":"AAE="}\n{"data":"AgM="}\n')
    chunks = clients.grpc_dataexport.StreamExport(data_exports_pb2.StreamExportRequest())
    assert [chunk.data for chunk in chunks] == [b"\x00\x01", b"\x02\x03"]


def test_sql_requires_a_byte_stream(clients: ClientsBunch, response: requests.Response) -> None:
    """A missing payload projection would silently turn the SQL stream into JSON lines."""
    clients.sql.Query.__self__._rules = [http_pb2.HttpRule(post="/query", body="*")]
    with pytest.raises(TranscodeError, match="Query.*raw byte stream"):
        clients.sql.Query(sql_pb2.SqlServiceQueryRequest(query="SELECT 1"))
    assert response.request is None


def test_sql_stream(clients: ClientsBunch, response: requests.Response) -> None:
    """Only the first chunk carries the query ID, and cancellation releases a partially read response."""
    response.headers["x-nominal-query-id"] = "q-1"
    response.raw = io.BytesIO(b"x" * (3 * 1024 * 1024))
    call = clients.sql.Query(sql_pb2.SqlServiceQueryRequest(query="SELECT 1"))
    assert next(call).query_id == "q-1"
    assert next(call).query_id == ""
    assert not response.raw.closed
    assert call.cancel()
    assert response.raw.closed
    assert not call.cancel()


def test_attachment_stream(clients: ClientsBunch, response: requests.Response) -> None:
    """An HttpBody download preserves the content type and bytes."""
    response.headers["content-type"] = "text/csv"
    response.raw = io.BytesIO(b"a,b\n1,2\n")
    chunks = list(
        clients.attachment.GetAttachmentContent(attachments_pb2.GetAttachmentContentRequest(attachment_rid="a"))
    )
    assert chunks[0].content_type == "text/csv"
    assert b"".join(chunk.data for chunk in chunks) == b"a,b\n1,2\n"


@pytest.mark.parametrize("status", [200, 400])
def test_stream_timeout(clients: ClientsBunch, response: requests.Response, status: int) -> None:
    """Timeouts reading either the payload or the gateway error close the response."""
    response.status_code = status
    raw = MagicMock()
    raw.stream.side_effect = ReadTimeoutError(None, "/", "read timed out")
    response.raw = raw
    with pytest.raises(exceptions.NominalDeadlineExceededError):
        next(clients.sql.Query(sql_pb2.SqlServiceQueryRequest(query="SELECT 1")))
    raw.close.assert_called_once()
