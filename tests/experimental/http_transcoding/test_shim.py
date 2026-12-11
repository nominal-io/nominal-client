"""Unit tests for the with_http_shim client transform."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterator
from unittest.mock import MagicMock

import pytest
import requests
from google.api import annotations_pb2  # type: ignore[import-untyped]

from nominal.core._clientsbunch import ON_BEHALF_OF_USER_RID_HEADER, ClientsBunch
from nominal.core._utils.networking import SslBypassRequestsAdapter
from nominal.core.client import NominalClient
from nominal.experimental import as_user
from nominal.experimental.http_transcoding import with_http_shim
from nominal.experimental.http_transcoding._transcode import _PATH_SEGMENT, _HttpRpc
from nominal.protos.file_store.v1 import file_store_pb2, files_pb2
from nominal.protos.workspaces.v1 import workspaces_pb2

_BASE_URL = "https://api.example.test/api"
_USER_RID = "ri.authn.test.user.1"


@pytest.fixture
def offline_client() -> NominalClient:
    """A client built without any network I/O (channels connect lazily)."""
    return NominalClient.from_token("test-token", _BASE_URL)


def _http_rpcs(clients: ClientsBunch) -> Iterator[_HttpRpc]:
    """Every unary RPC of the clients' gRPC services that is bound to the HTTP channel."""
    for field in dataclasses.fields(clients):
        service = getattr(clients, field.name)
        for call in getattr(service, "__dict__", {}).values():
            if isinstance(call, _HttpRpc):
                yield call


def test_with_http_shim_binds_grpc_services_to_http_and_leaves_the_original_on_grpc(
    offline_client: NominalClient,
) -> None:
    """The copy's gRPC services call over HTTP, and the client it was made from still calls over gRPC."""
    shimmed = with_http_shim(offline_client)
    assert isinstance(shimmed._clients.workspace.GetWorkspace, _HttpRpc)
    assert isinstance(shimmed._clients.skills.GetSkill, _HttpRpc)
    assert not isinstance(offline_client._clients.workspace.GetWorkspace, _HttpRpc)
    assert type(shimmed._clients.catalog) is type(offline_client._clients.catalog)


def test_nested_query_opt_in_survives_impersonation(
    offline_client: NominalClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rebuilding a shimmed client keeps its confirmed support for dotted query parameters."""
    client = as_user(with_http_shim(offline_client, supports_nested_query_params=True), _USER_RID)
    send = MagicMock(return_value=MagicMock(spec=requests.Response, status_code=200, text="{}"))
    monkeypatch.setattr(requests.Session, "request", send)
    client._clients.drive_files.ListFiles(
        files_pb2.ListFilesRequest(drive_rid="ri.drive.1", parent_path=file_store_pb2.LogicalPath(path="logs"))
    )
    assert send.call_args.kwargs["params"] == [("parentPath.path", "logs")]


def test_with_http_shim_does_not_retry_the_clients_no_retry_methods(offline_client: NominalClient) -> None:
    """An RPC the gRPC channel never retries gets no HTTP retries either; its neighbors keep the policy."""
    skills = with_http_shim(offline_client)._clients.skills
    assert skills.UpdateSkill._session.get_adapter(_BASE_URL).max_retries.total == 0
    assert skills.GetSkill._session.get_adapter(_BASE_URL).max_retries.total > 0


@pytest.mark.parametrize(
    "impersonate_over_http",
    [
        pytest.param(lambda client: with_http_shim(as_user(client, _USER_RID)), id="shim-last"),
        pytest.param(lambda client: as_user(with_http_shim(client), _USER_RID), id="shim-first"),
    ],
)
def test_http_shim_and_impersonation_compose_in_either_order(
    offline_client: NominalClient,
    monkeypatch: pytest.MonkeyPatch,
    impersonate_over_http: Callable[[NominalClient], NominalClient],
) -> None:
    """A client that is both shimmed and impersonating sends the on-behalf-of header over HTTP."""
    sent: list[requests.PreparedRequest] = []

    def send(adapter: object, request: requests.PreparedRequest, **kwargs: object) -> requests.Response:
        sent.append(request)
        response = requests.Response()
        response.status_code = 200
        response._content = b"{}"
        response.request = request
        return response

    monkeypatch.setattr(SslBypassRequestsAdapter, "send", send)
    client = impersonate_over_http(offline_client)

    client._clients.workspace.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())

    assert sent[0].headers[ON_BEHALF_OF_USER_RID_HEADER] == _USER_RID


def test_every_request_field_of_a_bound_rpc_has_an_http_form(offline_client: NominalClient) -> None:
    """No unary RPC the client binds has a request field its primary route can never carry.

    That is a field outside the path and body of a named-body route, or a map or repeated message outside
    the path of a route without a body.
    """
    uncarried = set()
    for call in _http_rpcs(with_http_shim(offline_client)._clients):
        method = call._method_desc
        rule = method.GetOptions().Extensions[annotations_pb2.http]
        if rule.body == "*":
            continue
        template = getattr(rule, rule.WhichOneof("pattern"))
        carried = {match.group(1).split(".")[0] for match in _PATH_SEGMENT.finditer(template)} | {rule.body}
        uncarried |= {
            (method.full_name, request_field.name)
            for request_field in method.input_type.fields
            if request_field.name not in carried
            and (rule.body or (request_field.message_type is not None and request_field.is_repeated))
        }
    assert uncarried == set()
