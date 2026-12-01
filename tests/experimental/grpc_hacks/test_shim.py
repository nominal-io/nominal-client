"""Unit tests for the with_http_shim client transform and gRPC-stub discovery."""

from __future__ import annotations

import dataclasses

import pytest
import requests
from google.api import annotations_pb2  # type: ignore[import-untyped]

from nominal.core._clientsbunch import ON_BEHALF_OF_USER_RID_HEADER
from nominal.core._utils.networking import SslBypassRequestsAdapter
from nominal.core.client import NominalClient
from nominal.experimental import as_user
from nominal.experimental.grpc_hacks import _is_grpc_stub, with_http_shim
from nominal.experimental.grpc_hacks._transcode import _PATH_SEGMENT, _HttpUnaryUnary
from nominal.protos.workspaces.v1 import workspaces_pb2

_BASE_URL = "https://api.example.test/api"

# gRPC-backed services the shim should rebind, and conjure/HTTP services it must leave alone. `upload`
# and `sql` carry streaming RPCs, and `skills` binds a nested path field.
_GRPC_SERVICES = ("workspace", "run", "registry", "containerized_extractor", "upload", "sql", "skills")
_CONJURE_SERVICES = ("ingest", "catalog")

# Request fields no HTTP route carries: a message outside the path and body. Setting one raises
# TranscodeError, so callers of these RPCs must avoid them until the backend route changes.
# An API upgrade that changes this set either adds a field to refuse or retires a caller-side workaround.
_FIELDS_WITHOUT_AN_HTTP_BINDING = {
    ("nominal.file_store.v1.FilesService.ListFiles", "parent_path"),
    ("nominal.file_store.v1.FilesService.GetDownloadUrl", "source_ref"),
}


@pytest.fixture
def offline_client() -> NominalClient:
    """A client built without any network I/O (channels connect lazily)."""
    return NominalClient.from_token("test-token", _BASE_URL)


def test_is_grpc_stub_distinguishes_grpc_from_conjure(offline_client: NominalClient) -> None:
    """_is_grpc_stub recognizes generated gRPC stubs and rejects conjure clients and plain values."""
    assert _is_grpc_stub(offline_client._clients.workspace) is True
    assert _is_grpc_stub(offline_client._clients.catalog) is False
    assert _is_grpc_stub("not a stub") is False


def test_with_http_shim_rebinds_every_grpc_service_and_leaves_conjure_untouched(offline_client: NominalClient) -> None:
    """with_http_shim rebinds all gRPC services while leaving conjure services as-is."""
    shimmed = with_http_shim(offline_client)
    for name in _GRPC_SERVICES:
        assert getattr(shimmed._clients, name) is not getattr(offline_client._clients, name)
    for name in _CONJURE_SERVICES:
        assert getattr(shimmed._clients, name) is getattr(offline_client._clients, name)


def test_with_http_shim_does_not_retry_the_clients_no_retry_methods(offline_client: NominalClient) -> None:
    """An RPC the gRPC channel never retries gets no HTTP retries either; its neighbors keep the policy."""
    skills = with_http_shim(offline_client)._clients.skills
    assert skills.UpdateSkill._session.get_adapter(_BASE_URL).max_retries.total == 0
    assert skills.GetSkill._session.get_adapter(_BASE_URL).max_retries.total > 0


def test_with_http_shim_sends_the_impersonation_header(
    offline_client: NominalClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shim applied over as_user sends the on-behalf-of header with its HTTP requests."""
    sent: list[requests.PreparedRequest] = []

    def send(adapter: object, request: requests.PreparedRequest, **kwargs: object) -> requests.Response:
        sent.append(request)
        response = requests.Response()
        response.status_code = 200
        response._content = b"{}"
        response.request = request
        return response

    monkeypatch.setattr(SslBypassRequestsAdapter, "send", send)
    shimmed = with_http_shim(as_user(offline_client, "ri.authn.test.user.1"))

    shimmed._clients.workspace.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())

    assert sent[0].headers[ON_BEHALF_OF_USER_RID_HEADER] == "ri.authn.test.user.1"


def test_only_known_request_fields_lack_an_http_binding(offline_client: NominalClient) -> None:
    """Across every unary RPC the client binds, only the known fields cannot travel over HTTP."""
    shimmed = with_http_shim(offline_client)._clients
    stubs = [stub for field in dataclasses.fields(shimmed) if _is_grpc_stub(stub := getattr(shimmed, field.name))]
    unbound = set()
    for stub in stubs:
        for call in vars(stub).values():
            if not isinstance(call, _HttpUnaryUnary):
                continue
            method = call._method_desc
            rule = method.GetOptions().Extensions[annotations_pb2.http]
            if rule.body == "*":
                continue
            template = getattr(rule, rule.WhichOneof("pattern"))
            carried = {match.group(1).split(".")[0] for match in _PATH_SEGMENT.finditer(template)} | {rule.body}
            unbound |= {
                (method.full_name, request_field.name)
                for request_field in method.input_type.fields
                if request_field.message_type is not None and request_field.name not in carried
            }
    assert unbound == _FIELDS_WITHOUT_AN_HTTP_BINDING
