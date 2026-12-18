from __future__ import annotations

from dataclasses import fields
from typing import cast
from unittest.mock import MagicMock, patch

import pytest
from conjure_python_client import ServiceConfiguration

from nominal.config import ConfigProfile, NominalConfig
from nominal.core._clientsbunch import (
    ON_BEHALF_OF_USER_RID_HEADER,
    ClientsBunch,
    api_base_url_to_app_base_url,
)
from nominal.core.client import NominalClient
from nominal.exceptions import NominalConfigError
from nominal.experimental import as_user
from nominal.protos.asset.v2 import asset_pb2_grpc
from nominal.protos.attachments.v2 import attachments_pb2_grpc
from nominal.protos.authentication.users.v1 import users_pb2_grpc
from nominal.protos.authorization.apikeys.v1 import api_keys_pb2_grpc
from nominal.protos.authorization.roles.v1 import roles_pb2_grpc
from nominal.protos.channelmetadata.v1 import channel_metadata_pb2_grpc
from nominal.protos.comments.v1 import comments_pb2_grpc
from nominal.protos.datareview.v2 import data_review_pb2_grpc
from nominal.protos.event.v2 import event_pb2_grpc
from nominal.protos.ingest.v2 import containerized_extractor_pb2_grpc
from nominal.protos.ingestjobs.v1 import ingest_jobs_pb2_grpc
from nominal.protos.registry.v2 import registry_pb2_grpc
from nominal.protos.run.v1 import run_service_pb2_grpc
from nominal.protos.sandbox.v1 import sandbox_workspace_pb2_grpc
from nominal.protos.secrets.v1 import secrets_pb2_grpc
from nominal.protos.seriesmetadata.v1 import series_metadata_pb2_grpc
from nominal.protos.spatial.v2 import spatial_pb2_grpc
from nominal.protos.sql.v1 import sql_pb2_grpc
from nominal.protos.units.v1 import units_pb2_grpc
from nominal.protos.uploads.v1 import uploads_pb2_grpc
from nominal.protos.workspaces.v1 import workspaces_pb2, workspaces_pb2_grpc


@pytest.mark.parametrize(
    ("base_url", "message"),
    [
        ("http://localhost:20000/api", "Hostnames are not resolved"),
        ("http://10.0.0.1/api", "https://"),
        ("https://user:password@api.example.com/api", "must not contain user information"),
        ("https://api.example.com:invalid/api", "hostname and port"),
    ],
)
def test_client_rejects_invalid_url_before_building_transports(base_url: str, message: str) -> None:
    with (
        patch("nominal.core._clientsbunch.create_grpc_channel") as grpc_channel,
        patch("nominal.core._clientsbunch.create_conjure_client_factory") as conjure_factory,
        pytest.raises(NominalConfigError, match=message),
    ):
        NominalClient.from_token("token", base_url=base_url)
    grpc_channel.assert_not_called()
    conjure_factory.assert_not_called()


def test_client_allows_http_to_lan_host_when_insecure_http_is_allowed() -> None:
    """The opt-in lets the client use an HTTP base URL on a LAN host."""
    client = NominalClient.from_token("token", base_url="http://10.0.0.1:20000/api", allow_insecure_http=True)
    assert client._clients.api_base_url == "http://10.0.0.1:20000/api"


@pytest.mark.parametrize("base_url", ["http://10.0.0.1:20000/api", "HTTP://10.0.0.1:20000/api"])
def test_impersonated_client_keeps_insecure_http_allowance(base_url: str) -> None:
    """as_user carries the source client's opt-in rather than inferring it from the URL."""
    client = NominalClient.from_token("token", base_url=base_url, allow_insecure_http=True)
    assert as_user(client, "user-rid")._clients.api_base_url == base_url


def test_client_from_profile_uses_profile_insecure_http_allowance(monkeypatch: pytest.MonkeyPatch) -> None:
    """A profile that sets allow_insecure_http lets from_profile use its LAN HTTP base URL."""
    profile = ConfigProfile(base_url="http://10.0.0.1:20000/api", token="token", allow_insecure_http=True)
    config = NominalConfig(version=2, profiles={"desktop": profile})
    monkeypatch.setattr(NominalConfig, "from_yaml", classmethod(lambda cls: config))

    client = NominalClient.from_profile("desktop")

    assert client._clients._allow_insecure_http


def _make_clients_bunch(*, workspace_rid: str | None) -> ClientsBunch:
    workspace = MagicMock()
    services = {
        field.name: MagicMock(name=field.name)
        for field in fields(ClientsBunch)
        if field.init
        and field.name
        not in {
            "auth_header",
            "workspace_rid",
            "app_base_url",
            "header_provider",
            "_api_base_url",
            "_user_agent",
            "_token",
            "_service_config",
            "_allow_insecure_http",
            "workspace",
        }
    }
    return ClientsBunch(
        auth_header="Bearer token",
        workspace_rid=workspace_rid,
        app_base_url="https://app.nominal.test",
        header_provider=None,
        _api_base_url="https://api.nominal.test",
        _user_agent="test-agent",
        _token="token",
        _service_config=ServiceConfiguration(uris=["https://api.nominal.test"]),
        _allow_insecure_http=False,
        workspace=workspace,
        **services,
    )


def _ws(rid: str) -> workspaces_pb2.Workspace:
    # `id` is the workspace's name (chosen at creation), unrelated to the rid; the tests only read `.rid`.
    return workspaces_pb2.Workspace(rid=rid, id="test-workspace", org="test-org")


class _FakeSession:
    def __init__(self, headers: dict[str, str] | None = None) -> None:
        self.headers = {"User-Agent": "test-agent", **(headers or {})}


class _FakeCatalogService:
    def __init__(self, headers: dict[str, str] | None = None) -> None:
        self._requests_session = _FakeSession(headers)


class _FakeService:
    def __init__(self, headers: dict[str, str] | None = None) -> None:
        self._requests_session = _FakeSession(headers)


def _fake_create_conjure_client_factory(
    *,
    user_agent,
    service_config,
    return_none_for_unknown_union_types=False,
    header_provider=None,
):
    del user_agent, service_config, return_none_for_unknown_union_types
    headers = header_provider.headers() if header_provider is not None else None

    def factory(service_class):
        if service_class.__name__ == "CatalogService":
            return _FakeCatalogService(headers)
        return _FakeService(headers)

    return factory


def test_api_app_url_conversion():
    c = api_base_url_to_app_base_url
    assert c("https://api.gov.nominal.io/api") == "https://app.gov.nominal.io"
    assert c("https://api-staging.gov.nominal.io/api") == "https://app-staging.gov.nominal.io"
    assert c("https://api.nominal.test") == "https://app.nominal.test"
    assert c("https://api-customer.eu.nominal.io/api") == "https://app-customer.eu.nominal.io"
    assert c("https://api-customer.gov.nominal.io/api") == "https://app-customer.gov.nominal.io"
    assert c("https://api.nominal.gov.deployment.customer.com/api") == "https://app.nominal.gov.deployment.customer.com"
    assert c("https://api.nominal.customer.internal/api") == "https://app.nominal.customer.internal"
    assert c("https://unknown") == ""


def test_resolve_default_workspace_rid_returns_configured_workspace_rid_via_cached_workspace_lookup():
    """Pinned clients should resolve and cache their configured workspace before returning its RID."""
    configured = "ri.workspace.main.workspace.configured"
    clients = _make_clients_bunch(workspace_rid=configured)
    workspace_stub = cast(MagicMock, clients.workspace)
    workspace_stub.GetWorkspace.return_value = workspaces_pb2.GetWorkspaceResponse(workspace=_ws(configured))

    assert clients.resolve_default_workspace_rid() == configured
    assert clients.resolve_default_workspace_rid() == configured  # cached

    assert workspace_stub.GetWorkspace.call_count == 1
    request = workspace_stub.GetWorkspace.call_args.args[0]
    assert request.workspace_rid == configured
    workspace_stub.GetDefaultWorkspace.assert_not_called()


def test_resolve_default_workspace_rid_uses_workspace_service_once_and_caches_result():
    """An unconfigured client should resolve through the workspace service and cache the RID."""
    clients = _make_clients_bunch(workspace_rid=None)
    workspace_stub = cast(MagicMock, clients.workspace)
    default_rid = "ri.workspace.main.workspace.default"
    workspace_stub.GetDefaultWorkspace.return_value = workspaces_pb2.GetDefaultWorkspaceResponse(
        workspace=_ws(default_rid)
    )

    assert clients.resolve_default_workspace_rid() == default_rid
    assert clients.resolve_default_workspace_rid() == default_rid  # cached

    assert workspace_stub.GetDefaultWorkspace.call_count == 1
    workspace_stub.GetWorkspace.assert_not_called()


def test_resolve_default_workspace_rid_raises_when_workspace_service_cannot_resolve_default():
    """Missing service-side defaults should raise the same config error the client surfaces."""
    clients = _make_clients_bunch(workspace_rid=None)
    workspace_stub = cast(MagicMock, clients.workspace)
    workspace_stub.GetDefaultWorkspace.return_value = workspaces_pb2.GetDefaultWorkspaceResponse()  # no workspace set

    with pytest.raises(NominalConfigError, match="Could not retrieve default workspace"):
        clients.resolve_default_workspace_rid()


def test_resolve_workspace_none_returns_configured_workspace_via_get_workspace_once():
    """Resolving the default workspace on a pinned client should fetch and cache that workspace object."""
    configured = "ri.workspace.main.workspace.configured"
    clients = _make_clients_bunch(workspace_rid=configured)
    workspace_stub = cast(MagicMock, clients.workspace)
    ws = _ws(configured)
    workspace_stub.GetWorkspace.return_value = workspaces_pb2.GetWorkspaceResponse(workspace=ws)

    result1 = clients.resolve_workspace()
    result2 = clients.resolve_workspace()

    assert result1.rid == configured
    assert result2.rid == configured
    assert workspace_stub.GetWorkspace.call_count == 1
    request = workspace_stub.GetWorkspace.call_args.args[0]
    assert request.workspace_rid == configured
    workspace_stub.GetDefaultWorkspace.assert_not_called()


def test_resolve_workspace_none_uses_default_workspace_endpoint_and_caches_the_result():
    """Resolving the default workspace on an unpinned client should reuse the cached workspace object."""
    clients = _make_clients_bunch(workspace_rid=None)
    workspace_stub = cast(MagicMock, clients.workspace)
    default_rid = "ri.workspace.main.workspace.default"
    ws = _ws(default_rid)
    workspace_stub.GetDefaultWorkspace.return_value = workspaces_pb2.GetDefaultWorkspaceResponse(workspace=ws)

    result1 = clients.resolve_workspace()
    result2 = clients.resolve_workspace()

    assert result1.rid == default_rid
    assert result2.rid == default_rid
    assert workspace_stub.GetDefaultWorkspace.call_count == 1
    workspace_stub.GetWorkspace.assert_not_called()


def test_resolve_default_workspace_rid_and_resolve_workspace_share_the_same_lazy_default():
    """RID and workspace-object resolution should share the same lazily initialized default workspace."""
    clients = _make_clients_bunch(workspace_rid=None)
    workspace_stub = cast(MagicMock, clients.workspace)
    default_rid = "ri.workspace.main.workspace.default"
    ws = _ws(default_rid)
    workspace_stub.GetDefaultWorkspace.return_value = workspaces_pb2.GetDefaultWorkspaceResponse(workspace=ws)

    assert clients.resolve_default_workspace_rid() == default_rid
    result = clients.resolve_workspace()
    assert result.rid == default_rid

    assert workspace_stub.GetDefaultWorkspace.call_count == 1
    workspace_stub.GetWorkspace.assert_not_called()


def test_resolve_workspace_reuses_the_cached_default_workspace_object():
    """Explicit resolution of the cached default workspace RID should avoid a second workspace fetch."""
    clients = _make_clients_bunch(workspace_rid=None)
    workspace_stub = cast(MagicMock, clients.workspace)
    default_rid = "ri.workspace.main.workspace.default"
    ws = _ws(default_rid)
    workspace_stub.GetDefaultWorkspace.return_value = workspaces_pb2.GetDefaultWorkspaceResponse(workspace=ws)

    assert clients.resolve_default_workspace_rid() == default_rid
    result = clients.resolve_workspace(default_rid)
    assert result.rid == default_rid

    assert workspace_stub.GetDefaultWorkspace.call_count == 1
    workspace_stub.GetWorkspace.assert_not_called()


def test_resolve_workspace_reuses_the_cached_configured_default_workspace_object():
    """Pinned clients should also reuse their cached default workspace for later explicit RID lookups."""
    configured = "ri.workspace.main.workspace.configured"
    clients = _make_clients_bunch(workspace_rid=configured)
    workspace_stub = cast(MagicMock, clients.workspace)
    ws = _ws(configured)
    workspace_stub.GetWorkspace.return_value = workspaces_pb2.GetWorkspaceResponse(workspace=ws)

    result1 = clients.resolve_workspace()
    result2 = clients.resolve_workspace(configured)

    assert result1.rid == configured
    assert result2.rid == configured
    assert workspace_stub.GetWorkspace.call_count == 1
    workspace_stub.GetDefaultWorkspace.assert_not_called()


def test_from_config_wires_grpc_services_through_one_shared_channel(monkeypatch):
    """from_config builds every gRPC service as a generated stub bound to a single shared channel."""
    monkeypatch.setattr("nominal.core._clientsbunch.create_conjure_client_factory", _fake_create_conjure_client_factory)
    channel = MagicMock(name="grpc-channel")
    create_grpc_channel = MagicMock(return_value=channel)
    monkeypatch.setattr("nominal.core._clientsbunch.create_grpc_channel", create_grpc_channel)

    clients = ClientsBunch.from_config(
        ServiceConfiguration(uris=["https://api.nominal.test"]),
        "https://api.nominal.test",
        "test-agent",
        "token",
        None,
    )

    assert isinstance(clients.channel_metadata, channel_metadata_pb2_grpc.ChannelMetadataServiceStub)
    assert isinstance(clients.run, run_service_pb2_grpc.RunServiceStub)
    assert isinstance(clients.units, units_pb2_grpc.UnitsServiceStub)
    assert isinstance(clients.upload, uploads_pb2_grpc.UploadServiceStub)
    assert isinstance(clients.comments, comments_pb2_grpc.CommentsServiceStub)
    assert isinstance(clients.workspace, workspaces_pb2_grpc.WorkspaceServiceStub)
    assert isinstance(clients.api_keys, api_keys_pb2_grpc.ApiKeyServiceStub)
    assert isinstance(clients.ingest_jobs, ingest_jobs_pb2_grpc.IngestJobServiceStub)
    assert isinstance(clients.roles, roles_pb2_grpc.RoleServiceStub)
    assert isinstance(
        clients.containerized_extractor, containerized_extractor_pb2_grpc.ContainerizedExtractorServiceStub
    )
    assert isinstance(clients.assets, asset_pb2_grpc.AssetServiceStub)
    assert isinstance(clients.attachment, attachments_pb2_grpc.AttachmentServiceStub)
    assert isinstance(clients.datareview, data_review_pb2_grpc.DataReviewServiceStub)
    assert isinstance(clients.event, event_pb2_grpc.EventServiceStub)
    assert isinstance(clients.registry, registry_pb2_grpc.RegistryServiceStub)
    assert isinstance(clients.sandbox_workspace, sandbox_workspace_pb2_grpc.SandboxWorkspaceServiceStub)
    assert isinstance(clients.secrets, secrets_pb2_grpc.SecretServiceStub)
    assert isinstance(clients.series_metadata, series_metadata_pb2_grpc.SeriesMetadataServiceStub)
    assert isinstance(clients.spatial, spatial_pb2_grpc.SpatialServiceStub)
    assert isinstance(clients.sql, sql_pb2_grpc.SqlServiceStub)
    assert isinstance(clients.users, users_pb2_grpc.UserServiceStub)
    # Exactly one channel, built from the right transport params and shared by every gRPC stub.
    create_grpc_channel.assert_called_once()
    assert create_grpc_channel.call_args.kwargs["auth_header"] == "Bearer token"
    assert create_grpc_channel.call_args.kwargs["api_base_url"] == "https://api.nominal.test"
    assert create_grpc_channel.call_args.kwargs["header_provider"] is None
    no_retry = create_grpc_channel.call_args.kwargs["no_retry_methods"]
    assert ("nominal.run.v1.RunService", "CreateRun") in no_retry
    assert ("nominal.exportjobs.v1.ExportJobService", "CreateExportJob") in no_retry


def test_experimental_as_user_returns_derived_nominal_client(monkeypatch):
    """as_user returns a new client that injects the on-behalf-of header on both the HTTP and gRPC paths."""
    monkeypatch.setattr("nominal.core._clientsbunch.create_conjure_client_factory", _fake_create_conjure_client_factory)
    create_grpc_channel = MagicMock(return_value=MagicMock(name="grpc-channel"))
    monkeypatch.setattr("nominal.core._clientsbunch.create_grpc_channel", create_grpc_channel)

    client = NominalClient(
        _clients=ClientsBunch.from_config(
            ServiceConfiguration(uris=["https://api.nominal.test"]),
            "https://api.nominal.test",
            "test-agent",
            "token",
            None,
        )
    )

    impersonated = as_user(client, "ri.authn.dev.user.target")

    assert isinstance(impersonated, NominalClient)
    assert impersonated is not client
    assert ON_BEHALF_OF_USER_RID_HEADER not in client._clients.catalog._requests_session.headers
    assert impersonated._clients.catalog._requests_session.headers[ON_BEHALF_OF_USER_RID_HEADER] == (
        "ri.authn.dev.user.target"
    )
    # The impersonation header_provider must also reach the gRPC channel; the most
    # recent channel build is the impersonated client's.
    header_provider = create_grpc_channel.call_args.kwargs["header_provider"]
    assert header_provider is not None
    assert header_provider.headers()[ON_BEHALF_OF_USER_RID_HEADER] == "ri.authn.dev.user.target"


def test_clients_bunch_exposes_ingest_jobs_service():
    """ClientsBunch declares an `ingest_jobs` field so resources can reach the job-query API."""
    names = {field.name for field in fields(ClientsBunch)}
    assert "ingest_jobs" in names
