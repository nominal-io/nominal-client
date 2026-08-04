from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Protocol, Self, TypeVar

from conjure_python_client import Service, ServiceConfiguration
from nominal_api import (
    ingest_api,
    scout,
    scout_catalog,
    scout_checklistexecution_api,
    scout_checks_api,
    scout_dataexport_api,
    scout_datasource,
    scout_video,
    storage_writer_api,
)

from nominal._utils.dataclass_tools import LazyField
from nominal.core._utils.grpc_tools import GrpcChannelFactory, GRPCStub, create_grpc_channel, translate_grpc_errors
from nominal.core._utils.networking import (
    HeaderProvider,
    create_conjure_client_factory,
    validate_api_base_url,
)
from nominal.exceptions import NominalConfigError
from nominal.protos.asset.v2 import asset_pb2_grpc
from nominal.protos.attachments.v2 import attachments_pb2_grpc
from nominal.protos.authentication.users.v1 import users_pb2_grpc
from nominal.protos.authorization.apikeys.v1 import api_keys_pb2_grpc
from nominal.protos.authorization.markings.v1 import markings_pb2_grpc
from nominal.protos.authorization.roles.v1 import roles_pb2_grpc
from nominal.protos.channelmetadata.v1 import channel_metadata_pb2_grpc
from nominal.protos.comments.v1 import comments_pb2_grpc
from nominal.protos.compute.v1 import compute_pb2_grpc
from nominal.protos.datareview.v2 import data_review_pb2_grpc
from nominal.protos.datasets.v1 import dataset_files_pb2_grpc, datasets_pb2_grpc
from nominal.protos.event.v2 import event_pb2_grpc
from nominal.protos.exportjobs.v1 import export_jobs_pb2_grpc
from nominal.protos.file_store.v1 import drives_pb2_grpc, files_pb2_grpc
from nominal.protos.ingest.v2 import containerized_extractor_pb2_grpc, ingest_service_pb2_grpc
from nominal.protos.ingestjobs.v1 import ingest_jobs_pb2_grpc
from nominal.protos.integrations.v1 import integrations_pb2_grpc
from nominal.protos.nova.v1 import app_pb2_grpc, app_version_pb2_grpc
from nominal.protos.registry.v2 import registry_pb2_grpc
from nominal.protos.run.v1 import run_service_pb2_grpc
from nominal.protos.sandbox.v1 import sandbox_workspace_pb2_grpc
from nominal.protos.secrets.v1 import secrets_pb2_grpc
from nominal.protos.seriesmetadata.v1 import series_metadata_pb2_grpc
from nominal.protos.skills.v1 import skills_pb2_grpc
from nominal.protos.spatial.v2 import spatial_pb2_grpc
from nominal.protos.sql.v1 import sql_pb2_grpc
from nominal.protos.storage.v1 import dataset_retention_pb2_grpc
from nominal.protos.units.v1 import units_pb2_grpc
from nominal.protos.uploads.v1 import uploads_pb2_grpc
from nominal.protos.workspaces.v1 import workspaces_pb2, workspaces_pb2_grpc
from nominal.ts import IntegralNanosecondsUTC

ON_BEHALF_OF_USER_RID_HEADER = "X-Nominal-On-Behalf-Of-User"
TService = TypeVar("TService", bound=Service)
TStub = TypeVar("TStub")


@dataclass(frozen=True)
class RequestMetrics:
    largest_latency_before_request: float
    """
    delta between current time and oldest timestamp before request (seconds)
    """
    smallest_latency_before_request: float
    """
    delta between current time and newest timestamp before request (seconds)
    """
    request_rtt: float
    """
    delta between before and after request (seconds)
    """
    largest_latency_after_request: float
    """
    delta between current time and oldest timestamp after request (seconds)
    """
    smallest_latency_after_request: float
    """
    delta between current time and newest timestamp after request (seconds)
    """


class ProtoWriteService(Service):
    def write_nominal_batches(self, auth_header: str, data_source_rid: str, request: bytes) -> None:
        _headers = {
            "Accept": "application/json",
            "Content-Type": "application/x-protobuf",
            "Authorization": auth_header,
        }
        _path = f"/storage/writer/v1/nominal/{data_source_rid}"
        self._request("POST", self._uri + _path, params={}, headers=_headers, data=request)

    def write_nominal_batches_with_metrics(
        self,
        auth_header: str,
        data_source_rid: str,
        request: bytes,
        oldest_timestamp: IntegralNanosecondsUTC,
        newest_timestamp: IntegralNanosecondsUTC,
    ) -> RequestMetrics:
        _headers = {
            "Accept": "application/json",
            "Content-Type": "application/x-protobuf",
            "Authorization": auth_header,
        }
        _path = f"/storage/writer/v1/nominal/{data_source_rid}"
        before_req = time.time_ns()

        self._request("POST", self._uri + _path, params={}, headers=_headers, data=request)

        after_req = time.time_ns()

        return RequestMetrics(
            largest_latency_before_request=(before_req - oldest_timestamp) / 1e9,
            smallest_latency_before_request=(before_req - newest_timestamp) / 1e9,
            request_rtt=(after_req - before_req) / 1e9,
            largest_latency_after_request=(after_req - oldest_timestamp) / 1e9,
            smallest_latency_after_request=(after_req - newest_timestamp) / 1e9,
        )


class SqlService(Service):
    """Hand-written REST client for the SQL query endpoint (nominal.sql.v1.SqlService).

    No generated binding exists yet in nominal-api-protos; reachable as plain HTTPS+JSON despite
    the proto declaring Query as server-streaming (the gateway returns one concatenated body).
    Replace with generated bindings once nominal-api-protos ships this service.
    """

    def query(self, auth_header: str, workspace_rid: str, query: str, max_rows: int | None = None) -> bytes:
        _headers = {
            "Accept": "application/octet-stream",
            "Content-Type": "application/json",
            "Authorization": auth_header,
        }
        _json: dict[str, object] = {"query": query, "workspace_rid": workspace_rid}
        if max_rows is not None:
            _json["max_rows"] = max_rows
        _response = self._request("POST", self._uri + "/sql/v1/query", params={}, headers=_headers, json=_json)
        return _response.content

    def export(self, auth_header: str, workspace_rid: str, query: str) -> dict[str, object]:
        _headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": auth_header,
        }
        _json = {"query": query, "workspace_rid": workspace_rid}
        _response = self._request(
            "POST", self._uri + "/sql/v1/query/export", params={}, headers=_headers, json=_json
        )
        return _response.json()  # type: ignore[no-any-return]

    def get_sql_catalog(self, auth_header: str) -> dict[str, object]:
        _headers = {"Accept": "application/json", "Authorization": auth_header}
        _response = self._request("GET", self._uri + "/sql/v1/catalog", params={}, headers=_headers)
        return _response.json()  # type: ignore[no-any-return]


@dataclass(frozen=True)
class ClientsBunch:
    auth_header: str
    workspace_rid: str | None
    app_base_url: str
    header_provider: HeaderProvider | None
    _api_base_url: str = field(repr=False)
    _user_agent: str = field(repr=False)
    _token: str = field(repr=False)
    _service_config: ServiceConfiguration = field(repr=False)
    _grpc_channel_factory: GrpcChannelFactory = field(repr=False)

    _default_workspace: LazyField[workspaces_pb2.Workspace] = field(
        default_factory=LazyField,
        init=False,
        repr=False,
        compare=False,
    )

    # Conjure services
    catalog: scout_catalog.CatalogService
    checklist_execution: scout_checklistexecution_api.ChecklistExecutionService
    checklist: scout_checks_api.ChecklistService
    compute: compute_pb2_grpc.ComputeServiceStub
    export_jobs: export_jobs_pb2_grpc.ExportJobServiceStub
    dataexport: scout_dataexport_api.DataExportService
    datasource: scout_datasource.DataSourceService
    ingest: ingest_api.IngestService
    notebook: scout.NotebookService
    proto_write: ProtoWriteService
    series_metadata: series_metadata_pb2_grpc.SeriesMetadataServiceStub
    sql_rest: SqlService
    storage_writer: storage_writer_api.NominalChannelWriterService
    template: scout.TemplateService
    video_file: scout_video.VideoFileService
    video: scout_video.VideoService

    # GRPC services
    api_keys: api_keys_pb2_grpc.ApiKeyServiceStub
    upload: uploads_pb2_grpc.UploadServiceStub
    app_version: app_version_pb2_grpc.AppVersionServiceStub
    dataset_files: dataset_files_pb2_grpc.DatasetFileServiceStub
    ingest_jobs: ingest_jobs_pb2_grpc.IngestJobServiceStub
    assets: asset_pb2_grpc.AssetServiceStub
    attachment: attachments_pb2_grpc.AttachmentServiceStub
    channel_metadata: channel_metadata_pb2_grpc.ChannelMetadataServiceStub
    comments: comments_pb2_grpc.CommentsServiceStub
    containerized_extractor: containerized_extractor_pb2_grpc.ContainerizedExtractorServiceStub
    datareview: data_review_pb2_grpc.DataReviewServiceStub
    datasets: datasets_pb2_grpc.DatasetServiceStub
    dataset_retention: dataset_retention_pb2_grpc.DatasetRetentionServiceStub
    event: event_pb2_grpc.EventServiceStub
    drive_files: files_pb2_grpc.FilesServiceStub
    drives: drives_pb2_grpc.DrivesServiceStub
    ingest_v2: ingest_service_pb2_grpc.IngestServiceStub
    integrations: integrations_pb2_grpc.IntegrationsServiceStub
    markings: markings_pb2_grpc.MarkingServiceStub
    nova: app_pb2_grpc.NovaServiceStub
    registry: registry_pb2_grpc.RegistryServiceStub
    roles: roles_pb2_grpc.RoleServiceStub
    run: run_service_pb2_grpc.RunServiceStub
    sandbox_workspace: sandbox_workspace_pb2_grpc.SandboxWorkspaceServiceStub
    secrets: secrets_pb2_grpc.SecretServiceStub
    skills: skills_pb2_grpc.SkillsServiceStub
    spatial: spatial_pb2_grpc.SpatialServiceStub
    sql: sql_pb2_grpc.SqlServiceStub
    units: units_pb2_grpc.UnitsServiceStub
    users: users_pb2_grpc.UserServiceStub
    workspace: workspaces_pb2_grpc.WorkspaceServiceStub

    @property
    def trust_store_path(self) -> str | None:
        """Configured CA bundle for direct object-storage requests."""
        security = self._service_config.security
        return security.trust_store_path if security is not None else None

    @property
    def api_base_url(self) -> str:
        """Configured API endpoint for clients that manage their own transport."""
        return self._api_base_url

    def _get_workspace_by_rid(self, workspace_rid: str) -> workspaces_pb2.Workspace:
        """Fetch a single workspace by its RID via the gRPC workspace service.

        Centralizes the single call site for fetching a workspace by RID (the RPC plus gRPC error translation).
        """
        with translate_grpc_errors():
            return self.workspace.GetWorkspace(
                workspaces_pb2.GetWorkspaceRequest(workspace_rid=workspace_rid)
            ).workspace

    def _fetch_default_workspace(self) -> workspaces_pb2.Workspace:
        """Fetch the workspace object this client should treat as its default.

        Pinned clients resolve their configured workspace RID as the default. Unpinned clients fall back to the
        tenant-wide default workspace endpoint.
        """
        # User has explicitly configured a default workspace in the config profile -> retrieve that workspace
        if self.workspace_rid is not None:
            return self._get_workspace_by_rid(self.workspace_rid)

        # User has not explicitly configured a default workspace in the config profile -> get tenant-wide default
        with translate_grpc_errors():
            response = self.workspace.GetDefaultWorkspace(workspaces_pb2.GetDefaultWorkspaceRequest())
        if response.HasField("workspace"):
            return response.workspace

        raise NominalConfigError(
            "Could not retrieve default workspace! "
            "Either the user is not authorized to access or there is no default workspace."
        )

    def resolve_default_workspace_rid(self) -> str:
        """Resolve the default workspace RID for this client bundle.

        Resolution flow:
        1. Lazily resolve and cache the workspace object this client treats as its default.
        2. Return the resolved workspace RID.

        Note:
            Pinned clients validate the configured `workspace_rid` by fetching that workspace on first use. Unpinned
            clients resolve through the tenant default workspace endpoint. In both cases, the cached workspace object
            is reused by later calls to `resolve_workspace()`.

        Returns:
            The resolved default workspace RID.

        Raises:
            NominalConfigError: If no default workspace can be resolved.
        """
        return self._default_workspace.get_or_init(self._fetch_default_workspace).rid

    def resolve_workspace(self, workspace_rid: str | None = None) -> workspaces_pb2.Workspace:
        """Resolve an optionally provided workspace rid to the correct RID to use in requests.

        Args:
            workspace_rid: The workspace RID to fetch and validate. If None, resolves the client's default
                workspace by preferring an explicitly configured `workspace_rid` and otherwise falling back to the
                tenant default workspace.

        Returns:
            The resolved workspace object.

        Note:
            If the default workspace was already resolved on this client and `workspace_rid` matches that RID, the
            cached workspace object is returned without another workspace-service request.

        Raises:
            NominalConfigError: If `workspace_rid` is None and no default workspace can be resolved.
            NominalNotFoundError: If an explicit workspace RID does not exist or is not accessible to the user (the
                backend does not distinguish the two).
        """
        if workspace_rid is None:
            # `_default_workspace` caches the single workspace object this client resolves as "default", whether that
            # came from a configured workspace RID or the tenant default endpoint.
            return self._default_workspace.get_or_init(self._fetch_default_workspace)

        # If the default workspace has been initialized, and we are explicitly fetching that workspace,
        # short-circuit and return the cached workspace object
        if self._default_workspace.is_initialized():
            raw_workspace = self._default_workspace.get()
            if raw_workspace.rid == workspace_rid:
                return raw_workspace

        # Retrieve the workspace by rid
        return self._get_workspace_by_rid(workspace_rid)

    def rebuild(
        self,
        *,
        header_provider: HeaderProvider | None = None,
        grpc_channel_factory: GrpcChannelFactory | None = None,
    ) -> Self:
        """Rebuild with fresh connections and workspace cache, preserving any unspecified settings."""
        return type(self).from_config(
            self._service_config,
            self._api_base_url,
            self._user_agent,
            self._token,
            self.workspace_rid,
            header_provider=self.header_provider if header_provider is None else header_provider,
            grpc_channel_factory=grpc_channel_factory or self._grpc_channel_factory,
        )

    @classmethod
    def from_config(
        cls,
        cfg: ServiceConfiguration,
        base_url: str,
        agent: str,
        token: str,
        workspace_rid: str | None,
        *,
        header_provider: HeaderProvider | None = None,
        grpc_channel_factory: GrpcChannelFactory | None = None,
    ) -> Self:
        validate_api_base_url(base_url)
        grpc_channel_factory = grpc_channel_factory or create_grpc_channel
        app_base_url = api_base_url_to_app_base_url(base_url)

        def client_factory(service_class: type[TService]) -> TService:
            return create_conjure_client_factory(
                user_agent=agent,
                service_config=cfg,
                header_provider=header_provider,
            )(service_class)

        grpc_channel = grpc_channel_factory(
            api_base_url=base_url,
            service_config=cfg,
            user_agent=agent,
            auth_header=f"Bearer {token}",
            header_provider=header_provider,
            # Replaying a committed write can duplicate a run or export job, trigger incorrect
            # skill-file cleanup, or make a successful app version creation look like a taken tag.
            no_retry_methods=(
                ("nominal.exportjobs.v1.ExportJobService", "CreateExportJob"),
                ("nominal.file_store.v1.FilesService", "ApplyFileChanges"),
                ("nominal.nova.v1.AppVersionService", "CreateAppVersion"),
                ("nominal.run.v1.RunService", "CreateRun"),
                ("nominal.skills.v1.SkillsService", "CreateSkill"),
                ("nominal.skills.v1.SkillsService", "UpdateSkill"),
            ),
        )

        def grpc_factory(stub_class: GRPCStub[TStub]) -> TStub:
            return stub_class(grpc_channel)

        return cls(
            auth_header=f"Bearer {token}",
            workspace_rid=workspace_rid,
            app_base_url=app_base_url,
            header_provider=header_provider,
            _api_base_url=base_url,
            _user_agent=agent,
            _token=token,
            _service_config=cfg,
            _grpc_channel_factory=grpc_channel_factory,
            # Conjure Service Stubs
            catalog=client_factory(scout_catalog.CatalogService),
            checklist_execution=client_factory(scout_checklistexecution_api.ChecklistExecutionService),
            checklist=client_factory(scout_checks_api.ChecklistService),
            compute=grpc_factory(compute_pb2_grpc.ComputeServiceStub),
            export_jobs=grpc_factory(export_jobs_pb2_grpc.ExportJobServiceStub),
            dataexport=client_factory(scout_dataexport_api.DataExportService),
            datasource=client_factory(scout_datasource.DataSourceService),
            ingest=client_factory(ingest_api.IngestService),
            notebook=client_factory(scout.NotebookService),
            proto_write=client_factory(ProtoWriteService),
            series_metadata=grpc_factory(series_metadata_pb2_grpc.SeriesMetadataServiceStub),
            sql_rest=client_factory(SqlService),
            storage_writer=client_factory(storage_writer_api.NominalChannelWriterService),
            template=client_factory(scout.TemplateService),
            video_file=client_factory(scout_video.VideoFileService),
            video=client_factory(scout_video.VideoService),
            # GRPC Service Stubs
            api_keys=grpc_factory(api_keys_pb2_grpc.ApiKeyServiceStub),
            upload=grpc_factory(uploads_pb2_grpc.UploadServiceStub),
            app_version=grpc_factory(app_version_pb2_grpc.AppVersionServiceStub),
            dataset_files=grpc_factory(dataset_files_pb2_grpc.DatasetFileServiceStub),
            ingest_jobs=grpc_factory(ingest_jobs_pb2_grpc.IngestJobServiceStub),
            assets=grpc_factory(asset_pb2_grpc.AssetServiceStub),
            attachment=grpc_factory(attachments_pb2_grpc.AttachmentServiceStub),
            channel_metadata=grpc_factory(channel_metadata_pb2_grpc.ChannelMetadataServiceStub),
            comments=grpc_factory(comments_pb2_grpc.CommentsServiceStub),
            containerized_extractor=grpc_factory(containerized_extractor_pb2_grpc.ContainerizedExtractorServiceStub),
            datareview=grpc_factory(data_review_pb2_grpc.DataReviewServiceStub),
            datasets=grpc_factory(datasets_pb2_grpc.DatasetServiceStub),
            dataset_retention=grpc_factory(dataset_retention_pb2_grpc.DatasetRetentionServiceStub),
            event=grpc_factory(event_pb2_grpc.EventServiceStub),
            drive_files=grpc_factory(files_pb2_grpc.FilesServiceStub),
            drives=grpc_factory(drives_pb2_grpc.DrivesServiceStub),
            ingest_v2=grpc_factory(ingest_service_pb2_grpc.IngestServiceStub),
            integrations=grpc_factory(integrations_pb2_grpc.IntegrationsServiceStub),
            markings=grpc_factory(markings_pb2_grpc.MarkingServiceStub),
            nova=grpc_factory(app_pb2_grpc.NovaServiceStub),
            registry=grpc_factory(registry_pb2_grpc.RegistryServiceStub),
            roles=grpc_factory(roles_pb2_grpc.RoleServiceStub),
            run=grpc_factory(run_service_pb2_grpc.RunServiceStub),
            sandbox_workspace=grpc_factory(sandbox_workspace_pb2_grpc.SandboxWorkspaceServiceStub),
            secrets=grpc_factory(secrets_pb2_grpc.SecretServiceStub),
            skills=grpc_factory(skills_pb2_grpc.SkillsServiceStub),
            spatial=grpc_factory(spatial_pb2_grpc.SpatialServiceStub),
            sql=grpc_factory(sql_pb2_grpc.SqlServiceStub),
            units=grpc_factory(units_pb2_grpc.UnitsServiceStub),
            users=grpc_factory(users_pb2_grpc.UserServiceStub),
            workspace=grpc_factory(workspaces_pb2_grpc.WorkspaceServiceStub),
        )


class HasScoutParams(Protocol):
    @property
    def trust_store_path(self) -> str | None: ...

    @property
    def api_base_url(self) -> str: ...
    @property
    def auth_header(self) -> str: ...
    @property
    def workspace_rid(self) -> str | None: ...
    @property
    def app_base_url(self) -> str: ...
    @property
    def header_provider(self) -> HeaderProvider | None: ...
    def resolve_workspace(self, workspace_rid: str | None = None) -> workspaces_pb2.Workspace: ...
    def resolve_default_workspace_rid(self) -> str: ...


def api_base_url_to_app_base_url(api_base_url: str, fallback: str = "") -> str:
    """Convert from API base URL to APP base URL.

    Rules:
    - https://api$ANYTHING/api -> https://app$ANYTHING
    - https://api$ANYTHING -> https://app$ANYTHING (this is mainly for local dev @ api.nominal.test)

    Examples:
    - https://api.gov.nominal.io/api -> https://app.gov.nominal.io
    - https://api-staging.gov.nominal.io/api -> https://app-staging.gov.nominal.io
    - https://api.nominal.test -> https://app.nominal.test
    """
    api_base_url = api_base_url.rstrip("/")
    match = re.match(r"^(https?://)api([^/]*)(/api)?", api_base_url)
    if match:
        return f"{match.group(1)}app{match.group(2)}"
    return fallback
