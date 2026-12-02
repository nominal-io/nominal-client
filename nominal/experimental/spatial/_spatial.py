from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
from types import MappingProxyType
from typing import Mapping, Protocol, Self, Sequence, overload

from google.protobuf.field_mask_pb2 import FieldMask
from nominal_api import ingest_api

from nominal._utils.iterator_tools import batched
from nominal.core import Marking, NominalClient
from nominal.core._clientsbunch import HasScoutParams
from nominal.core._types import PathLike
from nominal.core._utils.api_tools import HasRid, RefreshableGrpcMixin
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core._utils.multipart import upload_multipart_file
from nominal.core.filetype import FileTypes
from nominal.core.ingestion_job import IngestionJob
from nominal.core.marking import _marking_rids
from nominal.experimental.spatial._frame_ingest import FrameIngestResult, _ingest_frames
from nominal.experimental.spatial._point_cloud import ColumnDataType, _describe_point_cloud_csv, _PointCloudCsv
from nominal.protos.spatial.v2 import spatial_pb2, spatial_pb2_grpc
from nominal.protos.types import types_pb2
from nominal.protos.uploads.v1 import uploads_pb2_grpc
from nominal.ts import IntegralNanosecondsUTC, Relative, _SecondsNanos, _validate_timestamp_pair

logger = logging.getLogger(__name__)

# Required by the ingest request, but not yet read by the backend.
_POINT_CLOUD_CHANNEL = "point_cloud"


class ScanPattern(Enum):
    """Point-cloud scan pattern."""

    FLASH = "FLASH"
    MECHANICAL = "MECHANICAL"
    ROTATING = "ROTATING"
    SOLID_STATE = "SOLID_STATE"
    UNKNOWN = "UNKNOWN"

    @classmethod
    def _from_proto(cls, value: str) -> ScanPattern:
        try:
            return cls(value)
        except ValueError:
            return cls.UNKNOWN


@dataclass(frozen=True)
class PointCloudMetadata:
    """Point-cloud-specific metadata for a spatial."""

    sensor_model: str | None = None
    coordinate_system: str | None = None
    resolution_mm: float | None = None
    scan_pattern: ScanPattern | None = None

    def _to_proto(self) -> spatial_pb2.PointCloudMetadata:
        return spatial_pb2.PointCloudMetadata(
            sensor_model=self.sensor_model,
            coordinate_system=self.coordinate_system,
            resolution_mm=self.resolution_mm,
            scan_pattern=None if self.scan_pattern is None else self.scan_pattern.value,
        )

    @classmethod
    def _from_proto(cls, type_metadata: spatial_pb2.SpatialTypeMetadata) -> Self:
        """Read the point-cloud arm of a spatial's type metadata.

        `SpatialTypeMetadata` is a union with one arm today, so an unset arm means
        a spatial of a kind this client predates; an empty metadata reads better
        there than a crash on a field that simply is not there yet.
        """
        point_cloud = type_metadata.point_cloud
        if not type_metadata.HasField("point_cloud"):
            return cls()
        return cls(
            sensor_model=point_cloud.sensor_model if point_cloud.HasField("sensor_model") else None,
            coordinate_system=point_cloud.coordinate_system if point_cloud.HasField("coordinate_system") else None,
            resolution_mm=point_cloud.resolution_mm if point_cloud.HasField("resolution_mm") else None,
            scan_pattern=(
                ScanPattern._from_proto(point_cloud.scan_pattern) if point_cloud.HasField("scan_pattern") else None
            ),
        )


@dataclass(frozen=True)
class _PointCloudTimeMetadata:
    """Where a measured time-column extent sits, in the two coordinate systems a workbook needs.

    `relative_*_us` is the extent of the time column itself, which is what
    per-point filtering compares against; `*_timestamp_us` is where that extent
    sits on the wall clock, which is what playhead position is measured over.
    Without the pair a workbook has nothing to anchor to and falls back to its
    own stream bounds.

    Per-point time is deliberately relative: filtering happens on the GPU in
    f32, where the spacing between representable values at epoch magnitude is
    over two minutes, in any unit.
    """

    start: IntegralNanosecondsUTC
    end: IntegralNanosecondsUTC
    properties: Mapping[str, str]

    @classmethod
    def from_extent(cls, time_range_us: tuple[int, int], origin: datetime | IntegralNanosecondsUTC) -> Self:
        """Place a measured `(start, end)` extent in microseconds against the instant it counts from."""
        origin_ns = _SecondsNanos.from_flexible(origin).to_nanoseconds()
        origin_us = origin_ns // 1_000
        relative_start_us, relative_end_us = time_range_us
        # `origin` is where the time column reads zero, which is not necessarily
        # where the data starts: a column running 9..180 begins nine seconds
        # later. Both bounds are offsets from the origin, so a non-zero minimum
        # has to shift the start as well as the end, or the playhead maps onto
        # the wrong part of the scan.
        return cls(
            start=origin_ns + relative_start_us * 1_000,
            end=origin_ns + relative_end_us * 1_000,
            properties={
                "relative_start_us": str(relative_start_us),
                "relative_end_us": str(relative_end_us),
                "start_timestamp_us": str(origin_us + relative_start_us),
                "end_timestamp_us": str(origin_us + relative_end_us),
            },
        )


@dataclass(frozen=True)
class Spatial(HasRid, RefreshableGrpcMixin[spatial_pb2.Spatial]):
    """A spatial data source (e.g. a point cloud) tracked by Nominal."""

    rid: str
    name: str
    description: str | None
    labels: Sequence[str]
    properties: Mapping[str, str]
    is_archived: bool
    dagger_uuid: str
    metadata: PointCloudMetadata
    created_at: IntegralNanosecondsUTC
    start_timestamp: IntegralNanosecondsUTC | None
    end_timestamp: IntegralNanosecondsUTC | None

    _clients: _Clients = field(repr=False)
    created_by_rid: str | None = field(default=None, repr=False)

    class _Clients(IngestionJob._Clients, Marking._Clients, HasScoutParams, Protocol):
        @property
        def spatial(self) -> spatial_pb2_grpc.SpatialServiceStub: ...
        @property
        def ingest(self) -> ingest_api.IngestService: ...
        @property
        def upload(self) -> uploads_pb2_grpc.UploadServiceStub: ...

    def _get_latest_api(self) -> spatial_pb2.Spatial:
        return _get_spatial(self._clients, self.rid)

    def update(
        self,
        *,
        name: str | None = None,
        description: str | None = None,
        properties: Mapping[str, str] | None = None,
        labels: Sequence[str] | None = None,
    ) -> Self:
        """Replace spatial metadata in-place and return the updated spatial.

        Fields set to ``None`` are left untouched; empty labels or properties clear them.
        With no fields supplied, refresh the local snapshot without changing metadata.

        Raises:
            NominalError: Error updating or refreshing spatial metadata via gRPC.
        """
        paths = [
            path
            for path, value in (
                ("title", name),
                ("description", description),
                ("properties", properties),
                ("labels", labels),
            )
            if value is not None
        ]
        if not paths:
            return self.refresh()
        request = spatial_pb2.UpdateSpatialRequest(
            spatial=spatial_pb2.Spatial(
                rid=self.rid,
                title="" if name is None else name,
                description=description,
                properties=properties,
                labels=labels,
            ),
            update_mask=FieldMask(paths=paths),
        )
        with translate_grpc_errors():
            updated = self._clients.spatial.UpdateSpatial(request).spatial
        return self._refresh_from_api(updated)

    @overload
    def add_point_cloud_csv(
        self,
        csv_path: PathLike,
        *,
        column_types: Mapping[str, ColumnDataType] | None = None,
        rgb_column: str | None = None,
        rgb_attribute: str = "color",
    ) -> IngestionJob: ...

    @overload
    def add_point_cloud_csv(
        self,
        csv_path: PathLike,
        *,
        column_types: Mapping[str, ColumnDataType] | None = None,
        rgb_column: str | None = None,
        rgb_attribute: str = "color",
        timestamp_column: str,
        timestamp_type: Relative,
    ) -> IngestionJob: ...

    def add_point_cloud_csv(
        self,
        csv_path: PathLike,
        *,
        column_types: Mapping[str, ColumnDataType] | None = None,
        rgb_column: str | None = None,
        rgb_attribute: str = "color",
        timestamp_column: str | None = None,
        timestamp_type: Relative | None = None,
    ) -> IngestionJob:
        """Upload a point-cloud CSV and add it to this spatial's model.

        The CSV must contain at minimum x, y, z columns (case-insensitive); remaining
        columns are classified as real or string by sampling the first ~1000 data rows.
        Numeric columns are always typed real -- pass ``column_types`` to ask for int on
        a column you know holds integers.

        The import runs asynchronously, so this returns as soon as the ingest is
        *accepted*, not when the point cloud is queryable. Poll the returned job to
        wait for it.

        Pass ``timestamp_column`` and ``timestamp_type`` for a cloud that was captured
        or built over time. The column's extent is measured and recorded on the spatial,
        which is what lets a workbook's 3D panel drive the cloud from the playhead --
        without it the panel has no way to map playhead position onto per-point time
        and renders the whole cloud at once.

        Args:
            csv_path: Path to the point-cloud CSV to upload.
            column_types: Per-column overrides for the real/string classifier. The only
                way to get the Int wire type, which is never inferred.
            rgb_column: Name of a column holding a six-character hex colour ("rrggbb", no
                leading #). It becomes an Rgb attribute, which is what per-point colouring
                reads; separate 0-255 columns cannot drive colour, and are silently skipped
                by the parser rather than rejected.
            rgb_attribute: Name for the resulting attribute.
            timestamp_column: Column holding per-point time. Measuring its extent costs one
                extra pass over the file, so it is only read when named here.
            timestamp_type: How to read ``timestamp_column``. Only `Relative` is accepted:
                per-point time has to be an offset from a start instant, because filtering
                happens on the GPU in f32, where the spacing between representable values
                at epoch magnitude is over two minutes. Its unit must be one the 3D panel
                can read per-point time in -- nanoseconds, microseconds, milliseconds or
                seconds -- since it re-reads the raw column values in a unit picked at
                view time and cannot name any other.

        Returns:
            The submitted ingest job. Follow it with `status` and `refresh()`, which is
            the only signal it carries: the import writes into this spatial's own model
            rather than the catalog, so the job reports no `dataset_rid`, a
            `produced_file_count` of zero, and an empty `dataset_files()`.
            `as_files_ingested()` still raises if the job fails, but otherwise yields
            nothing -- an empty result there means the job produced no catalog entry,
            not that it produced no points.

        Raises:
            FileNotFoundError: If ``csv_path`` does not exist.
            TypeError: If ``timestamp_type`` is not a `Relative`.
            ValueError: If only one of ``timestamp_column`` / ``timestamp_type`` is given,
                ``timestamp_type`` reads the column in a unit the 3D panel cannot, the CSV
                is empty or uses quoting, lacks x/y/z columns, ``column_types`` names a
                column or type that does not exist, ``rgb_column`` is not in the header, or
                ``timestamp_column`` is missing from the header or holds a non-numeric value.
        """
        # Everything the timestamp pair says is checked here, before the file is read and
        # long before it is uploaded. The ingest is irreversible -- a retry after a failure
        # part-way through duplicates every point -- so a bad pair has to fail while failing
        # is still free. The signature says `Relative` and means it; the isinstance check is
        # for callers the type checker never sees, who would otherwise get an AttributeError
        # off `.start` after the submission rather than a refusal before the upload.
        _validate_timestamp_pair(timestamp_column, timestamp_type)
        if timestamp_type is not None and not isinstance(timestamp_type, Relative):
            raise TypeError(
                f"timestamp_type must be a Relative, not {type(timestamp_type).__name__}: per-point time is an "
                "offset from a start instant, because filtering happens on the GPU in f32, where the spacing "
                "between representable values at epoch magnitude is over two minutes"
            )

        described = _describe_point_cloud_csv(
            csv_path,
            column_types=column_types,
            rgb_column=rgb_column,
            rgb_attribute=rgb_attribute,
            timestamp_column=timestamp_column,
            time_unit="seconds" if timestamp_type is None else timestamp_type.unit,
        )
        source_handle = self._upload_csv(described.path)
        job = self._submit_ingest(source_handle, described)

        time_metadata = (
            None
            if described.time_range_us is None or timestamp_type is None
            else _PointCloudTimeMetadata.from_extent(described.time_range_us, timestamp_type.start)
        )
        # Best-effort: the ingest has already been accepted and is running. Raising
        # here would lose the job, leaving an untracked ingest that a retry would
        # submit a second time -- duplicating every point. Metadata can be
        # re-applied later; a duplicate ingest cannot be undone.
        try:
            self._record_ingest_metadata(source_handle, time_metadata)
        except Exception:
            logger.exception(
                "point cloud ingest %s was accepted, but recording metadata on %s failed; "
                "source handle and time range are unset",
                job.rid,
                self.rid,
            )
        return job

    def add_point_cloud_csv_frames(
        self,
        csv_path: PathLike,
        *,
        frame_column: str,
        tenant: str,
        dagger_token: str | None = None,
        dagger_url: str | None = None,
        timeout: timedelta = timedelta(hours=1),
        column_types: Mapping[str, ColumnDataType] | None = None,
        rgb_column: str | None = None,
        rgb_attribute: str = "color",
        timestamp_column: str | None = None,
        timestamp_type: Relative | None = None,
    ) -> FrameIngestResult:
        """Index each frame independently and publish one verified composite model.

        Uses existing CSV imports and model APIs. Requires an empty spatial and
        a frame ID on each row. The same trimmed ID denotes the same frame, even
        when rows are interleaved; zero is valid. The call blocks until publication
        and metadata updates complete. It cannot append to a published model.

        ``tenant`` is the organization UUID. ``dagger_token`` optionally supplies
        a session JWT for deployments whose model WebSocket bridge does not accept
        the Core API key. No token is stored. Intermediate frame spatials are
        archived only after successful publication and remain recoverable.
        """
        _validate_timestamp_pair(timestamp_column, timestamp_type)
        if timestamp_type is not None and not isinstance(timestamp_type, Relative):
            raise TypeError("timestamp_type must be a Relative")
        if timeout.total_seconds() <= 0:
            raise ValueError("timeout must be positive")
        described = _describe_point_cloud_csv(
            csv_path,
            column_types=column_types,
            rgb_column=rgb_column,
            rgb_attribute=rgb_attribute,
            timestamp_column=timestamp_column,
            time_unit="seconds" if timestamp_type is None else timestamp_type.unit,
        )
        base = self._clients.api_base_url.rstrip("/")
        if not base.endswith("/api"):
            base += "/api"
        result, intermediates = _ingest_frames(
            self, described, frame_column, tenant, dagger_url or f"{base}/dagger", timeout, dagger_token
        )
        source_handle = self._upload_csv(described.path)
        time_metadata = (
            None
            if described.time_range_us is None or timestamp_type is None
            else _PointCloudTimeMetadata.from_extent(described.time_range_us, timestamp_type.start)
        )
        self._record_ingest_metadata(source_handle, time_metadata)
        for intermediate in intermediates:
            try:
                intermediate.archive()
            except Exception:
                logger.warning("Could not archive intermediate frame spatial %s", intermediate.rid, exc_info=True)
        return result

    def _upload_csv(self, path: Path) -> str:
        """Upload the CSV to object storage and return its location."""
        return upload_multipart_file(
            self._clients.resolve_default_workspace_rid(),
            path,
            self._clients.upload,
            file_type=FileTypes.CSV,
            header_provider=self._clients.header_provider,
            verify=self._clients.trust_store_path,
        )

    def _submit_ingest(self, source_handle: str, described: _PointCloudCsv) -> IngestionJob:
        """Submit the uploaded CSV to the point-cloud ingest pipeline and return the job it created."""
        # The target must already exist: the service rejects `PointCloudIngestTarget.new`,
        # since this spatial's daggerUuid is what names the model the import writes into.
        #
        # `channel` and `tags` are required by the request but not yet read by the
        # backend, so they are not exposed: a caller passing tags that never appear
        # anywhere would be worse than not offering them.
        response = self._clients.ingest.ingest(
            self._clients.auth_header,
            ingest_api.IngestRequest(
                options=ingest_api.IngestOptions(
                    point_cloud=ingest_api.PointCloudOpts(
                        source=ingest_api.IngestSource(s3=ingest_api.S3IngestSource(path=source_handle)),
                        target=ingest_api.PointCloudIngestTarget(
                            existing=ingest_api.ExistingSpatialIngestDestination(spatial_rid=self.rid)
                        ),
                        dagger_import_config=described.import_config._to_wire(),
                        channel=_POINT_CLOUD_CHANNEL,
                        tags={},
                    )
                )
            ),
        )
        if response.ingest_job_rid is None:
            raise ValueError(f"point cloud ingest for {self.rid} was accepted without an ingest job to track it")
        logger.debug(
            "submitted point cloud ingest for %s: spatial=%s ingest_job=%s",
            described.path,
            self.rid,
            response.ingest_job_rid,
        )
        job = self._clients.ingest_jobs.get_ingest_job(self._clients.auth_header, response.ingest_job_rid)
        return IngestionJob._from_conjure(self._clients, job)

    def _record_ingest_metadata(self, source_handle: str, time_metadata: _PointCloudTimeMetadata | None) -> None:
        """Record provenance, and the measured time range when there is one.

        The object-storage location is only known after the upload, which
        necessarily happens after the spatial exists, so provenance is recorded
        here rather than at create time. The time metadata rides along in the
        same call.
        """
        spatial = spatial_pb2.Spatial(rid=self.rid, source_handle=types_pb2.Handle(s3=source_handle))
        paths = ["source_handle"]
        if time_metadata is not None:
            # Properties replace the map, so preserve changes made during the upload.
            latest = self._get_latest_api()
            spatial.properties.update({**latest.properties, **time_metadata.properties})
            spatial.start_timestamp.FromNanoseconds(time_metadata.start)
            spatial.end_timestamp.FromNanoseconds(time_metadata.end)
            paths.extend(("properties", "start_timestamp", "end_timestamp"))
        request = spatial_pb2.UpdateSpatialRequest(spatial=spatial, update_mask=FieldMask(paths=paths))
        with translate_grpc_errors():
            updated = self._clients.spatial.UpdateSpatial(request).spatial
        self._refresh_from_api(updated)

    def archive(self) -> None:
        """Archive this spatial, hiding it from search (reversible).

        Raises:
            NominalError: Error archiving the spatial via gRPC.
        """
        with translate_grpc_errors():
            self._clients.spatial.ArchiveSpatial(spatial_pb2.ArchiveSpatialRequest(spatial_rid=self.rid))

    def unarchive(self) -> None:
        """Unarchive a previously archived spatial.

        Raises:
            NominalError: Error unarchiving the spatial via gRPC.
        """
        with translate_grpc_errors():
            self._clients.spatial.UnarchiveSpatial(spatial_pb2.UnarchiveSpatialRequest(spatial_rid=self.rid))

    @classmethod
    def _from_proto(cls, clients: _Clients, raw_spatial: spatial_pb2.Spatial) -> Self:
        return cls(
            rid=raw_spatial.rid,
            name=raw_spatial.title,
            description=raw_spatial.description if raw_spatial.HasField("description") else None,
            labels=tuple(raw_spatial.labels),
            properties=MappingProxyType(dict(raw_spatial.properties)),
            is_archived=raw_spatial.is_archived,
            dagger_uuid=raw_spatial.dagger_model_uuid,
            metadata=PointCloudMetadata._from_proto(raw_spatial.type_metadata),
            created_at=raw_spatial.created_at.ToNanoseconds(),
            start_timestamp=(
                None if not raw_spatial.HasField("start_timestamp") else raw_spatial.start_timestamp.ToNanoseconds()
            ),
            end_timestamp=(
                None if not raw_spatial.HasField("end_timestamp") else raw_spatial.end_timestamp.ToNanoseconds()
            ),
            _clients=clients,
            created_by_rid=raw_spatial.created_by or None,
        )


def create_point_cloud_spatial(
    client: NominalClient,
    name: str,
    *,
    metadata: PointCloudMetadata,
    description: str | None = None,
    labels: Sequence[str] = (),
    properties: Mapping[str, str] | None = None,
    markings: Sequence[Marking | str] | None = None,
) -> Spatial:
    """Create an empty spatial, ready to have a point cloud added to it.

    The spatial reserves the model that will hold its data; add the data with
    `Spatial.add_point_cloud_csv`. The time range it covers is not set here:
    `add_point_cloud_csv` measures it from the point cloud's own time column.

    Args:
        client: Client to create the spatial with.
        name: Human-readable name for the spatial.
        metadata: Point-cloud metadata, e.g. `PointCloudMetadata(sensor_model=...)`.
        description: Optional description.
        labels: Labels to apply.
        properties: Key-value properties to apply.
        markings: If present, markings (or marking RIDs) applied to the spatial. Sent as part of
            the creation request rather than applied in a follow-up call. Without any, the
            spatial is visible to everyone in the workspace.

    Returns:
        The created spatial.

    Raises:
        NominalError: Error resolving the workspace or creating the spatial via gRPC.
    """
    return Spatial._from_proto(
        client._clients,
        _create_spatial_request(
            client,
            name,
            metadata=metadata,
            description=description,
            labels=labels,
            properties=properties,
            markings=markings,
        ),
    )


def get_spatial(client: NominalClient, rid: str) -> Spatial:
    """Retrieve a spatial by its RID.

    Raises:
        NominalError: Error fetching spatial metadata via gRPC.
    """
    return Spatial._from_proto(client._clients, _get_spatial(client._clients, rid))


def _create_spatial_request(
    client: NominalClient,
    name: str,
    *,
    metadata: PointCloudMetadata,
    description: str | None,
    labels: Sequence[str],
    properties: Mapping[str, str] | None,
    markings: Sequence[Marking | str] | None,
) -> spatial_pb2.Spatial:
    # The spatial names the model rather than referencing an existing one: the
    # platform indexes the import under this uuid when the point cloud is
    # ingested, and rejects an ingest that tries to create its own target.
    #
    # `source_handle` and the time range are left at their defaults: the object
    # location is not known until the CSV is uploaded, and the range is measured
    # from the point cloud's time column during ingest.
    request = spatial_pb2.CreateSpatialRequest(
        spatial=spatial_pb2.Spatial(
            title=name,
            dagger_model_uuid=str(uuid.uuid4()),
            type_metadata=spatial_pb2.SpatialTypeMetadata(point_cloud=metadata._to_proto()),
            labels=labels,
            properties=properties,
            description=description,
        ),
        marking_rids=_marking_rids(markings),
        workspace_rid=client._clients.resolve_default_workspace_rid(),
    )
    with translate_grpc_errors():
        return client._clients.spatial.CreateSpatial(request).spatial


def _get_spatial(clients: Spatial._Clients, rid: str) -> spatial_pb2.Spatial:
    with translate_grpc_errors():
        return clients.spatial.GetSpatial(spatial_pb2.GetSpatialRequest(spatial_rid=rid)).spatial


def _get_spatials(clients: Spatial._Clients, rids: Sequence[str]) -> Sequence[spatial_pb2.Spatial]:
    """Fetch readable spatials in batches within the service's 1000-RID limit."""
    spatials: list[spatial_pb2.Spatial] = []
    for batch in batched(rids, 1000):
        request = spatial_pb2.BatchGetSpatialsRequest(spatial_rids=batch)
        with translate_grpc_errors():
            spatials.extend(clients.spatial.BatchGetSpatials(request).spatials)
    return spatials
