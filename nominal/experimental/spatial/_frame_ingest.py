"""Client-side orchestration using existing CSV imports and model publication."""

from __future__ import annotations

import logging
import struct
import time
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING

import requests

from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core.marking import _applied_marking_rids
from nominal.experimental.spatial._dagger_model import compose_models, publish_model
from nominal.experimental.spatial._frames import _stage_frame_csvs
from nominal.experimental.spatial._point_cloud import _PointCloudCsv
from nominal.protos.authorization.resources.v1 import resource_access_pb2
from nominal.protos.spatial.v2 import spatial_pb2

if TYPE_CHECKING:
    from nominal.experimental.spatial._spatial import Spatial

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class FrameIngestResult:
    """A successfully published, verified model containing independently indexed frames."""

    model_uuid: str
    frame_count: int
    partition_count: int
    point_count: int


def _model_file(
    spatial: Spatial,
    dagger_url: str,
    tenant: str,
    model: str,
    authorization: str,
    workspace: str,
    *,
    absent: bool = False,
) -> bytes:
    response = requests.get(
        f"{dagger_url.rstrip('/')}/v3/models/{model}/file",
        params={
            "tenant": tenant,
            "object-space": workspace.rsplit(".", 1)[-1],
            "format-version": "3",
        },
        headers={"Authorization": authorization},
        verify=spatial._clients.trust_store_path or True,
        timeout=60,
    )
    if absent and response.status_code == 404:
        return b""
    response.raise_for_status()
    return response.content


def _create_frame_spatial(spatial: Spatial, index: int, workspace: str) -> Spatial:
    request = spatial_pb2.CreateSpatialRequest(
        spatial=spatial_pb2.Spatial(
            title=f"{spatial.name} (frame {index})",
            dagger_model_uuid=str(uuid.uuid4()),
            type_metadata=spatial_pb2.SpatialTypeMetadata(point_cloud=spatial.metadata._to_proto()),
            properties={"frame_ingest_parent": spatial.rid},
        ),
        workspace_rid=workspace,
        marking_rids=_applied_marking_rids(spatial._clients, spatial.rid),
    )
    with translate_grpc_errors():
        return type(spatial)._from_proto(spatial._clients, spatial._clients.spatial.CreateSpatial(request).spatial)


def _ingest_frames(
    spatial: Spatial,
    described: _PointCloudCsv,
    frame_column: str,
    tenant: str,
    dagger_url: str,
    timeout: timedelta,
    dagger_token: str | None,
) -> tuple[FrameIngestResult, list[Spatial]]:
    authorization = spatial._clients.auth_header if dagger_token is None else f"Bearer {dagger_token}"
    with translate_grpc_errors():
        response = spatial._clients.resource_access.BatchGetResourceWorkspaces(
            resource_access_pb2.BatchGetResourceWorkspacesRequest(resource_rids=[spatial.rid])
        )
    workspaces = {item.workspace_rid for item in response.resource_workspaces if item.resource_rid == spatial.rid}
    if len(workspaces) != 1:
        raise ValueError("Frame ingestion requires a target spatial associated with exactly one accessible workspace")
    workspace = workspaces.pop()
    deadline = time.monotonic() + timeout.total_seconds()
    if _model_file(spatial, dagger_url, tenant, spatial.dagger_uuid, authorization, workspace, absent=True):
        raise ValueError("Frame ingestion requires an empty spatial; existing models cannot be appended in place")
    intermediates: list[Spatial] = []
    models: list[bytes] = []
    with _stage_frame_csvs(described.path, frame_column) as frames:
        try:
            for index, frame in enumerate(frames):
                intermediate = _create_frame_spatial(spatial, index, workspace)
                intermediates.append(intermediate)
                source = intermediate._upload_csv(frame.path)
                frame_description = _PointCloudCsv(frame.path, described.import_config, None)
                job = intermediate._submit_ingest(source, frame_description)
                logger.info(
                    "Indexing point-cloud frame %s/%s: spatial=%s ingest_job=%s",
                    index + 1,
                    len(frames),
                    intermediate.rid,
                    job.rid,
                )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Frame ingestion deadline elapsed")
                list(job.as_files_ingested(timeout=timedelta(seconds=remaining)))
                # Cancelled or unknown jobs must not count as successful indexing.
                job.refresh()
                if job.status.name != "COMPLETED":
                    raise RuntimeError(f"Frame indexing did not complete: {job.rid} ({job.status.name})")
                models.append(
                    _model_file(spatial, dagger_url, tenant, intermediate.dagger_uuid, authorization, workspace)
                )
            combined = compose_models(models)
            publish_model(
                dagger_url,
                authorization,
                tenant,
                workspace.rsplit(".", 1)[-1],
                spatial.dagger_uuid,
                combined,
                timeout=max(0.001, deadline - time.monotonic()),
                trust_store_path=spatial._clients.trust_store_path,
            )
            if _model_file(spatial, dagger_url, tenant, spatial.dagger_uuid, authorization, workspace) != combined:
                raise RuntimeError("Published model does not match the composed frame manifest")
        except Exception:
            logger.error(
                "Frame ingestion failed; intermediate spatials retained: %s", [item.rid for item in intermediates]
            )
            raise
        result = FrameIngestResult(
            spatial.dagger_uuid,
            len(frames),
            struct.unpack_from("<Q", combined, 52)[0],
            sum(frame.point_count for frame in frames),
        )
        return result, intermediates
