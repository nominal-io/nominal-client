import struct
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from nominal.experimental.spatial._frame_ingest import _ingest_frames
from nominal.experimental.spatial._point_cloud import _describe_point_cloud_csv
from nominal.protos.authorization.resources.v1 import resource_access_pb2


def _source(tmp_path: Path) -> Path:
    source = tmp_path / "frames.csv"
    source.write_text("x,y,z,frame\n0,0,0,0\n0,0,0,1\n")
    return source


def _target() -> MagicMock:
    spatial = MagicMock()
    spatial.rid = "ri.test.spatial.target"
    spatial._clients.resource_access.BatchGetResourceWorkspaces.return_value = (
        resource_access_pb2.BatchGetResourceWorkspacesResponse(
            resource_workspaces=[
                resource_access_pb2.ResourceWorkspace(
                    resource_rid=spatial.rid, workspace_rid="ri.test.workspace.actual"
                )
            ]
        )
    )
    return spatial


def test_rejects_existing_target_before_creating_frame_assets(tmp_path: Path) -> None:
    spatial = _target()
    with (
        patch("nominal.experimental.spatial._frame_ingest._model_file", return_value=b"existing"),
        patch("nominal.experimental.spatial._frame_ingest._create_frame_spatial") as create,
        pytest.raises(ValueError, match="empty spatial"),
    ):
        _ingest_frames(
            spatial, _describe_point_cloud_csv(_source(tmp_path)), "frame", "tenant", "url", timedelta(1), None
        )
    create.assert_not_called()


def test_unknown_workspace_fails_before_any_model_or_ingest_request(tmp_path: Path) -> None:
    spatial = _target()
    spatial._clients.resource_access.BatchGetResourceWorkspaces.return_value = (
        resource_access_pb2.BatchGetResourceWorkspacesResponse()
    )
    with (
        patch("nominal.experimental.spatial._frame_ingest._model_file") as model,
        patch("nominal.experimental.spatial._frame_ingest._create_frame_spatial") as create,
        pytest.raises(ValueError, match="exactly one accessible workspace"),
    ):
        _ingest_frames(
            spatial, _describe_point_cloud_csv(_source(tmp_path)), "frame", "tenant", "url", timedelta(1), None
        )
    model.assert_not_called()
    create.assert_not_called()


def test_waits_for_each_frame_and_verifies_final_before_return(tmp_path: Path) -> None:
    spatial = _target()
    spatial.dagger_uuid = "final"
    spatial._clients.resolve_default_workspace_rid.return_value = "ri.test.workspace.space"
    frame = MagicMock()
    frame._submit_ingest.return_value.status.name = "COMPLETED"
    combined = struct.pack("<6dIQ", 0, 0, 0, 1, 1, 1, 0, 3) + b"opaque"
    with (
        patch("nominal.experimental.spatial._frame_ingest._model_file", side_effect=[b"", b"a", b"b", combined]),
        patch("nominal.experimental.spatial._frame_ingest._create_frame_spatial", return_value=frame) as create,
        patch("nominal.experimental.spatial._frame_ingest.compose_models", return_value=combined),
        patch("nominal.experimental.spatial._frame_ingest.publish_model") as publish,
    ):
        result, intermediate = _ingest_frames(
            spatial, _describe_point_cloud_csv(_source(tmp_path)), "frame", "tenant", "url", timedelta(1), "session"
        )
    assert result.frame_count == 2
    assert result.partition_count == 3  # Large frames may contain multiple partitions.
    assert result.point_count == 2
    assert len(intermediate) == 2
    assert frame._submit_ingest.return_value.as_files_ingested.call_count == 2
    assert publish.call_args.args[1] == "Bearer session"
    assert publish.call_args.args[3] == "actual"
    assert all(call.args[2] == "ri.test.workspace.actual" for call in create.call_args_list)
    frame.archive.assert_not_called()  # Caller must finish final metadata first.


def test_concurrent_existing_uuid_race_fails_readback_and_retains_inputs(tmp_path: Path) -> None:
    spatial = _target()
    frame = MagicMock()
    frame._submit_ingest.return_value.status.name = "COMPLETED"
    with (
        patch("nominal.experimental.spatial._frame_ingest._model_file", side_effect=[b"", b"a", b"b", b"other"]),
        patch("nominal.experimental.spatial._frame_ingest._create_frame_spatial", return_value=frame),
        patch("nominal.experimental.spatial._frame_ingest.compose_models", return_value=b"composed"),
        patch("nominal.experimental.spatial._frame_ingest.publish_model"),
        pytest.raises(RuntimeError, match="does not match"),
    ):
        _ingest_frames(
            spatial, _describe_point_cloud_csv(_source(tmp_path)), "frame", "tenant", "url", timedelta(1), None
        )
    frame.archive.assert_not_called()
