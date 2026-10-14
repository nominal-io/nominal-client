from __future__ import annotations

import io
from collections.abc import Iterator
from typing import Any, Callable, cast
from unittest.mock import MagicMock, Mock, patch

import pytest
from nominal_api import ingest_api, scout_catalog

from nominal.core._dataset_scope_ingest import _DatasetScopeIngestMixin
from nominal.core.dataset import Dataset, DatasetBounds
from nominal.core.log import LogPoint
from nominal.core.retention import KeepForever
from nominal.core.unit import Unit
from nominal.core.video_dataset_file import VideoDatasetFile
from nominal.exceptions import NominalIngestError
from nominal.protos.datasets.v1 import dataset_files_pb2 as files_pb
from nominal.protos.datasets.v1 import datasets_pb2
from nominal.protos.types import types_pb2

UNITS = [
    Unit(name="coulomb", symbol="C"),
    Unit(name="kilograms", symbol="kg"),
    Unit(name="mole", symbol="mol"),
]


@pytest.fixture
def mock_clients():
    clients = MagicMock()
    clients.logical_series = MagicMock()
    return clients


@pytest.fixture
def mock_dataset(mock_clients):
    ds = Dataset(
        rid="test-rid",
        name="Test Dataset",
        description="A dataset for testing",
        bounds=DatasetBounds(start=123455, end=123456),
        properties={},
        labels=[],
        is_archived=False,
        _clients=mock_clients,
        retention_policy=KeepForever(),
    )

    spy: MagicMock = MagicMock(wraps=ds.refresh)
    object.__setattr__(ds, "refresh", spy)
    spy.return_value = ds

    return ds


def test_update_sends_typed_properties_and_reads_them_back(
    mock_dataset: Dataset,
    mock_clients: MagicMock,
    make_enriched_dataset: Callable[..., scout_catalog.EnrichedDataset],
) -> None:
    """Updates write the typed map, and an empty string and zero read back as a string and a float."""
    wire = {
        "serial": types_pb2.TypedPropertyValue(string_value=""),
        "count": types_pb2.TypedPropertyValue(numeric_value=0.0),
    }
    response = datasets_pb2.Dataset(rid=mock_dataset.rid, properties=wire)
    mock_clients.datasets.UpdateDataset.return_value = datasets_pb2.UpdateDatasetResponse(dataset=response)

    mock_dataset.update(properties={"serial": "", "count": 0})

    request = mock_clients.datasets.UpdateDataset.call_args.args[0]
    assert request.dataset.properties == wire
    assert request.update_mask.paths == ["properties"]
    assert mock_dataset.properties == {"serial": "", "count": 0.0}
    assert isinstance(mock_dataset.properties["count"], float)


def test_write_logs_more_than_batch(mock_dataset: Dataset):
    """Log generators split into bounded gRPC batches and keep their final partial batch."""
    endpoint = Mock()
    cast(Any, mock_dataset._clients.storage_writer).WriteLogs = endpoint

    log_0 = LogPoint(0, "a", {})
    log_1 = LogPoint(1, "b", {})
    log_2 = LogPoint(2, "c", {})

    def log_generator() -> Iterator[LogPoint]:
        yield log_0
        yield log_1
        yield log_2

    mock_dataset.write_logs(log_generator(), batch_size=2)

    assert len(endpoint.call_args_list) == 2

    (first_req,) = endpoint.call_args_list[0][0]
    assert len(first_req.logs) == 2

    (second_req,) = endpoint.call_args_list[1][0]
    assert len(second_req.logs) == 1


def test_write_logs_less_than_batch(mock_dataset: Dataset):
    """A log generator shorter than the batch size is written in one gRPC request."""
    endpoint = Mock()
    cast(Any, mock_dataset._clients.storage_writer).WriteLogs = endpoint

    log_0 = LogPoint(0, "a", {})
    log_1 = LogPoint(1, "b", {})
    log_2 = LogPoint(2, "c", {})

    def log_generator() -> Iterator[LogPoint]:
        yield log_0
        yield log_1
        yield log_2

    mock_dataset.write_logs(log_generator(), batch_size=1000)

    assert len(endpoint.call_args_list) == 1
    (req,) = endpoint.call_args_list[0][0]
    assert len(req.logs) == 3


def _video_response(dataset_file_id: str | None, ingest_job_rid: str | None = "job-1") -> ingest_api.IngestResponse:
    return ingest_api.IngestResponse(
        details=ingest_api.IngestDetails(
            dataset=ingest_api.IngestDatasetFileDetails(dataset_rid="ds-1", dataset_file_id=dataset_file_id)
        ),
        ingest_job_rid=ingest_job_rid,
    )


@pytest.fixture
def video_row() -> files_pb.DatasetFile:
    return files_pb.DatasetFile(
        id="video-1", dataset_rid="ds-1", metadata=files_pb.DatasetFileMetadata(video=files_pb.VideoFileMetadata())
    )


def test_resolve_ingested_video_file_prefers_direct_dataset_file_id(
    mock_dataset: Dataset, mock_clients: MagicMock, video_row: files_pb.DatasetFile
) -> None:
    """A direct file ID resolves the video from Catalog without listing job outputs."""
    get_file = mock_clients.dataset_files.GetDatasetFile
    get_file.return_value = files_pb.GetDatasetFileResponse(dataset_file=video_row)

    result = mock_dataset._resolve_ingested_video_file(_video_response(video_row.id))

    assert isinstance(result, VideoDatasetFile)
    assert result.id == video_row.id
    get_file.assert_called_once_with(files_pb.GetDatasetFileRequest(dataset_rid="ds-1", file_id=video_row.id))
    mock_clients.dataset_files.ListIngestJobDatasetFiles.assert_not_called()


def test_resolve_ingested_video_file_direct_id_non_video_raises(mock_dataset: Dataset, mock_clients: MagicMock) -> None:
    """A direct file ID pointing at a non-video row raises the SDK ingest error."""
    mock_clients.dataset_files.GetDatasetFile.return_value = files_pb.GetDatasetFileResponse(
        dataset_file=files_pb.DatasetFile(id="file-1")
    )
    with pytest.raises(NominalIngestError, match="not a video dataset file"):
        mock_dataset._resolve_ingested_video_file(_video_response("file-1"))


def test_resolve_ingested_video_file_lists_job_outputs_without_fetching_the_job(
    mock_dataset: Dataset, mock_clients: MagicMock, video_row: files_pb.DatasetFile
) -> None:
    """The job RID resolves one distinct video even when adjacent output pages overlap."""
    list_files = mock_clients.dataset_files.ListIngestJobDatasetFiles
    list_files.side_effect = [
        files_pb.ListIngestJobDatasetFilesResponse(
            dataset_files=[files_pb.DatasetFile(id="tabular")], next_page_token="next"
        ),
        files_pb.ListIngestJobDatasetFilesResponse(dataset_files=[video_row], next_page_token="last"),
        files_pb.ListIngestJobDatasetFilesResponse(dataset_files=[video_row]),
    ]
    mock_clients.ingest_jobs.GetIngestJob.side_effect = AssertionError("unexpected job lookup")

    result = mock_dataset._resolve_ingested_video_file(_video_response(None))

    assert isinstance(result, VideoDatasetFile)
    assert result.id == "video-1"
    assert [call.args[0] for call in list_files.call_args_list] == [
        files_pb.ListIngestJobDatasetFilesRequest(ingest_job_rid="job-1"),
        files_pb.ListIngestJobDatasetFilesRequest(ingest_job_rid="job-1", page_token="next"),
        files_pb.ListIngestJobDatasetFilesRequest(ingest_job_rid="job-1", page_token="last"),
    ]


@pytest.mark.parametrize("video_count", [0, 2])
def test_resolve_ingested_video_file_fallback_requires_one_video(
    mock_dataset: Dataset, mock_clients: MagicMock, video_count: int
) -> None:
    """A job producing zero or multiple video files cannot identify a unique video."""
    mock_clients.dataset_files.ListIngestJobDatasetFiles.return_value = files_pb.ListIngestJobDatasetFilesResponse(
        dataset_files=[
            files_pb.DatasetFile(id=str(i), metadata=files_pb.DatasetFileMetadata(video=files_pb.VideoFileMetadata()))
            for i in range(video_count)
        ]
    )
    with pytest.raises(
        NominalIngestError, match=f"expected exactly one video file from ingest job 'job-1', found {video_count}"
    ):
        mock_dataset._resolve_ingested_video_file(_video_response(None))


def test_resolve_ingested_video_file_no_id_and_no_job_raises():
    """A response with neither a file id nor an ingest job cannot be resolved."""
    ds = MagicMock()
    with pytest.raises(NominalIngestError, match="neither a dataset-file id nor an ingest job"):
        Dataset._resolve_ingested_video_file(ds, _video_response(None, ingest_job_rid=None))


@pytest.mark.parametrize(
    "bad_timestamps",
    [{}, {"start": 0, "frame_timestamps": [1]}],
    ids=["neither", "both"],
)
@pytest.mark.parametrize(
    ("method", "args"),
    [("add_video", ("v.mp4",)), ("add_video_from_io", (io.BytesIO(b""), "v.mp4"))],
    ids=["path", "io"],
)
def test_video_entry_points_require_exactly_one_timestamp_mode(method, args, bad_timestamps):
    """Every video entry point rejects zero or two timestamp modes before doing any work."""
    ds = MagicMock()
    with pytest.raises(ValueError, match="'start' or 'frame_timestamps'"):
        getattr(Dataset, method)(ds, *args, channel="c", **bad_timestamps)


@pytest.mark.parametrize(
    ("method", "kwargs"),
    [("add_video_from_io", {"start": 0}), ("add_mcap_video_from_io", {"topic": "/t"})],
    ids=["video", "mcap"],
)
def test_video_from_io_entry_points_reject_text_streams(method, kwargs):
    """Both from-io video entry points reject text-mode streams before uploading."""
    ds = MagicMock()
    with pytest.raises(TypeError, match="binary mode"):
        getattr(Dataset, method)(ds, io.StringIO("x"), "v", channel="c", **kwargs)


def test_add_video_from_io_submits_video_v2_ingest(
    mock_dataset: Dataset, mock_clients: MagicMock, video_row: files_pb.DatasetFile
) -> None:
    """The real IngestRequest handed to ingest carries the manifest arm, channel, tags, source, and target."""
    ingest_endpoint = mock_clients.ingest.ingest
    ingest_endpoint.return_value = _video_response(video_row.id)
    mock_clients.dataset_files.GetDatasetFile.return_value = files_pb.GetDatasetFileResponse(dataset_file=video_row)
    with patch("nominal.core.dataset.upload_multipart_io", return_value="s3://bucket/front.mp4"):
        result = mock_dataset.add_video_from_io(
            io.BytesIO(b"data"),
            "front.mp4",
            channel="camera/front",
            start=123,
            tags={"vehicle": "alpha"},
        )

    _auth, request = ingest_endpoint.call_args[0]
    opts = request.options.video_v2
    assert opts is not None
    assert opts.channel == "camera/front"
    assert opts.tags == {"vehicle": "alpha"}
    assert opts.source.s3.path == "s3://bucket/front.mp4"
    assert opts.target.existing.dataset_rid == "test-rid"
    assert opts.timestamp_manifest.no_manifest is not None
    assert opts.over_write_segments is None  # overwrite_overlapping=False maps to an absent field
    assert isinstance(result, VideoDatasetFile)
    assert result.id == video_row.id


def test_add_mcap_video_rejects_non_mcap_path(tmp_path):
    """A non-.mcap path raises locally instead of uploading under an mcap name."""
    ds = MagicMock()
    f = tmp_path / "front.mp4"
    f.write_bytes(b"\x00")
    with pytest.raises(ValueError, match="must end in"):
        Dataset.add_mcap_video(ds, str(f), channel="cam", topic="/t")
    ds.add_mcap_video_from_io.assert_not_called()


def test_list_video_files_yields_only_video_subtypes():
    """list_video_files filters mixed dataset files down to the video subtype."""
    ds = MagicMock()
    video = MagicMock(spec=VideoDatasetFile)
    plain = MagicMock()
    ds.list_files.return_value = [video, plain, video]
    result = list(Dataset.list_video_files(ds, successful_only=False))
    assert result == [video, video]
    ds.list_files.assert_called_once_with(successful_only=False)


def test_get_video_file_raises_type_error_for_non_video():
    """get_video_file refuses to hand back a non-video file as a video handle."""
    ds = MagicMock()
    ds.get_dataset_file.return_value = MagicMock()  # not a VideoDatasetFile
    with pytest.raises(TypeError, match="not a video dataset file"):
        Dataset.get_video_file(ds, "file-1")


@pytest.mark.parametrize("filename", ["records.parquet", "records.csv", "records.jsonl", "records"])
def test_add_avro_stream_rejects_non_avro_extensions(mock_dataset: Dataset, tmp_path, filename: str) -> None:
    """A wrong extension fails before any bytes are uploaded, matching the other add_* methods."""
    path = tmp_path / filename
    path.write_bytes(b"not avro")

    with pytest.raises(ValueError, match="avro-stream path"):
        mock_dataset.add_avro_stream(path)

    mock_dataset._clients.upload.assert_not_called()


@pytest.mark.parametrize(
    ("filename", "expected_extension"),
    [("records.avro", ".avro"), ("records.avro.gz", ".avro.gz")],
)
def test_add_avro_stream_uploads_with_the_resolved_file_type(
    mock_dataset: Dataset, tmp_path, filename: str, expected_extension: str
) -> None:
    """A gzipped stream uploads described as .avro.gz, not as plain .avro."""
    path = tmp_path / filename
    path.write_bytes(b"avro")

    with patch("nominal.core.dataset.upload_multipart_file", return_value="s3://path") as upload:
        with patch.object(Dataset, "_handle_ingest_response"):
            mock_dataset.add_avro_stream(path)

    assert upload.call_args.kwargs["file_type"].extension == expected_extension


def test_add_avro_stream_accepts_tags_and_an_epoch_string_literal(mock_dataset: Dataset, tmp_path) -> None:
    """The avro request's options carry the merged tags and the converted numeric timestamp type."""
    path = tmp_path / "records.avro"
    path.write_bytes(b"avro")

    with patch("nominal.core.dataset.upload_multipart_file", return_value="s3://path"):
        with patch.object(Dataset, "_handle_ingest_response"):
            mock_dataset.add_avro_stream(path, timestamp_type="epoch_microseconds", tags={"vehicle": "v1"})

    # ingest() is called positionally as (auth_header, request).
    (_, request) = mock_dataset._clients.ingest.ingest.call_args.args
    avro_opts = request.options.avro_stream
    assert avro_opts.additional_file_tags == {"vehicle": "v1"}
    assert avro_opts.timestamp_type.epoch.time_unit.value == "MICROSECONDS"


class _StubWrapper(_DatasetScopeIngestMixin):
    """The wrapper with scope resolution stubbed: what is under test is the delegation, not lookup."""

    def _get_dataset_scope(self, data_scope_name):
        raise NotImplementedError


def test_data_scope_avro_stream_merges_scope_tags() -> None:
    """Avro ingest carries tags now, so a tagged scope no longer blocks the file; caller tags win on collision."""
    dataset = MagicMock()
    scope_tags = {"vehicle": "v1", "run": "scope-run"}
    with patch.object(_StubWrapper, "_get_dataset_scope", return_value=(dataset, scope_tags)):
        _StubWrapper().add_avro_stream("scope", "records.avro", tags={"run": "r1"})

    dataset.add_avro_stream.assert_called_once_with(
        "records.avro", timestamp_type=None, tags={"vehicle": "v1", "run": "r1"}
    )


def test_data_scope_avro_stream_forwards_the_timestamp_type() -> None:
    """The scope wrapper is a passthrough for the timestamp type, not a second policy layer."""
    dataset = MagicMock()
    with patch.object(_StubWrapper, "_get_dataset_scope", return_value=(dataset, {})):
        _StubWrapper().add_avro_stream("scope", "records.avro", timestamp_type="epoch_microseconds")

    assert dataset.add_avro_stream.call_args.kwargs["timestamp_type"] == "epoch_microseconds"


def test_data_scope_journal_json_forwards_the_timestamp_pair() -> None:
    """The journal wrapper forwards both halves of the pair untouched."""
    dataset = MagicMock()
    with patch.object(_StubWrapper, "_get_dataset_scope", return_value=(dataset, {})):
        _StubWrapper().add_journal_json(
            "scope", "logs.jsonl", channel="events", timestamp_column="ts", timestamp_type="epoch_microseconds"
        )

    dataset.add_journal_json.assert_called_once_with(
        "logs.jsonl", channel="events", timestamp_column="ts", timestamp_type="epoch_microseconds"
    )


def test_data_scope_journal_json_still_refuses_a_tagged_scope() -> None:
    """Journal ingest carries no tags, so a tagged scope must keep failing rather than lose them."""
    dataset = MagicMock()
    with patch.object(_StubWrapper, "_get_dataset_scope", return_value=(dataset, {"vehicle": "v1"})):
        with pytest.raises(RuntimeError, match="would not get"):
            _StubWrapper().add_journal_json("scope", "logs.jsonl")

    dataset.add_journal_json.assert_not_called()


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"timestamp_column": "ts"}, id="column-without-type"),
        pytest.param({"timestamp_type": "epoch_microseconds"}, id="type-without-column"),
    ],
)
def test_data_scope_journal_json_rejects_a_half_pair_before_resolving_the_scope(kwargs) -> None:
    """A mispaired call fails on its own arguments, without a round trip to resolve the data scope."""
    with patch.object(_StubWrapper, "_get_dataset_scope") as get_scope:
        with pytest.raises(ValueError, match="pass both"):
            _StubWrapper().add_journal_json("scope", "logs.jsonl", **kwargs)

    get_scope.assert_not_called()


def test_nominal_url_uses_the_current_datasets_route(mock_dataset, mock_clients):
    """Dataset pages live under /datasets/, not the legacy /data-sources/ route."""
    mock_clients.app_base_url = "https://app.nominal.test"
    mock_clients.resolve_default_workspace_rid.return_value = "ri.workspace.test"

    assert mock_dataset.nominal_url == "https://app.nominal.test/w/ri.workspace.test/datasets/test-rid"
