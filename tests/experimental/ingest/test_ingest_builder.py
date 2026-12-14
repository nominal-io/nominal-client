from __future__ import annotations

import dataclasses
import json
import logging
import pathlib
from concurrent.futures import Future
from datetime import UTC, datetime
from typing import Any, Callable, Iterator
from unittest.mock import MagicMock, patch

import grpc
import pytest

from nominal import ts
from nominal.core import ContainerizedExtractor, ExtractorArgument, IngestionJobStatus, NominalClient
from nominal.core.filetype import FileType
from nominal.exceptions import NominalError, NominalIngestError, NominalIngestUploadFailed, NominalUnavailableError
from nominal.experimental.drives import DownloadAvailability, DriveFileRevision, DriveFileState
from nominal.experimental.ingest._ingest_builder import IngestBuilder, MultipartUploader
from nominal.protos.ingest.v2 import containerized_extractor_pb2, ingest_service_pb2
from nominal.protos.ingestjobs.v1 import ingest_jobs_pb2
from nominal.protos.registry.v2 import registry_pb2

WriteFile = Callable[[str, int], pathlib.Path]


class FakeUploader:
    """Stands in for MultipartUploader: every enqueued file settles immediately.

    Records how its context manager was left, because the builder relies on an exception
    escaping the `with` block to trigger the uploader's cancelling shutdown.
    """

    def __init__(self, results: dict[str, object]) -> None:
        """Take the outcome each file name settles with: a location string or an exception.

        Files not named in `results` — generated manifest files have random names — settle
        with a location derived from their own name.
        """
        self.results = results
        self.enqueued: list[pathlib.Path] = []
        self.enqueued_contents: list[bytes] = []  # captured at enqueue: temp files die at submit
        self.exit_exc_type: type[BaseException] | None = None

    def enqueue_file(
        self,
        path: pathlib.Path,
        *,
        file_type: FileType | None = None,
        name: str | None = None,
        part_size: int | None = None,
    ) -> Future[str]:
        self.enqueued.append(path)
        self.enqueued_contents.append(path.read_bytes())
        fut: Future[str] = Future()
        outcome = self.results.get(path.name, f"s3://bucket/{path.name}")
        if isinstance(outcome, BaseException):
            fut.set_exception(outcome)
        else:
            fut.set_result(str(outcome))
        return fut

    def __enter__(self) -> FakeUploader:
        """Enter the uploader context, exactly as the real uploader does."""
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc_value: Any, traceback: Any) -> None:
        """Record how the block was left; never suppress, so failures reach the caller."""
        self.exit_exc_type = exc_type


@pytest.fixture
def client(mock_clients: MagicMock) -> NominalClient:
    """Return a client with service responses for a successful submission and job lookup."""
    rid = "ri.ingest.test.ingest-job.submitted"
    mock_clients.ingest_v2.Ingest.return_value = ingest_service_pb2.IngestResponse(ingest_job_rid=rid)
    mock_clients.ingest_jobs.GetIngestJob.return_value = ingest_jobs_pb2.GetIngestJobResponse(
        ingest_job=ingest_jobs_pb2.IngestJob(rid=rid)
    )
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"
    return NominalClient(_clients=mock_clients)


@pytest.fixture
def one_file_builder(write_file: WriteFile, client: NominalClient) -> tuple[NominalClient, IngestBuilder]:
    """A builder holding one registered CSV."""
    builder = IngestBuilder(client, "ri.catalog.test.dataset").add_tabular_data(
        write_file("a.csv", 1), timestamp_column="ts", timestamp_type="epoch_seconds"
    )
    return client, builder


class TestSubmit:
    def test_submitted_items_carry_their_own_files_locations(
        self, write_file: WriteFile, client: NominalClient
    ) -> None:
        """Each item in the sent request holds the storage location of its own file, none other's.

        This is the invariant the whole builder exists to uphold: uploads and items can never
        desync, because every item is constructed directly from its own files' locations.
        """
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_tabular_data(write_file("a.csv", 1), timestamp_column="ts", timestamp_type="epoch_seconds")
        builder.add_tabular_data(write_file("b.csv", 1), timestamp_column="ts", timestamp_type="epoch_seconds")

        with patch.object(
            MultipartUploader,
            "create",
            autospec=True,
            return_value=FakeUploader({"a.csv": "s3://bucket/a", "b.csv": "s3://bucket/b"}),
        ):
            builder.submit()

        (request,) = client._clients.ingest_v2.Ingest.call_args.args
        assert [item.file.source.s3.path for item in request.items] == ["s3://bucket/a", "s3://bucket/b"]

    def test_the_same_path_registered_twice_uploads_twice(self, write_file: WriteFile, client: NominalClient) -> None:
        """Two registrations of one path are independent uploads and independent items."""
        path = write_file("a.csv", 1)
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_tabular_data(path, timestamp_column="ts", timestamp_type="epoch_seconds")
        builder.add_tabular_data(path, timestamp_column="ts", timestamp_type="epoch_seconds")
        fake = FakeUploader({"a.csv": "s3://bucket/a"})

        with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
            builder.submit()

        assert len(fake.enqueued) == 2
        (request,) = client._clients.ingest_v2.Ingest.call_args.args
        assert [item.file.source.s3.path for item in request.items] == ["s3://bucket/a", "s3://bucket/a"]

    def test_video_with_start_sends_a_starting_timestamp(self, write_file: WriteFile, client: NominalClient) -> None:
        """A start-timestamped video item carries its source, channel, and first-frame instant."""
        start = datetime(2026, 7, 26, 6, 0, tzinfo=UTC)
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_video(write_file("cam.mp4", 1), channel="camera.front", start=start)

        with patch.object(
            MultipartUploader, "create", autospec=True, return_value=FakeUploader({"cam.mp4": "s3://bucket/cam"})
        ):
            builder.submit()

        (request,) = client._clients.ingest_v2.Ingest.call_args.args
        video = request.items[0].video
        assert video.source.s3.path == "s3://bucket/cam"
        assert video.ingest.channel == "camera.front"
        assert video.ingest.timestamp_manifest.no_manifest.starting_timestamp.seconds == int(start.timestamp())

    def test_video_frame_timestamps_upload_as_a_manifest_alongside(
        self, write_file: WriteFile, client: NominalClient
    ) -> None:
        """Per-frame timestamps ride along as a generated JSON manifest linked to the video item."""
        fake = FakeUploader({"cam.mp4": "s3://bucket/cam"})
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_video(write_file("cam.mp4", 1), channel="camera.front", frame_timestamps=[1, 2, 3])

        with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
            builder.submit()

        _video_path, manifest_path = fake.enqueued
        assert json.loads(fake.enqueued_contents[1]) == [1, 2, 3]  # what the manifest carried when uploaded
        (request,) = client._clients.ingest_v2.Ingest.call_args.args
        manifest = request.items[0].video.ingest.timestamp_manifest
        assert [s.s3.path for s in manifest.timestamp_manifest_files.sources] == [f"s3://bucket/{manifest_path.name}"]
        assert not manifest_path.exists()  # the generated temp manifest is deleted once uploads finish

    def test_a_failed_submit_names_every_settled_failure_per_file(
        self, write_file: WriteFile, client: NominalClient
    ) -> None:
        """The atomic failure is a group whose members name each failed file and chain its cause."""
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        for name in ("a.csv", "b.csv", "c.csv"):
            builder.add_tabular_data(write_file(name, 1), timestamp_column="ts", timestamp_type="epoch_seconds")
        fake = FakeUploader({"a.csv": RuntimeError("a broke"), "c.csv": RuntimeError("c broke")})

        with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
            with pytest.raises(NominalIngestUploadFailed) as excinfo:
                builder.submit()

        assert {str(member.__cause__) for member in excinfo.value.exceptions} == {"a broke", "c broke"}
        member_text = " ".join(str(member) for member in excinfo.value.exceptions)
        assert "a.csv" in member_text and "c.csv" in member_text  # each member names its file
        client._clients.ingest_v2.Ingest.assert_not_called()

    def test_a_failed_submit_still_deletes_the_generated_manifest(self, write_file: WriteFile) -> None:
        """A builder-generated manifest must not outlive a failed submit — the builder is single-use."""
        builder = IngestBuilder(MagicMock(), "ri.catalog.test.dataset")
        builder.add_video(write_file("cam.mp4", 1), channel="camera.front", frame_timestamps=[1, 2, 3])
        fake = FakeUploader({"cam.mp4": RuntimeError("boom")})

        with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
            with pytest.raises(NominalIngestUploadFailed):
                builder.submit()

        _video_path, manifest_path = fake.enqueued
        assert not manifest_path.exists()

    @pytest.mark.parametrize("csv_name", ["a.csv", "a.csv.gz"])
    def test_tabular_dispatches_on_extension(self, write_file: WriteFile, csv_name: str, client: NominalClient) -> None:
        """One method handles both tabular formats: the extension picks the wire options."""
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_tabular_data(write_file(csv_name, 1), timestamp_column="ts", timestamp_type="epoch_seconds")
        builder.add_tabular_data(write_file("b.parquet", 1), timestamp_column="ts", timestamp_type="epoch_seconds")

        with patch.object(MultipartUploader, "create", autospec=True, return_value=FakeUploader({})):
            builder.submit()

        (request,) = client._clients.ingest_v2.Ingest.call_args.args
        assert request.items[0].file.ingest.HasField("csv")
        assert request.items[1].file.ingest.HasField("parquet")

    def test_tabular_rejects_a_non_tabular_path(self, write_file: WriteFile) -> None:
        """A non-tabular extension fails at registration, before any upload."""
        builder = IngestBuilder(MagicMock(), "ri.catalog.test.dataset")
        with pytest.raises(ValueError, match="tabular"):
            builder.add_tabular_data(write_file("cam.mp4", 1), timestamp_column="ts", timestamp_type="epoch_seconds")

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            pytest.param({}, "exactly one", id="neither"),
            pytest.param({"start": 0, "frame_timestamps": [1]}, "exactly one", id="both"),
            pytest.param({"frame_timestamps": []}, "at least one timestamp", id="empty-frame-timestamps"),
        ],
    )
    def test_video_requires_exactly_one_usable_timestamp_source(
        self, write_file: WriteFile, kwargs: dict[str, Any], message: str
    ) -> None:
        """A video needs a start instant or non-empty per-frame timestamps — exactly one, never both."""
        builder = IngestBuilder(MagicMock(), "ri.catalog.test.dataset")
        with pytest.raises(ValueError, match=message):
            builder.add_video(write_file("cam.mp4", 1), channel="camera.front", **kwargs)

    def test_video_rejects_a_non_video_path_before_uploading(self, write_file: WriteFile) -> None:
        """A non-video path fails at registration, not after uploading a possibly-huge wrong file."""
        builder = IngestBuilder(MagicMock(), "ri.catalog.test.dataset")
        with pytest.raises(ValueError, match="video path"):
            builder.add_video(write_file("readings.csv", 1), channel="camera.front", start=0)

    def test_empty_submit_leaves_builder_usable(self, client: NominalClient, drive_revision: DriveFileRevision) -> None:
        """Submitting an empty builder still lets the caller add an item and submit it once."""
        builder = IngestBuilder(client, "dataset")
        with pytest.raises(ValueError, match="no files"):
            builder.submit()

        builder.add_csv(drive_revision, "time", "epoch_seconds").submit()
        client._clients.ingest_v2.Ingest.assert_called_once()

    def test_a_second_submit_raises_instead_of_reingesting(
        self, one_file_builder: tuple[NominalClient, IngestBuilder]
    ) -> None:
        """Builders are single-use: re-submitting would re-upload and double-ingest every item."""
        client, builder = one_file_builder

        with patch.object(
            MultipartUploader, "create", autospec=True, return_value=FakeUploader({"a.csv": "s3://bucket/a"})
        ):
            builder.submit()
            with pytest.raises(NominalIngestError, match="single-use"):
                builder.submit()

        client._clients.ingest_v2.Ingest.assert_called_once()

    def test_a_failed_submit_also_consumes_the_builder(
        self, one_file_builder: tuple[NominalClient, IngestBuilder]
    ) -> None:
        """Even a failed trigger may have committed server-side, so no retry path exists."""
        client, builder = one_file_builder

        with patch.object(
            MultipartUploader, "create", autospec=True, return_value=FakeUploader({"a.csv": RuntimeError("boom")})
        ):
            with pytest.raises(NominalIngestUploadFailed):
                builder.submit()
            with pytest.raises(NominalIngestError, match="single-use"):
                builder.submit()

        client._clients.ingest_v2.Ingest.assert_not_called()

    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [
            pytest.param({}, ts.Epoch("nanoseconds"), id="default-is-the-canonical-schema"),
            pytest.param({"timestamp_type": "epoch_microseconds"}, ts.Epoch("microseconds"), id="epoch-literal"),
            pytest.param(
                {"timestamp_type": ts.Relative("seconds", start=0)},
                ts.Relative("seconds", start=0),
                id="relative",
            ),
        ],
    )
    def test_avro_item_carries_the_declared_timestamp_type(
        self, write_file: WriteFile, kwargs: dict[str, Any], expected: ts.TypedTimestampType, client: NominalClient
    ) -> None:
        """An avro item always carries timestamp metadata, defaulting to the canonical schema's reading."""
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_avro_stream(write_file("records.avro", 1), **kwargs)

        with patch.object(
            MultipartUploader, "create", autospec=True, return_value=FakeUploader({"records.avro": "s3://bucket/a"})
        ):
            builder.submit()

        (request,) = client._clients.ingest_v2.Ingest.call_args.args
        metadata = request.items[0].file.ingest.timestamp_metadata
        assert metadata.column == "timestamps"
        assert ts._proto_timestamp_type_to_typed_timestamp_type(metadata.type) == expected

    @pytest.mark.parametrize(
        "timestamp_type",
        [
            pytest.param("epoch_microseconds", id="epoch-literal"),
            pytest.param(ts.Epoch("nanoseconds"), id="epoch"),
            pytest.param(ts.Relative("seconds", start=0), id="relative"),
        ],
    )
    def test_log_item_accepts_any_numeric_timestamp_type(
        self, write_file: WriteFile, timestamp_type: ts._AnyNumericTimestampType, client: NominalClient
    ) -> None:
        """Log timestamps are read as numbers, so every numeric type -- including relative -- works."""
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_journal_json(write_file("logs.jsonl", 1), timestamp_column="ts", timestamp_type=timestamp_type)

        with patch.object(
            MultipartUploader, "create", autospec=True, return_value=FakeUploader({"logs.jsonl": "s3://bucket/a"})
        ):
            builder.submit()

        (request,) = client._clients.ingest_v2.Ingest.call_args.args
        metadata = request.items[0].log.timestamp_metadata
        assert metadata.column == "ts"
        assert ts._proto_timestamp_type_to_typed_timestamp_type(metadata.type) == ts._to_typed_timestamp_type(
            timestamp_type
        )

    @pytest.mark.parametrize(
        "timestamp_type",
        [
            pytest.param("iso_8601", id="iso8601"),
            pytest.param(ts.Custom("yyyy-DDD HH:mm:ss"), id="custom"),
        ],
    )
    def test_log_item_rejects_string_format_timestamp_types(self, write_file: WriteFile, timestamp_type: Any) -> None:
        """A string-format type cannot describe a numeric log timestamp, so it fails at the call."""
        builder = IngestBuilder(MagicMock(), "ri.catalog.test.dataset")

        with pytest.raises(ValueError, match="must be numeric"):
            builder.add_journal_json(write_file("logs.jsonl", 1), timestamp_column="ts", timestamp_type=timestamp_type)


class TestSubmitAllowPartial:
    def test_failed_items_are_pruned_and_the_rest_ingest(
        self, write_file: WriteFile, caplog: pytest.LogCaptureFixture, client: NominalClient
    ) -> None:
        """With allow_partial, a failed file drops its item — logged — and the survivors ingest."""
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_tabular_data(write_file("good.csv", 1), timestamp_column="ts", timestamp_type="epoch_seconds")
        builder.add_tabular_data(write_file("bad.csv", 1), timestamp_column="ts", timestamp_type="epoch_seconds")
        fake = FakeUploader({"good.csv": "s3://bucket/good", "bad.csv": RuntimeError("disk on fire")})

        with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
            with caplog.at_level(logging.ERROR):
                builder.submit(allow_partial=True)

        (request,) = client._clients.ingest_v2.Ingest.call_args.args
        assert [item.file.source.s3.path for item in request.items] == ["s3://bucket/good"]
        assert "bad.csv" in caplog.text  # the dropped file is reported, per the deliberate log-only contract

    def test_a_multi_file_item_is_pruned_whole(
        self, write_file: WriteFile, caplog: pytest.LogCaptureFixture, client: NominalClient
    ) -> None:
        """An item with one failed file must not ingest half-armed: every sibling drops with it."""
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_containerized(
            extractor="ri.extractor.test",
            sources={"input_a": write_file("ok.abc", 1), "input_b": write_file("broken.abc", 1)},
        )
        builder.add_tabular_data(write_file("good.csv", 1), timestamp_column="ts", timestamp_type="epoch_seconds")
        fake = FakeUploader({"broken.abc": RuntimeError("boom"), "good.csv": "s3://bucket/good"})

        with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
            with caplog.at_level(logging.WARNING):
                builder.submit(allow_partial=True)

        (request,) = client._clients.ingest_v2.Ingest.call_args.args
        assert len(request.items) == 1  # only the tabular item survived
        assert request.items[0].file.source.s3.path == "s3://bucket/good"
        assert "ok.abc" in caplog.text  # the uploaded-but-dropped sibling is called out

    def test_all_files_failing_raises_even_with_allow_partial(
        self, write_file: WriteFile, client: NominalClient
    ) -> None:
        """There is no partial job to trigger when nothing uploaded — that is still an error."""
        builder = IngestBuilder(client, "ri.catalog.test.dataset")
        builder.add_tabular_data(write_file("a.csv", 1), timestamp_column="ts", timestamp_type="epoch_seconds")
        fake = FakeUploader({"a.csv": RuntimeError("boom")})

        with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
            with pytest.raises(NominalIngestUploadFailed):
                builder.submit(allow_partial=True)

        client._clients.ingest_v2.Ingest.assert_not_called()


@pytest.fixture
def empty_builder(client: NominalClient) -> Iterator[tuple[NominalClient, IngestBuilder]]:
    """Provide an empty builder whose uploads complete without network access."""
    with patch.object(MultipartUploader, "create", autospec=True, return_value=FakeUploader({})):
        yield client, IngestBuilder(client, "ri.catalog.test.dataset")


@pytest.mark.parametrize(
    "rows",
    [
        {},
        {"header_row": None, "data_row": None, "units_row": None},
        {"header_row": 1},
        {"header_row": 2, "data_row": 4, "units_row": 3},
        # Forward representable values unchanged; the backend owns CSV row validation.
        {"header_row": 0, "data_row": -1, "units_row": 0},
    ],
)
def test_csv_row_options_are_forwarded(
    write_file: WriteFile, empty_builder: tuple[NominalClient, IngestBuilder], rows: dict[str, int | None]
) -> None:
    """CSV row selections reach ingestion unchanged, with omitted or None values left unset."""
    client, builder = empty_builder
    builder.add_csv(write_file("records.csv", 1), "time", "epoch_seconds", **rows).submit()
    (request,) = client._clients.ingest_v2.Ingest.call_args.args
    options = request.items[0].file.ingest
    for name in ("header_row", "data_row", "units_row"):
        assert options.csv.HasField(name) == (rows.get(name) is not None)
        if rows.get(name) is not None:
            assert getattr(options.csv, name) == rows[name]


@pytest.mark.parametrize("suffix", [".csv", ".parquet"])
def test_tabular_options_are_copied_at_registration(
    write_file: WriteFile, empty_builder: tuple[NominalClient, IngestBuilder], suffix: str
) -> None:
    """Changing caller-owned mappings after registration does not change the file's ingest options."""
    client, builder = empty_builder
    units = {"speed": "m/s"}
    tag_columns = {"source": "device"}
    overrides = {"speed": "velocity"}
    tags = {"run": "r1"}
    builder.add_tabular_data(
        write_file("records" + suffix, 1),
        "time",
        "epoch_seconds",
        units=units,
        tag_columns=tag_columns,
        channel_name_overrides=overrides,
        tags=tags,
    )
    units.clear()
    tag_columns.clear()
    overrides.clear()
    tags.clear()
    builder.submit()
    (request,) = client._clients.ingest_v2.Ingest.call_args.args
    item = request.items[0]
    options = item.file.ingest
    assert dict(options.units) == {"speed": "m/s"}
    assert dict(getattr(options, options.WhichOneof("ingest")).format.wide.tag_columns) == {"source": "device"}
    assert dict(options.channel_name_overrides) == {"speed": "velocity"}
    assert dict(item.tags) == {"run": "r1"}


@pytest.mark.parametrize(
    "suffix,archive",
    [
        (".parquet", False),
        (".parquet.gz", False),
        (".parquet.tar", True),
        (".parquet.tar.gz", True),
        (".parquet.zip", True),
    ],
)
def test_parquet_archive_detection(
    write_file: WriteFile, empty_builder: tuple[NominalClient, IngestBuilder], suffix: str, archive: bool
) -> None:
    """Parquet archive extensions request archive ingestion; ordinary Parquet files do not."""
    client, builder = empty_builder
    builder.add_parquet(write_file("records" + suffix, 1), "time", "epoch_seconds").submit()
    (request,) = client._clients.ingest_v2.Ingest.call_args.args
    options = request.items[0].file.ingest
    assert options.WhichOneof("ingest") == "parquet"
    assert options.parquet.is_archive == archive


def test_add_csv_rejects_parquet(empty_builder: tuple[NominalClient, IngestBuilder]) -> None:
    """Registering a Parquet file as CSV fails before uploading it."""
    _, builder = empty_builder
    with pytest.raises(ValueError, match="CSV") as exc:
        builder.add_csv("data.parquet", "time", "epoch_seconds")
    assert ".csv.gz" in str(exc.value)


def test_add_parquet_rejects_csv(empty_builder: tuple[NominalClient, IngestBuilder]) -> None:
    """Registering a CSV file as Parquet fails before uploading it."""
    _, builder = empty_builder
    with pytest.raises(ValueError, match="Parquet") as exc:
        builder.add_parquet("data.csv", "time", "epoch_seconds")
    assert ".parquet.zip" in str(exc.value)


@pytest.fixture
def drive_revision() -> DriveFileRevision:
    """An active managed revision whose path does not exist locally."""
    return DriveFileRevision(
        rid="ri.file-store.test.file-revision.original",
        file_rid="ri.file-store.test.file.source",
        path="campaign/data.csv",
        size_bytes=10,
        state=DriveFileState.ACTIVE,
        download_availability=DownloadAvailability.AVAILABLE,
        created_at=None,
        created_by_rid=None,
        _drive_rid="ri.file-store.test.drive.source",
        _clients=MagicMock(),
    )


def test_submit_returns_job_before_reading_truncated_origins(
    drive_revision: DriveFileRevision, client: NominalClient, mock_clients: MagicMock
) -> None:
    """Submission returns the accepted job before its full origin list is read."""
    rid = mock_clients.ingest_v2.Ingest.return_value.ingest_job_rid
    service = mock_clients.ingest_jobs
    service.GetIngestJob.return_value = ingest_jobs_pb2.GetIngestJobResponse(
        ingest_job=ingest_jobs_pb2.IngestJob(
            rid=rid,
            status=ingest_jobs_pb2.INGEST_JOB_STATUS_QUEUED,
            origins=ingest_jobs_pb2.IngestJobOrigins(paths=["first"], truncated=True),
        )
    )
    builder = IngestBuilder(client, "dataset")

    job = builder.add_csv(drive_revision, "time", "epoch_seconds").submit()

    assert job.rid == rid
    assert job.status is IngestionJobStatus.QUEUED
    service.ListIngestJobOrigins.assert_not_called()
    service.ListIngestJobOrigins.return_value = ingest_jobs_pb2.ListIngestJobOriginsResponse(paths=["first", "last"])
    assert job.list_origin_files() == ("first", "last")


def test_submit_reports_accepted_rid_when_job_lookup_fails(
    drive_revision: DriveFileRevision, client: NominalClient, mock_clients: MagicMock, fake_rpc_error
) -> None:
    """A metadata outage after submission leaves the caller a RID to look up."""
    rid = mock_clients.ingest_v2.Ingest.return_value.ingest_job_rid
    mock_clients.ingest_jobs.GetIngestJob.side_effect = fake_rpc_error(grpc.StatusCode.UNAVAILABLE)
    builder = IngestBuilder(client, "dataset").add_csv(drive_revision, "time", "epoch_seconds")

    with pytest.raises(NominalError) as caught:
        builder.submit()

    assert any(rid in note for note in caught.value.__notes__)
    mock_clients.ingest_v2.Ingest.assert_called_once()


@pytest.mark.parametrize("state", [DriveFileState.ACTIVE, DriveFileState.UNKNOWN])
def test_drive_revision_bypasses_upload(
    drive_revision: DriveFileRevision, state: DriveFileState, client: NominalClient
) -> None:
    """Active and unknown revisions reach the service by RID without uploading their content."""
    drive_revision = dataclasses.replace(drive_revision, state=state)
    builder = IngestBuilder(client, "dataset", tags={"campaign": "test"})
    builder.add_tabular_data(drive_revision, "time", "epoch_seconds", tags={"sensor": "pressure"})
    with patch.object(MultipartUploader, "create", autospec=True) as upload:
        builder.submit()
    upload.assert_not_called()
    (request,) = client._clients.ingest_v2.Ingest.call_args.args
    assert request.items[0].file.source.file_store.file_revision_rid == drive_revision.rid
    assert request.items[0].file.ingest.timestamp_metadata.column == "time"
    assert request.items[0].file.ingest.HasField("csv")
    assert dict(request.tags) == {"campaign": "test"}
    assert dict(request.items[0].tags) == {"sensor": "pressure"}


@pytest.mark.parametrize("allow_partial", [False, True])
def test_mixed_sources_preserve_upload_failure_policy(
    drive_revision: DriveFileRevision, write_file: WriteFile, allow_partial: bool, client: NominalClient
) -> None:
    """Local upload failures either block the whole job or leave remote-only items eligible."""
    builder = IngestBuilder(client, "dataset")
    builder.add_csv(drive_revision, "time", "epoch_seconds")
    local = write_file("failed.csv", 1)
    builder.add_containerized("extractor", {"remote": drive_revision, "local": local})
    fake = FakeUploader({"failed.csv": OSError("upload failed")})
    with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
        if allow_partial:
            builder.submit(allow_partial=True)
            (request,) = client._clients.ingest_v2.Ingest.call_args.args
            assert len(request.items) == 1
            assert request.items[0].file.source.file_store.file_revision_rid == drive_revision.rid
        else:
            with pytest.raises(NominalIngestUploadFailed):
                builder.submit()
            client._clients.ingest_v2.Ingest.assert_not_called()
    assert fake.enqueued == [local]


def test_containerized_sources_and_arguments(
    drive_revision: DriveFileRevision, write_file: WriteFile, client: NominalClient
) -> None:
    """Keep named local and remote inputs, and snapshot typed arguments before submission."""
    local = write_file("local.csv", 1)
    response = containerized_extractor_pb2.GetContainerizedExtractorResponse()
    response.extractor.active_container_image.SetInParent()
    client._clients.containerized_extractor.GetContainerizedExtractor.return_value = response
    arguments: dict[str, ExtractorArgument] = {
        "text": " FALSE 001 ",
        "enabled": False,
        "count": 0,
        "scale": 1.25,
    }
    builder = IngestBuilder(client, "dataset").add_containerized(
        "extractor", {"remote": drive_revision, "local": local}, arguments=arguments
    )
    arguments.clear()
    fake = FakeUploader({})
    with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
        builder.submit()
    (request,) = client._clients.ingest_v2.Ingest.call_args.args
    assert dict(request.items[0].containerized.arguments) == {
        "text": " FALSE 001 ",
        "enabled": "false",
        "count": "0",
        "scale": "1.25",
    }
    sources = request.items[0].containerized.sources
    assert sources["remote"].file_store.file_revision_rid == drive_revision.rid
    assert sources["local"].s3.path == "s3://bucket/local.csv"
    assert fake.enqueued == [local]


def test_drive_video_uploads_only_generated_manifest(drive_revision: DriveFileRevision, client: NominalClient) -> None:
    """Remote video content can be paired with a locally generated timestamp manifest."""
    revision = dataclasses.replace(drive_revision, path="camera.mp4")
    builder = IngestBuilder(client, "dataset").add_video(revision, channel="camera", frame_timestamps=[1, 2, 3])
    fake = FakeUploader({})
    with patch.object(MultipartUploader, "create", autospec=True, return_value=fake):
        builder.submit()
    (request,) = client._clients.ingest_v2.Ingest.call_args.args
    video = request.items[0].video
    assert video.source.file_store.file_revision_rid == revision.rid
    assert len(fake.enqueued) == 1
    assert video.ingest.timestamp_manifest.timestamp_manifest_files.sources[0].HasField("s3")
    assert not fake.enqueued[0].exists()


def test_removal_revision_rejected_before_submission(drive_revision: DriveFileRevision, client: NominalClient) -> None:
    """A removal revision has no content to ingest and fails during registration."""
    builder = IngestBuilder(client, "dataset")
    with pytest.raises(ValueError, match="removal revision"):
        builder.add_csv(dataclasses.replace(drive_revision, state=DriveFileState.REMOVED), "time", "epoch_seconds")
    client._clients.ingest_v2.Ingest.assert_not_called()


def test_drive_sources_across_ingest_formats(drive_revision: DriveFileRevision, client: NominalClient) -> None:
    """Each supported non-CSV format serializes a revision without creating local uploads."""
    builder = IngestBuilder(client, "dataset")
    builder.add_parquet(dataclasses.replace(drive_revision, path="data.parquet"), "time", "epoch_seconds")
    builder.add_avro_stream(dataclasses.replace(drive_revision, path="data.avro"))
    builder.add_mcap(dataclasses.replace(drive_revision, path="data.mcap"), include_topics=["/sensor"])
    builder.add_journal_json(dataclasses.replace(drive_revision, path="data.jsonl"), channel="logs")
    builder.add_ardupilot_dataflash(dataclasses.replace(drive_revision, path="data.bin"))
    with patch.object(MultipartUploader, "create", autospec=True) as upload:
        builder.submit()
    upload.assert_not_called()
    (request,) = client._clients.ingest_v2.Ingest.call_args.args
    sources = [
        request.items[0].file.source,
        request.items[1].file.source,
        request.items[2].mcap.source,
        request.items[3].log.source,
        request.items[4].dataflash.source,
    ]
    assert all(source.file_store.file_revision_rid == drive_revision.rid for source in sources)
    assert request.items[0].file.ingest.HasField("parquet")
    assert request.items[1].file.ingest.HasField("avro")


@pytest.mark.parametrize("allow_partial", [False, True])
def test_invalid_containerized_argument_stops_all_builder_uploads(
    client: NominalClient, write_file: WriteFile, allow_partial: bool
) -> None:
    """An external extractor cannot bypass validation of later items, even with partial uploads enabled."""
    external = containerized_extractor_pb2.GetContainerizedExtractorResponse()
    typed = containerized_extractor_pb2.GetContainerizedExtractorResponse()
    typed.extractor.active_container_image.parameters.add(
        environment_variable="STRIDE", type=registry_pb2.ParameterType(integer=registry_pb2.IntegerParameterType())
    )
    client._clients.containerized_extractor.GetContainerizedExtractor.side_effect = [external, typed]
    source = write_file("source.csv", 1)
    builder = IngestBuilder(client, "dataset").add_tabular_data(
        source, timestamp_column="ts", timestamp_type="epoch_seconds"
    )
    builder.add_containerized("external", {"SOURCE": source}, arguments={"STRIDE": 4})
    builder.add_containerized("extractor", {"SOURCE": source}, arguments={"STRIDE": "four"})
    with patch.object(
        MultipartUploader, "create", autospec=True, side_effect=AssertionError("upload started")
    ) as upload:
        with pytest.raises(ValueError, match="STRIDE.*integer"):
            builder.submit(allow_partial=allow_partial)
        with pytest.raises(NominalIngestError, match="single-use"):
            builder.submit()
    upload.assert_not_called()
    client._clients.ingest_v2.Ingest.assert_not_called()


def test_failed_extractor_lookup_consumes_builder_and_cleans_up_manifest(
    client: NominalClient, write_file: WriteFile, fake_rpc_error: Callable[[grpc.StatusCode], grpc.RpcError]
) -> None:
    """A transient lookup failure consumes the batch and removes only the generated file."""
    get = client._clients.containerized_extractor.GetContainerizedExtractor
    get.side_effect = fake_rpc_error(grpc.StatusCode.UNAVAILABLE)
    video = write_file("camera.mp4", 1)
    source = write_file("source.csv", 1)
    builder = IngestBuilder(client, "dataset").add_video(video, channel="camera", frame_timestamps=[1, 2])
    builder.add_containerized("extractor", {"SOURCE": source}, arguments={"STRIDE": 4})
    (manifest,) = builder._temp_files
    assert manifest.is_file()

    with patch.object(MultipartUploader, "create", autospec=True) as upload:
        with pytest.raises(NominalUnavailableError):
            builder.submit(allow_partial=True)
        with pytest.raises(NominalIngestError, match="single-use"):
            builder.submit()

    get.assert_called_once()
    upload.assert_not_called()
    client._clients.ingest_v2.Ingest.assert_not_called()
    assert not manifest.exists()
    assert video.is_file() and source.is_file()


def test_preflight_resolves_only_rids_with_arguments(client: NominalClient, drive_revision: DriveFileRevision) -> None:
    """Only a RID with arguments needs an active image lookup in the client's default workspace."""
    get = client._clients.containerized_extractor.GetContainerizedExtractor
    response = containerized_extractor_pb2.GetContainerizedExtractorResponse()
    response.extractor.active_container_image.SetInParent()
    get.return_value = response
    builder = IngestBuilder(client, "dataset")
    builder.add_containerized("no-arguments", {"SOURCE": drive_revision})
    builder.add_containerized("with-arguments", {"SOURCE": drive_revision}, arguments={"STRIDE": 3})
    get.assert_not_called()

    builder.submit()

    get.assert_called_once_with(
        containerized_extractor_pb2.GetContainerizedExtractorRequest(rid="with-arguments", workspace_rid="workspace")
    )


def test_external_extractor_forwards_arguments_without_a_registry_image(
    client: NominalClient, drive_revision: DriveFileRevision, caplog: pytest.LogCaptureFixture
) -> None:
    """An external extractor can run with arguments even when the lookup returns no active image."""
    get = client._clients.containerized_extractor.GetContainerizedExtractor
    get.return_value = containerized_extractor_pb2.GetContainerizedExtractorResponse(
        extractor=containerized_extractor_pb2.ContainerizedExtractor(rid="external", workspace_rid="workspace")
    )
    builder = IngestBuilder(client, "dataset")
    for stride in (2, 4):
        builder.add_containerized("external", {"SOURCE": drive_revision}, arguments={"STRIDE": stride})

    with caplog.at_level(logging.DEBUG, logger="nominal.experimental.ingest"):
        builder.submit()

    assert caplog.text.count("external has no active image") == 1
    assert "server-side validation" in caplog.text
    get.assert_called_once()
    (request,) = client._clients.ingest_v2.Ingest.call_args.args
    assert [dict(item.containerized.arguments) for item in request.items] == [{"STRIDE": "2"}, {"STRIDE": "4"}]


def test_preflight_uses_extractor_workspace_once(client: NominalClient, drive_revision: DriveFileRevision) -> None:
    """An extractor found in another workspace keeps that workspace when its active image is fetched."""
    response = containerized_extractor_pb2.GetContainerizedExtractorResponse()
    response.extractor.rid = "extractor"
    response.extractor.workspace_rid = "other-workspace"
    extractor = ContainerizedExtractor._from_proto(client._clients, response.extractor)
    response.extractor.active_container_image.SetInParent()
    get = client._clients.containerized_extractor.GetContainerizedExtractor
    get.return_value = response
    builder = IngestBuilder(client, "dataset")
    for stride in (2, 4):
        builder.add_containerized(extractor, {"SOURCE": drive_revision}, arguments={"STRIDE": stride})
    builder.submit()
    get.assert_called_once_with(
        containerized_extractor_pb2.GetContainerizedExtractorRequest(rid="extractor", workspace_rid="other-workspace")
    )
