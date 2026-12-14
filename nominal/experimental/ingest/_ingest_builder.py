"""Experimental builder for submitting many files as a single ingest job.

EXPERIMENTAL / UNSTABLE. This is backed by the in-development v2 gRPC IngestService,
whose caller-facing request contract is still changing and may break without notice.
It targets an existing dataset (the endpoint does not create datasets). Use at your own risk.

Build with an ``add_*`` method per file, then ``submit()``. Supported item kinds: tabular
(csv/parquet), avro stream, mcap, journald json, dataflash, video, and containerized extractors.

Point-cloud ingest is intentionally omitted: the v2 endpoint rejects it today.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from concurrent.futures import as_completed
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Mapping, Self, Sequence, Union, overload

from google.protobuf import timestamp_pb2

from nominal.core import ContainerImage, ContainerizedExtractor, Dataset, NominalClient
from nominal.core._types import PathLike
from nominal.core._utils.api_tools import rid_from_instance_or_string
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core.containerized_extractor import (
    ExtractorArgument,
    _get_containerized_extractor,
    _normalize_containerized_arguments,
)
from nominal.core.filetype import FileType, FileTypes
from nominal.core.ingestion_job import IngestionJob, _get_submitted_ingestion_job
from nominal.core.run import Run
from nominal.exceptions import NominalIngestError, NominalIngestUploadFailed
from nominal.experimental.drives import DriveFileRevision, DriveFileState
from nominal.experimental.ingest._multipart_uploader import MultipartUploader
from nominal.protos.ingest.v2 import (
    common_pb2,
    containerized_ingest_pb2,
    file_ingest_pb2,
    ingest_service_pb2,
    log_ingest_pb2,
    mcap_ingest_pb2,
    video_ingest_pb2,
)
from nominal.ts import (
    Epoch,
    IntegralNanosecondsUTC,
    Relative,
    _AnyNumericTimestampType,
    _AnyTimestampType,
    _SecondsNanos,
    _to_typed_timestamp_type,
    _validate_timestamp_pair,
)

# TODO(drake): add add_point_cloud once the backend accepts that item kind.

logger = logging.getLogger(__name__)


@dataclass(frozen=True, eq=False)
class _PendingFile:
    """One file to upload: its local path and the type it should be stored as.

    Compared by identity, never by value: every registration is its own upload — even of a
    repeated path — and the locations mapping `_upload_all` returns is keyed by these objects.
    """

    path: Path
    file_type: FileType


_Source = _PendingFile | DriveFileRevision
_Locations = Mapping[_PendingFile, str]


def _source_path(source: PathLike | DriveFileRevision) -> Path:
    """Use the revision's recorded path for format inference, without fetching content."""
    if isinstance(source, DriveFileRevision):
        return Path(source.path)
    return Path(source)


def _prepare_source(source: PathLike | DriveFileRevision, file_type: FileType) -> _Source:
    """Keep remote revisions as references and register local files for upload."""
    if isinstance(source, DriveFileRevision):
        if source.state is DriveFileState.REMOVED:
            raise ValueError("cannot ingest a removal revision; select a revision with content")
        return source
    return _PendingFile(Path(source), file_type)


def _uploads(*sources: _Source) -> tuple[_PendingFile, ...]:
    """Select only the local upload dependencies of an ingest item."""
    return tuple(source for source in sources if isinstance(source, _PendingFile))


def _ingest_source(source: _Source, locations: _Locations) -> common_pb2.IngestSource:
    """Reference a Drive revision directly or use the completed local upload."""
    if isinstance(source, DriveFileRevision):
        return common_pb2.IngestSource(file_store=common_pb2.FileStoreIngestSource(file_revision_rid=source.rid))
    return common_pb2.IngestSource(s3=common_pb2.S3IngestSource(path=locations[source]))


@dataclass(frozen=True)
class _FileItem:
    """A tabular or avro-stream file and its fully-built ingest options."""

    file: _Source
    options: file_ingest_pb2.FileIngestOptions
    tags: Mapping[str, str]

    @property
    def files(self) -> tuple[_PendingFile, ...]:
        return _uploads(self.file)

    def build(self, locations: _Locations) -> ingest_service_pb2.IngestItem:
        return ingest_service_pb2.IngestItem(
            file=file_ingest_pb2.FileIngestItem(ingest=self.options, source=_ingest_source(self.file, locations)),
            tags=self.tags,
        )


@dataclass(frozen=True)
class _McapItem:
    """An MCAP file with optional topic selection."""

    file: _Source
    channels: mcap_ingest_pb2.McapChannelSelection | None
    ignore_invalid_topics: bool
    tags: Mapping[str, str]

    @property
    def files(self) -> tuple[_PendingFile, ...]:
        return _uploads(self.file)

    def build(self, locations: _Locations) -> ingest_service_pb2.IngestItem:
        return ingest_service_pb2.IngestItem(
            mcap=mcap_ingest_pb2.McapIngestItem(
                source=_ingest_source(self.file, locations),
                channels=self.channels,
                ignore_invalid_topics=self.ignore_invalid_topics,
            ),
            tags=self.tags,
        )


@dataclass(frozen=True)
class _LogItem:
    """A journald-style log file with its channel and optional timestamp field."""

    file: _Source
    channel: str | None
    timestamp_metadata: common_pb2.TimestampMetadata | None
    tags: Mapping[str, str]

    @property
    def files(self) -> tuple[_PendingFile, ...]:
        return _uploads(self.file)

    def build(self, locations: _Locations) -> ingest_service_pb2.IngestItem:
        return ingest_service_pb2.IngestItem(
            log=log_ingest_pb2.LogIngestItem(
                channel=self.channel,
                timestamp_metadata=self.timestamp_metadata,
                source=_ingest_source(self.file, locations),
            ),
            tags=self.tags,
        )


@dataclass(frozen=True)
class _DataflashItem:
    """An ArduPilot Dataflash file."""

    file: _Source
    tags: Mapping[str, str]

    @property
    def files(self) -> tuple[_PendingFile, ...]:
        return _uploads(self.file)

    def build(self, locations: _Locations) -> ingest_service_pb2.IngestItem:
        return ingest_service_pb2.IngestItem(
            dataflash=mcap_ingest_pb2.DataflashIngestItem(source=_ingest_source(self.file, locations)),
            tags=self.tags,
        )


@dataclass(frozen=True)
class _VideoItem:
    """A video file plus its timestamping: a fixed first-frame instant or a manifest file.

    Exactly one of `no_manifest` / `manifest` is set — `add_video` enforces it.
    """

    video: _Source
    channel: str
    no_manifest: video_ingest_pb2.NoTimestampManifest | None
    manifest: _PendingFile | None
    tags: Mapping[str, str]

    @property
    def files(self) -> tuple[_PendingFile, ...]:
        return _uploads(self.video) if self.manifest is None else _uploads(self.video, self.manifest)

    def build(self, locations: _Locations) -> ingest_service_pb2.IngestItem:
        timestamp_manifest = (
            video_ingest_pb2.VideoTimestampManifest(no_manifest=self.no_manifest)
            if self.manifest is None
            else video_ingest_pb2.VideoTimestampManifest(
                timestamp_manifest_files=video_ingest_pb2.TimestampManifestFiles(
                    sources=[_ingest_source(self.manifest, locations)]
                )
            )
        )
        return ingest_service_pb2.IngestItem(
            video=video_ingest_pb2.VideoIngestItem(
                source=_ingest_source(self.video, locations),
                ingest=video_ingest_pb2.VideoIngestOptions(channel=self.channel, timestamp_manifest=timestamp_manifest),
            ),
            tags=self.tags,
        )


@dataclass(frozen=True)
class _ContainerizedItem:
    """A containerized-extractor run over named input files."""

    extractor_rid: str
    workspace_rid: str | None
    sources: Mapping[str, _Source]
    arguments: Mapping[str, str]
    timestamp_metadata: common_pb2.TimestampMetadata | None
    tags: Mapping[str, str]

    @property
    def files(self) -> tuple[_PendingFile, ...]:
        return _uploads(*self.sources.values())

    def build(self, locations: _Locations) -> ingest_service_pb2.IngestItem:
        return ingest_service_pb2.IngestItem(
            containerized=containerized_ingest_pb2.ContainerizedIngestItem(
                extractor_rid=self.extractor_rid,
                arguments=self.arguments,
                timestamp_metadata=self.timestamp_metadata,
                sources={name: _ingest_source(file, locations) for name, file in self.sources.items()},
            ),
            tags=self.tags,
        )


_PendingItem = Union[_FileItem, _McapItem, _LogItem, _DataflashItem, _VideoItem, _ContainerizedItem]


def _write_frame_timestamps(frame_timestamps: Sequence[IntegralNanosecondsUTC]) -> Path:
    """Write per-frame timestamps as the JSON manifest file the video segmenter consumes.

    A small temp file, uploaded at submit time like any registered file and deleted by
    `submit()` once the upload phase is over (the builder tracks it in `_temp_files`).
    """
    fd, name = tempfile.mkstemp(prefix="nominal_video_manifest_", suffix=".json")
    with os.fdopen(fd, "w") as f:
        json.dump(list(frame_timestamps), f)
    return Path(name)


def _upload_failure_group(failures: Mapping[_PendingFile, BaseException], total: int) -> NominalIngestUploadFailed:
    """Bundle per-file upload failures into one raisable group, each member naming its file."""
    members: list[NominalIngestError] = []
    for file, exc in failures.items():
        member = NominalIngestError(f"failed to upload '{file.path}'")
        member.__cause__ = exc
        members.append(member)
    return NominalIngestUploadFailed(
        f"{len(failures)} of {total} file(s) failed to upload; nothing was ingested", members
    )


def _upload_all(
    files: Sequence[_PendingFile], client: NominalClient, *, allow_partial: bool
) -> dict[_PendingFile, str | BaseException]:
    """Upload every file in parallel; return each file's outcome (location or failure) by file.

    The uploader has already absorbed transient failures (its file-level retry budget), so a
    failure reaching this layer is permanent or outlasted that budget.

    With `allow_partial=False` this is atomic and fail-fast: the first failure raises a
    `NominalIngestUploadFailed` carrying every failure that has surfaced by that moment, and
    leaving the `with` block on that exception runs the cancelling close that drops the rest
    of the batch. With `allow_partial=True` every file runs to settlement and failures are
    returned as outcomes for the caller to prune.
    """
    if not files:
        return {}
    outcomes: dict[_PendingFile, str | BaseException] = {}
    with MultipartUploader.create(client) as up:
        futures = {up.enqueue_file(file.path, file_type=file.file_type): file for file in files}
        for fut in as_completed(futures):
            try:
                outcomes[futures[fut]] = fut.result()
            except BaseException as exc:
                outcomes[futures[fut]] = exc
                if not allow_partial:
                    # Sweep the other already-settled futures so the report carries every failure
                    # known at this moment — without waiting on files still uploading.
                    for other, other_file in futures.items():
                        if other_file not in outcomes and other.done():
                            other_exc = other.exception()
                            if other_exc is not None:
                                outcomes[other_file] = other_exc
                    failures = {file: out for file, out in outcomes.items() if isinstance(out, BaseException)}
                    raise _upload_failure_group(failures, total=len(files)) from None
    return outcomes


class IngestBuilder:
    """Accumulate files and submit them as a single (MULTI) ingest job.

    EXPERIMENTAL / UNSTABLE — see the module docstring. Targets an existing dataset; the v2
    endpoint does not create datasets. Build with `add_*` (fluent), then `submit()` exactly
    once: a builder is single-use, and a second `submit()` raises rather than re-uploading
    and re-ingesting everything it holds.

    Pass a `~nominal.experimental.drives.DriveFileRevision` wherever a source path is accepted to ingest
    its exact content server-side, without downloading or uploading it. Local files and revisions can share a
    job. Revisions must contain content; retention and access are checked by the service.
    """

    def __init__(
        self,
        client: NominalClient,
        dataset: str | Dataset,
        *,
        tags: Mapping[str, str] | None = None,
    ) -> None:
        """Create a builder that targets an existing dataset.

        Args:
            client: Client used to upload files and trigger the ingest job.
            dataset: The dataset to ingest into, as a `Dataset` or its RID. It must already exist;
                the v2 ingest endpoint does not create datasets.
            tags: Request-level tags applied to every item in the job. Add more later with
                `add_tags`, or set per-item tags on the individual `add_*` calls.
        """
        self._client = client
        self._dataset_rid = rid_from_instance_or_string(dataset)
        self._pending: list[_PendingItem] = []
        self._tags: dict[str, str] = dict(tags or {})
        self._temp_files: list[Path] = []  # builder-generated files, deleted once uploads finish
        self._submitted = False

    def add_tags(self, tags: Mapping[str, str]) -> Self:
        """Add request-level tags applied to every item in the job.

        Args:
            tags: Key-value pairs to merge into the request-level tags.

        Returns:
            This builder, for chaining.
        """
        self._tags.update(tags)
        return self

    def add_tabular_data(
        self,
        path: PathLike | DriveFileRevision,
        timestamp_column: str,
        timestamp_type: _AnyTimestampType,
        *,
        tag_columns: Mapping[str, str] | None = None,
        units: Mapping[str, str] | None = None,
        channel_prefix: str | None = None,
        channel_name_overrides: Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
    ) -> Self:
        """Register a tabular file by forwarding to :meth:`add_csv` or :meth:`add_parquet`.

        Supported extensions: .csv / .csv.gz, .parquet / .parquet.gz, and the parquet-archive
        formats (.parquet.tar / .parquet.tar.gz / .parquet.zip). The format is inferred from
        the extension. Use :meth:`add_csv` for CSV-specific row options.

        Args:
            path: Local file path or Drive revision. The revision's recorded path determines its format.
            timestamp_column: Column containing the timestamp for each row. This column is not
                ingested as its own channel; it sets the timestamps for every other channel.
            timestamp_type: Type of the timestamp data in `timestamp_column`, e.g. 'epoch_seconds'.
            tag_columns: Mapping of tag keys to the columns whose values supply each tag.
            units: Mapping of channel name to unit symbol.
            channel_prefix: Prefix prepended to every channel name ingested from this file.
            channel_name_overrides: Mapping of original channel name to the name to ingest it under.
            tags: Key-value pairs applied as tags to all data from this file.

        Returns:
            This builder, for chaining.

        Raises:
            ValueError: The path is not a supported tabular format.
        """
        file_path = _source_path(path)
        file_type = FileType.from_tabular(file_path)  # raises on non-tabular extensions

        add_file = self.add_csv if file_type.is_csv() else self.add_parquet
        return add_file(
            path,
            timestamp_column,
            timestamp_type,
            tag_columns=tag_columns,
            units=units,
            channel_prefix=channel_prefix,
            channel_name_overrides=channel_name_overrides,
            tags=tags,
        )

    def add_csv(
        self,
        path: PathLike | DriveFileRevision,
        timestamp_column: str,
        timestamp_type: _AnyTimestampType,
        *,
        tag_columns: Mapping[str, str] | None = None,
        units: Mapping[str, str] | None = None,
        channel_prefix: str | None = None,
        channel_name_overrides: Mapping[str, str] | None = None,
        header_row: int | None = None,
        data_row: int | None = None,
        units_row: int | None = None,
        tags: Mapping[str, str] | None = None,
    ) -> Self:
        """Register a CSV file (.csv or .csv.gz) with optional row selection.

        All shared arguments follow :meth:`add_tabular_data`. Explicit ``units`` override
        units read from ``units_row`` per channel; other channels retain their row units.
        The backend validates row numbers and their ordering when the job is submitted.

        Args:
            path: Local .csv or .csv.gz path, or a Drive revision with that extension.
            timestamp_column: Column containing timestamps; not ingested as a data channel.
            timestamp_type: Type of the timestamp data, e.g. 'epoch_seconds'.
            tag_columns: Mapping of tag keys to columns supplying their values.
            units: Mapping of channel names to unit symbols, overriding the units record per channel.
            channel_prefix: Prefix prepended to every ingested channel name.
            channel_name_overrides: Mapping of original channel names to their ingested names.
            tags: Key-value pairs applied as tags to all data from this file.
            header_row: Positive, one-based header record number, defaulting to 1.
                Blank lines are ignored; a multiline record counts as one record.
            data_row: Positive, one-based first data record, defaulting to ``header_row + 1``.
                Must follow the header; intervening records are skipped.
            units_row: Positive, one-based units record, distinct from the header and before
                the first data record. Set ``data_row`` past it. Unit cells match columns
                by position, including a placeholder for the timestamp column. Empty
                cells have no unit. Omit to read no units row.

        Returns:
            This builder, for chaining.

        Raises:
            ValueError: The path is not CSV.
        """
        file_path = _source_path(path)
        file_type = FileType.from_csv(file_path)

        options = file_ingest_pb2.FileIngestOptions(
            timestamp_metadata=common_pb2.TimestampMetadata(
                column=timestamp_column, type=_to_typed_timestamp_type(timestamp_type)._to_proto()
            ),
            units=units,
            channel_prefix=channel_prefix,
            channel_name_overrides=channel_name_overrides,
            csv=file_ingest_pb2.CsvIngestOptions(
                format=file_ingest_pb2.CsvFormat(wide=file_ingest_pb2.WideFormat(tag_columns=tag_columns)),
                header_row=header_row,
                data_row=data_row,
                units_row=units_row,
            ),
        )
        self._pending.append(_FileItem(file=_prepare_source(path, file_type), options=options, tags=dict(tags or {})))
        return self

    def add_parquet(
        self,
        path: PathLike | DriveFileRevision,
        timestamp_column: str,
        timestamp_type: _AnyTimestampType,
        *,
        tag_columns: Mapping[str, str] | None = None,
        units: Mapping[str, str] | None = None,
        channel_prefix: str | None = None,
        channel_name_overrides: Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
    ) -> Self:
        """Register a Parquet file or archive, inferring compression and archive format from its extension.

        Supports .parquet, .parquet.gz, .parquet.tar, .parquet.tar.gz, and .parquet.zip.

        Args:
            path: Local Parquet file or archive path, or a Drive revision with that extension.
            timestamp_column: Column containing timestamps; not ingested as a data channel.
            timestamp_type: Type of the timestamp data, e.g. 'epoch_seconds'.
            tag_columns: Mapping of tag keys to columns supplying their values.
            units: Mapping of channel names to unit symbols.
            channel_prefix: Prefix prepended to every ingested channel name.
            channel_name_overrides: Mapping of original channel names to their ingested names.
            tags: Key-value pairs applied as tags to all data from this file.

        Returns:
            This builder, for chaining.

        Raises:
            ValueError: The path is not Parquet.
        """
        file_path = _source_path(path)
        file_type = FileType.from_parquet(file_path)

        options = file_ingest_pb2.FileIngestOptions(
            timestamp_metadata=common_pb2.TimestampMetadata(
                column=timestamp_column, type=_to_typed_timestamp_type(timestamp_type)._to_proto()
            ),
            units=units,
            channel_prefix=channel_prefix,
            channel_name_overrides=channel_name_overrides,
            parquet=file_ingest_pb2.ParquetIngestOptions(
                format=file_ingest_pb2.ParquetFormat(wide=file_ingest_pb2.WideFormat(tag_columns=tag_columns)),
                is_archive=file_type.is_parquet_archive(),
            ),
        )
        self._pending.append(_FileItem(file=_prepare_source(path, file_type), options=options, tags=dict(tags or {})))
        return self

    def add_avro_stream(
        self,
        path: PathLike | DriveFileRevision,
        *,
        units: Mapping[str, str] | None = None,
        channel_prefix: str | None = None,
        timestamp_type: _AnyNumericTimestampType | None = None,
        tags: Mapping[str, str] | None = None,
    ) -> Self:
        """Register an Avro stream (.avro) file.

        The file must conform to the canonical Avro stream schema (see `Dataset.add_avro_stream`
        for the schema definition). The schema fixes which field holds the timestamps, so this takes
        no timestamp column -- only how to read the numbers in that field.

        Args:
            path: Local .avro path or Drive revision with an .avro path.
            units: Mapping of channel name to unit symbol.
            channel_prefix: Prefix prepended to every channel name ingested from this file.
            timestamp_type: How to read the file's numeric timestamps -- an absolute epoch
                (`ts.Epoch`, or its string literal) or an offset from a start (`ts.Relative`).
                Defaults to epoch nanoseconds, the canonical schema's reading.
            tags: Key-value pairs applied as tags to all data from this file. Tags in the records
                take precedence -- these only fill keys a record does not already set.

        Returns:
            This builder, for chaining.
        """
        file_path = _source_path(path)
        file_type = FileType.from_path(file_path)
        if file_type is not FileTypes.AVRO_STREAM:
            raise ValueError(
                f"Cannot add path '{file_path}' as avro stream: inferred file type {file_type} not avro stream!"
            )

        # Avro deliberately omits channel_name_overrides: the backend rejects it for avro
        # ("channel names come from record data").
        # TODO(drake): expose channel_name_overrides here once the backend accepts it for avro.

        # The canonical avro stream schema fixes the timestamps to a `timestamps` field (see
        # `Dataset.add_avro_stream` for the schema) and the multi-file endpoint requires
        # timestamp_metadata on every file item, so the canonical epoch-nanosecond reading is sent
        # whenever the caller declares none.
        declared_type = Epoch(unit="nanoseconds") if timestamp_type is None else timestamp_type
        options = file_ingest_pb2.FileIngestOptions(
            timestamp_metadata=common_pb2.TimestampMetadata(
                column="timestamps", type=_to_typed_timestamp_type(declared_type)._to_proto()
            ),
            units=units,
            channel_prefix=channel_prefix,
            avro=file_ingest_pb2.AvroIngestOptions(),
        )
        self._pending.append(_FileItem(file=_prepare_source(path, file_type), options=options, tags=dict(tags or {})))
        return self

    @overload
    def add_mcap(
        self,
        path: PathLike | DriveFileRevision,
        *,
        include_topics: Sequence[str] | None = ...,
        ignore_invalid_topics: bool | None = ...,
        tags: Mapping[str, str] | None = ...,
    ) -> Self: ...
    @overload
    def add_mcap(
        self,
        path: PathLike | DriveFileRevision,
        *,
        exclude_topics: Sequence[str] | None = ...,
        ignore_invalid_topics: bool | None = ...,
        tags: Mapping[str, str] | None = ...,
    ) -> Self: ...
    def add_mcap(
        self,
        path: PathLike | DriveFileRevision,
        *,
        include_topics: Sequence[str] | None = None,
        exclude_topics: Sequence[str] | None = None,
        ignore_invalid_topics: bool | None = None,
        tags: Mapping[str, str] | None = None,
    ) -> Self:
        """Register an MCAP file.

        Pass at most one of `include_topics` / `exclude_topics`; the overloads make passing both a
        type error, and the runtime guard below rejects it for callers without a type checker.

        Args:
            path: Local MCAP path or Drive revision.
            include_topics: If given, restrict ingestion to these topics. Defaults to all
                protobuf-encoded topics present in the MCAP.
            exclude_topics: If given, ingest every topic except these.
            ignore_invalid_topics: If true, skip invalid MCAP topics and continue ingesting valid ones.
            tags: Key-value pairs applied as tags to all data from this file.

        Returns:
            This builder, for chaining.

        Raises:
            ValueError: if both `include_topics` and `exclude_topics` are given.
        """
        if include_topics is not None and exclude_topics is not None:
            raise ValueError("pass at most one of include_topics or exclude_topics")
        source = _prepare_source(path, FileTypes.MCAP)

        mcap_channels: mcap_ingest_pb2.McapChannelSelection | None = None
        if include_topics is not None or exclude_topics is not None:
            mcap_channels = mcap_ingest_pb2.McapChannelSelection(
                include_topics=None
                if include_topics is None
                else mcap_ingest_pb2.McapTopicNames(topics=include_topics),
                exclude_topics=None
                if exclude_topics is None
                else mcap_ingest_pb2.McapTopicNames(topics=exclude_topics),
            )

        self._pending.append(
            _McapItem(
                file=source,
                channels=mcap_channels,
                # The proto field has no presence, so None (unset) and False are wire-identical.
                ignore_invalid_topics=ignore_invalid_topics or False,
                tags=dict(tags or {}),
            )
        )
        return self

    @overload
    def add_journal_json(
        self,
        path: PathLike | DriveFileRevision,
        *,
        channel: str | None = ...,
        tags: Mapping[str, str] | None = ...,
    ) -> Self: ...
    @overload
    def add_journal_json(
        self,
        path: PathLike | DriveFileRevision,
        *,
        channel: str | None = ...,
        timestamp_column: str,
        timestamp_type: _AnyNumericTimestampType,
        tags: Mapping[str, str] | None = ...,
    ) -> Self: ...
    def add_journal_json(
        self,
        path: PathLike | DriveFileRevision,
        *,
        channel: str | None = None,
        timestamp_column: str | None = None,
        timestamp_type: _AnyNumericTimestampType | None = None,
        tags: Mapping[str, str] | None = None,
    ) -> Self:
        """Register a journald-style .jsonl / .jsonl.gz log file.

        Pass both `timestamp_column` and `timestamp_type`, or neither; the overloads make passing
        only one a type error, and the runtime guard below rejects it for callers without a type
        checker.

        Args:
            path: Local journal-json path or Drive revision.
            channel: Channel name to ingest the logs under. Defaults to 'logs' if omitted.
            timestamp_column: Field holding each record's timestamp. Omit to use the file's
                default journald timestamp.
            timestamp_type: How to read the numbers in `timestamp_column` -- an absolute epoch
                (`ts.Epoch`, or its string literal, e.g. 'epoch_microseconds') or an offset from a
                start (`ts.Relative`). Log timestamps are read as numbers, so ISO 8601 and custom
                string formats cannot be used here.
            tags: Key-value pairs applied as tags to all data from this file.

        Returns:
            This builder, for chaining.

        Raises:
            ValueError: if only one of `timestamp_column` / `timestamp_type` is given, or if
                `timestamp_type` is not numeric.
        """
        _validate_timestamp_pair(timestamp_column, timestamp_type)
        file_path = _source_path(path)
        file_type = FileType.from_path_journal_json(file_path)
        timestamp_meta = None
        if timestamp_column is not None and timestamp_type is not None:
            typed_timestamp_type = _to_typed_timestamp_type(timestamp_type)
            if not isinstance(typed_timestamp_type, (Epoch, Relative)):
                raise ValueError(
                    f"journal json timestamps must be numeric (ts.Epoch or ts.Relative), "
                    f"received {typed_timestamp_type!r}"
                )
            timestamp_meta = common_pb2.TimestampMetadata(
                column=timestamp_column, type=typed_timestamp_type._to_proto()
            )
        self._pending.append(
            _LogItem(
                file=_prepare_source(path, file_type),
                channel=channel,
                timestamp_metadata=timestamp_meta,
                tags=dict(tags or {}),
            )
        )
        return self

    def add_ardupilot_dataflash(
        self, path: PathLike | DriveFileRevision, *, tags: Mapping[str, str] | None = None
    ) -> Self:
        """Register an ArduPilot Dataflash (.bin) file, mirroring `Dataset.add_ardupilot_dataflash`.

        Args:
            path: Local Dataflash path or Drive revision.
            tags: Key-value pairs applied as tags to all data from this file.

        Returns:
            This builder, for chaining.
        """
        self._pending.append(_DataflashItem(file=_prepare_source(path, FileTypes.DATAFLASH), tags=dict(tags or {})))
        return self

    @overload
    def add_video(
        self,
        path: PathLike | DriveFileRevision,
        channel: str,
        *,
        start: datetime | IntegralNanosecondsUTC,
        tags: Mapping[str, str] | None = ...,
    ) -> Self: ...
    @overload
    def add_video(
        self,
        path: PathLike | DriveFileRevision,
        channel: str,
        *,
        frame_timestamps: Sequence[IntegralNanosecondsUTC],
        tags: Mapping[str, str] | None = ...,
    ) -> Self: ...
    def add_video(
        self,
        path: PathLike | DriveFileRevision,
        channel: str,
        *,
        start: datetime | IntegralNanosecondsUTC | None = None,
        frame_timestamps: Sequence[IntegralNanosecondsUTC] | None = None,
        tags: Mapping[str, str] | None = None,
    ) -> Self:
        """Register a video file.

        Pass exactly one of `start` / `frame_timestamps`; the overloads make anything else a
        type error, and the runtime guard below rejects it for callers without a type checker.
        With `start`, frames are timestamped from that instant at the video's own frame rate.
        With `frame_timestamps`, the per-frame timestamps are written to a manifest file that
        is uploaded alongside the video.

        Args:
            path: Local video path or Drive revision. The extension determines the format.
            channel: Channel name to ingest the video under.
            start: Timestamp of the video's first frame.
            frame_timestamps: One epoch-nanosecond timestamp per video frame.
            tags: Key-value pairs applied as tags to the video.

        Returns:
            This builder, for chaining.

        Raises:
            ValueError: if `channel` is empty, the path is not a supported video container,
                `frame_timestamps` is empty, or both or neither of `start` /
                `frame_timestamps` are given.
        """
        if not channel:
            raise ValueError("videos require a non-empty channel name")
        if (start is None) == (frame_timestamps is None):
            raise ValueError("pass exactly one of start or frame_timestamps")
        if frame_timestamps is not None and not frame_timestamps:
            raise ValueError("frame_timestamps must contain at least one timestamp")
        file_path = _source_path(path)
        file_type = FileType.from_video(file_path)  # fail fast, before any bytes are spent uploading

        source = _prepare_source(path, file_type)
        no_manifest: video_ingest_pb2.NoTimestampManifest | None = None
        manifest_file: _PendingFile | None = None
        if start is not None:
            starting = _SecondsNanos.from_flexible(start)
            # TODO(drake): expose the scale parameter (true frame rate / ending timestamp / factor).
            no_manifest = video_ingest_pb2.NoTimestampManifest(
                starting_timestamp=timestamp_pb2.Timestamp(seconds=starting.seconds, nanos=starting.nanos)
            )
        elif frame_timestamps is not None:
            manifest_file = _PendingFile(_write_frame_timestamps(frame_timestamps), FileTypes.JSON)
            self._temp_files.append(manifest_file.path)

        self._pending.append(
            _VideoItem(
                video=source,
                channel=channel,
                no_manifest=no_manifest,
                manifest=manifest_file,
                tags=dict(tags or {}),
            )
        )
        return self

    @overload
    def add_containerized(
        self,
        extractor: str | ContainerizedExtractor,
        sources: Mapping[str, PathLike | DriveFileRevision],
        *,
        arguments: Mapping[str, ExtractorArgument] | None = ...,
        tags: Mapping[str, str] | None = ...,
    ) -> Self: ...
    @overload
    def add_containerized(
        self,
        extractor: str | ContainerizedExtractor,
        sources: Mapping[str, PathLike | DriveFileRevision],
        *,
        arguments: Mapping[str, ExtractorArgument] | None = ...,
        timestamp_column: str,
        timestamp_type: _AnyTimestampType,
        tags: Mapping[str, str] | None = ...,
    ) -> Self: ...
    def add_containerized(
        self,
        extractor: str | ContainerizedExtractor,
        sources: Mapping[str, PathLike | DriveFileRevision],
        *,
        arguments: Mapping[str, ExtractorArgument] | None = None,
        timestamp_column: str | None = None,
        timestamp_type: _AnyTimestampType | None = None,
        tags: Mapping[str, str] | None = None,
    ) -> Self:
        """Register a containerized-extractor run over one or more named source files.

        Pass both `timestamp_column` and `timestamp_type`, or neither; the overloads make passing
        only one a type error, and the runtime guard below rejects it for callers without a type
        checker.

        Args:
            extractor: The containerized extractor to run, as a `ContainerizedExtractor` or its RID.

                **Note:** When you supply arguments, `submit` looks up the extractor before uploading.
                A RID must identify an extractor in the client's default workspace. For another workspace,
                pass a `ContainerizedExtractor` from that workspace. If the lookup returns no active image,
                as with external registries, the service handles argument validation.
            sources: Mapping of each registered extractor input name to a local file or Drive revision.
                The names must match the extractor's registered inputs exactly.
            arguments: Input arguments; strings are unchanged, booleans use lowercase, numbers use
                ``str``/``repr``. Values are copied when registered; floats must be finite.
            timestamp_column: Column, applied uniformly to the extractor's output files, holding
                each row's timestamp.
            timestamp_type: Type of the timestamp data in `timestamp_column`, e.g. 'epoch_seconds'.
            tags: Key-value pairs applied as tags to all data produced by this run.

        Returns:
            This builder, for chaining.

        Raises:
            ValueError: If an argument is a non-finite float, ``sources`` is empty, or only one of
                ``timestamp_column`` and ``timestamp_type`` is given.
        """
        _validate_timestamp_pair(timestamp_column, timestamp_type)
        if not sources:
            raise ValueError("add_containerized requires at least one source")
        timestamp_meta = (
            common_pb2.TimestampMetadata(
                column=timestamp_column, type=_to_typed_timestamp_type(timestamp_type)._to_proto()
            )
            if timestamp_column is not None and timestamp_type is not None
            else None
        )
        self._pending.append(
            _ContainerizedItem(
                extractor_rid=rid_from_instance_or_string(extractor),
                workspace_rid=extractor._workspace_rid if isinstance(extractor, ContainerizedExtractor) else None,
                sources={
                    name: _prepare_source(source, FileType.from_path(_source_path(source)))
                    for name, source in sources.items()
                },
                arguments=_normalize_containerized_arguments(arguments),
                timestamp_metadata=timestamp_meta,
                tags=dict(tags or {}),
            )
        )
        return self

    def _validate_extractor_arguments(self) -> None:
        images: dict[tuple[str, str], ContainerImage | None] = {}
        for item in self._pending:
            if not isinstance(item, _ContainerizedItem) or not item.arguments:
                continue
            workspace = item.workspace_rid or self._client._clients.resolve_default_workspace_rid()
            key = (workspace, item.extractor_rid)
            if key not in images:
                extractor = _get_containerized_extractor(
                    self._client._clients, item.extractor_rid, workspace_rid=workspace
                )
                images[key] = extractor.active_image
                if extractor.active_image is None:
                    logger.debug(
                        "extractor %s has no active image, deferring to server-side validation", item.extractor_rid
                    )
            if (image := images[key]) is not None:
                image._validate_arguments(item.arguments)

    def submit(self, *, allow_partial: bool = False, runs_to_expand: Sequence[Run | str] | None = None) -> IngestionJob:
        """Upload local files and submit them alongside Drive revisions in one ingest job.

        Uploads run in parallel, with transient failures (network weather, throttling) retried
        by the uploader's own per-file budget. By default, the first permanent upload failure
        cancels remaining uploads and raises without submitting an ingest job. With
        `allow_partial=True`, uploads run to settlement; items with failed uploads are logged
        and dropped. The job includes the remaining items, including Drive-only items.
        Server-side ingestion can fail after submission; track the returned job's status.

        Once you add an item, the first `submit()` consumes the builder. If extractor lookup
        or argument validation fails, no uploads start and the builder removes any video
        timestamp manifests it generated. Create a new builder to try again. If you call
        `submit()` on an empty builder, you can still add items and submit them.

        If the request to start the job times out, check whether the service accepted it
        before submitting the same data again.

        Args:
            allow_partial: If true, items whose files failed to upload are dropped from the
                job (each failure logged as an error) instead of failing the whole batch.
                Deliberately reported through logs, not the return value — the job always
                includes eligible Drive items as well as successfully uploaded local items.
                It does not suppress server-side ingestion errors.
            runs_to_expand: If provided, runs (or their rids) to expand upon successful ingest.
                This will only expand the bounds of the runs, not contract.

        Returns:
            The created ingest job. Track it by polling `job.refresh().status`, or block on its
            produced files with `list(job.as_files_ingested())`.

        Raises:
            NominalIngestError: this builder was already submitted.
            NominalError: Extractor lookup, job submission, or the subsequent job lookup failed.
                If submission succeeded, the exception note includes the job RID for
                `NominalClient.get_ingestion_job`.
            NominalIngestUploadFailed: a local upload failed when `allow_partial` is false,
                or upload failures left no eligible items when it is true. Members carry
                per-file detail.
            ValueError: No files have been added, or an extractor argument violates its registered type.
                The builder checks arguments against available active images before any batch uploads,
                including with ``allow_partial=True``.
        """
        if self._submitted:
            raise NominalIngestError(
                "this IngestBuilder was already submitted; builders are single-use — "
                "create a new builder to ingest more files"
            )
        if not self._pending:
            raise ValueError("cannot submit an ingest job with no files; add at least one file first")
        self._submitted = True

        all_files = [file for pending in self._pending for file in pending.files]
        try:
            self._validate_extractor_arguments()
            outcomes = _upload_all(all_files, self._client, allow_partial=allow_partial)
        finally:
            # Builder-generated files (video timestamp manifests) are dead once the upload phase
            # is over — uploaded or failed, the single-use builder never needs them again.
            for temp_file in self._temp_files:
                temp_file.unlink(missing_ok=True)

        locations = {file: out for file, out in outcomes.items() if isinstance(out, str)}
        failures = {file: out for file, out in outcomes.items() if isinstance(out, BaseException)}
        items: list[ingest_service_pb2.IngestItem] = []
        for pending in self._pending:
            failed = [file for file in pending.files if file in failures]
            if not failed:
                items.append(pending.build(locations))
                continue
            # allow_partial=False cannot reach here: _upload_all raised on the first failure.
            for file in failed:
                logger.error("failed to upload '%s'; dropping its item from the ingest job", file.path)
            for file in pending.files:
                if file in locations:
                    logger.warning("'%s' uploaded but its item was dropped because a sibling file failed", file.path)
        if not items:
            raise _upload_failure_group(failures, total=len(all_files))
        if failures:
            logger.error(
                "ingesting %d of %d items; %d file(s) failed to upload and their items were dropped",
                len(items),
                len(self._pending),
                len(failures),
            )

        request = ingest_service_pb2.IngestRequest(
            dataset_rid=self._dataset_rid,
            items=items,
            tags=self._tags,
            runs_to_expand=[rid_from_instance_or_string(run) for run in runs_to_expand] if runs_to_expand else None,
        )
        with translate_grpc_errors():
            response = self._client._clients.ingest_v2.Ingest(request)

        return _get_submitted_ingestion_job(self._client._clients, response.ingest_job_rid)
