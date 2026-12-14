"""Read small SQL results directly and download larger SQL and compute results as export jobs.

An export job runs on the server and writes one file to object storage. A job reads from one
of two sources:

- **Raw SQL** selects stored points or log messages and returns Parquet. It keeps
  each channel's own timestamps and physical value type, but it can only read a stored dataset
  when each channel matches a single tag set in the window.
- **Compute** evaluates each channel as a compute series and returns an Arrow IPC file. It handles
  derived and external datasets, default aggregations, decimation and overlapping tag sets.
"""

from __future__ import annotations

import collections
import json
import logging
import tempfile
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import BinaryIO, Literal, cast

import grpc
import requests
from conjure_python_client import ConjureHTTPError
from google.protobuf.message import DecodeError
from google.protobuf.timestamp_pb2 import Timestamp
from google.rpc import error_details_pb2, status_pb2
from nominal_api import scout_catalog
from urllib3.exceptions import HTTPError

import polars as pl
from nominal.core._utils.grpc_tools import _RETRYABLE_STATUS, translate_grpc_errors
from nominal.core.bounds import Bounds
from nominal.core.channel import Channel
from nominal.core.client import NominalClient
from nominal.exceptions import NominalInvalidArgumentError
from nominal.protos.compute.v1 import expressions_pb2
from nominal.protos.dataexports.v1 import data_exports_pb2 as data
from nominal.protos.exportjobs.v1 import export_jobs_pb2 as jobs
from nominal.protos.exportjobs.v1.export_jobs_pb2_grpc import ExportJobServiceStub
from nominal.protos.sql.v1 import sql_pb2
from nominal.protos.types import common_pb2
from nominal.protos.types.time import time_pb2
from nominal.ts import (
    _SecondsNanos,
    _to_proto_duration,
)

logger = logging.getLogger(__name__)

MAX_SQL_QUERY_LENGTH = 100_000
"""Longest SQL query the export and SQL services accept, in characters."""

# With a numeric channel index, six million rows take about 120 MB before compression.
# Leave room below the SQL service's 1 GiB limit and for other concurrent reads.
DIRECT_SQL_POINTS = 6_000_000

_POLL_INITIAL_SECONDS = 0.25
_POLL_MAX_SECONDS = 2.0
_POLL_TIMEOUT_SECONDS = 3600
# Consecutive status polls that may fail with a retryable code, each after the channel's own
# retries. A gateway restart can outlast those retries while the job keeps running.
_POLL_FAILURES_TOLERATED = 10
_DOWNLOAD_ATTEMPTS = 3
_TRANSIENT_STATUSES = (408, 429)
_DOWNLOAD_TIMEOUT_SECONDS = (10, 120)  # connect, then each read
_DOWNLOAD_CHUNK_BYTES = 1024 * 1024


def _sql_string(value: str) -> str:
    """Quote a caller-controlled value as a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def _channel_filter(channels: Sequence[Channel], tags: Mapping[str, str]) -> str:
    """Return a WHERE clause selecting these channels of one dataset with exactly these tag values."""
    names = ", ".join(_sql_string(ch.name) for ch in channels)
    filters = [
        f"dataset_rid = {_sql_string(channels[0].data_source)}",
        f"channel IN ({names})",
        *(f"tags[{_sql_string(key)}] = {_sql_string(value)}" for key, value in tags.items()),
    ]
    return " WHERE " + " AND ".join(filters)


def raw_storage_types(
    client: NominalClient, channels: Sequence[Channel], tags: Mapping[str, str]
) -> Iterator[tuple[str, frozenset[str], int]]:
    """Read physical types and distinct tag counts. Several files can hold the same tagged channel."""
    query = (
        "SELECT channel, ARRAY_AGG(DISTINCT data_type) AS kinds, COUNT(DISTINCT tags) AS tag_sets FROM channels"
        + _channel_filter(channels, tags)
        + " GROUP BY channel"
    )
    if len(query) > MAX_SQL_QUERY_LENGTH:
        if len(channels) > 1:
            middle = len(channels) // 2
            yield from raw_storage_types(client, channels[:middle], tags)
            yield from raw_storage_types(client, channels[middle:], tags)
        return  # A single oversized predicate already requires compute.
    for line in _query_json(client, query).splitlines():
        row = json.loads(line)
        yield row["channel"], frozenset(row["kinds"]), row["tag_sets"]


def _query_json(client: NominalClient, query: str) -> bytes:
    """Read a small SQL metadata or count result."""
    request = sql_pb2.SqlServiceQueryRequest(
        workspace_rid=client._clients.resolve_default_workspace_rid(),
        query=query,
        result_format=sql_pb2.SQL_SERVICE_QUERY_RESULT_FORMAT_JSON_LINES,
    )
    with translate_grpc_errors():
        return b"".join(part.payload for part in client._clients.sql.Query(request))


RawSource = Literal["points_int", "points_double", "points_string", "logs", "mixed_numeric"]
"""Where a channel's raw points live: one typed point table, or both numeric tables for a
channel whose stored type changed between integers and floats."""

_RAW_SOURCES: dict[frozenset[str], RawSource] = {
    frozenset({"INT64"}): "points_int",
    frozenset({"DOUBLE"}): "points_double",
    frozenset({"STRING"}): "points_string",
    frozenset({"LOG"}): "logs",
    frozenset({"INT64", "DOUBLE"}): "mixed_numeric",
}


def raw_sources(
    client: NominalClient, channels: Sequence[Channel], tags: Mapping[str, str]
) -> tuple[dict[tuple[str, str], RawSource], set[tuple[str, str]]]:
    """Map each channel that raw SQL can export to its point table, keyed by dataset RID and name.

    A channel is left out, and so exported through compute, when its dataset is derived, external,
    or has a default aggregation, or when the SQL catalog does not list it.

    Returns:
        The raw sources and the subset of keys known to match a single tag set.

    Raises:
        ValueError: If a listed channel cannot be read losslessly from the supported point tables.
    """
    by_dataset: dict[str, list[Channel]] = collections.defaultdict(list)
    for ch in channels:
        by_dataset[ch.data_source].append(ch)
    if not by_dataset:
        return {}, set()
    sources = {}
    single_tag_set = set()
    clients = client._clients
    # The enriched catalog records external connections, which the gRPC dataset message omits.
    request = scout_catalog.GetDatasetsRequest(dataset_rids=list(by_dataset))
    for ds in clients.catalog.get_enriched_datasets(clients.auth_header, request):
        if (
            ds.derived_definition is not None
            or ds.external_connection_metadata is not None
            or ds.default_group_by_and_aggregation_config is not None
        ):
            continue
        for name, kinds, tag_sets in raw_storage_types(client, by_dataset[ds.rid], tags):
            source = _RAW_SOURCES.get(kinds)
            if source is None:
                raise ValueError(
                    f"Cannot export channel {name!r} from {ds.rid} with physical storage types {sorted(kinds)}"
                )
            sources[ds.rid, name] = source
            if tag_sets == 1:
                single_tag_set.add((ds.rid, name))
    return sources, single_tag_set


def raw_filter(channels: Sequence[Channel], bounds: Bounds, tags: Mapping[str, str]) -> str:
    """Use identical inclusive bounds and channel filters for counting, reading and retrying."""
    # All caller-controlled strings are SQL literals.
    start_literal, end_literal = (
        _SecondsNanos.from_nanoseconds(ns).to_iso8601().removesuffix("Z").replace("T", " ")
        for ns in (bounds.start, bounds.end)
    )
    return (
        _channel_filter(channels, tags) + f" AND ts >= TIMESTAMP '{start_literal}' AND ts <= TIMESTAMP '{end_literal}'"
    )


def raw_export_query(kind: RawSource, where: str) -> str:
    """Return SQL for one long-format row per sample, ordered by time, within inclusive bounds."""
    if kind == "logs":
        source = f'SELECT ts, channel, message AS "value" FROM logs{where}'
    elif kind != "mixed_numeric":
        source = f'SELECT ts, channel, "value" FROM {kind}' + where
    else:
        # The channel API can report DOUBLE for physically stored Int64. A scalar UNION would round large integers.
        floats = 'SELECT ts, channel, "value", CAST(NULL AS BIGINT) AS integer_value FROM points_double' + where
        integers = (
            'SELECT ts, channel, CAST(NULL AS DOUBLE) AS "value", "value" AS integer_value FROM points_int' + where
        )
        source = f"SELECT * FROM ({floats} UNION ALL {integers}) AS samples"
    return source + " ORDER BY ts, channel"


def _result_too_large(error: NominalInvalidArgumentError) -> bool:
    """Only the SQL result limit warrants replaying the query as a job."""
    cause = error.__cause__
    if isinstance(cause, ConjureHTTPError):
        return cause.error_name == "NominalSqlV1:SqlErrorResultSizeExceeded"
    if not isinstance(cause, grpc.RpcError):
        return False
    metadata = cast(Sequence[tuple[str, str | bytes]], cause.trailing_metadata() or ())
    for key, value in metadata:
        if key != "grpc-status-details-bin" or not isinstance(value, bytes):
            continue
        try:
            for detail in status_pb2.Status.FromString(value).details:
                info = error_details_pb2.ErrorInfo()
                if detail.Unpack(info) and info.domain == "nominal.sql.v1":
                    if info.reason == "SQL_ERROR_RESULT_SIZE_EXCEEDED":
                        return True
        except DecodeError:
            continue
    return False


def direct_points(
    client: NominalClient,
    kind: RawSource,
    channels: Sequence[Channel],
    where: str,
    point_count: int | None,
    stop: threading.Event,
) -> pl.DataFrame | None:
    """Read a small numeric batch as Arrow. Return None when it needs a Parquet job."""
    if kind not in ("points_int", "points_double"):
        return None
    if point_count is not None and point_count > DIRECT_SQL_POINTS:
        return None
    # Repeating a long channel name on every row can exceed the uncompressed SQL result limit.
    cases = " ".join(f"WHEN channel = {_sql_string(ch.name)} THEN {i}" for i, ch in enumerate(channels))
    query = f'SELECT ts, CASE {cases} END AS channel, "value" FROM {kind}{where} ORDER BY ts, channel'
    if len(query) > MAX_SQL_QUERY_LENGTH:
        return None
    if stop.is_set():
        raise RuntimeError("Export stopped before SQL query")
    started = time.monotonic()
    if point_count is None:
        # Stop the count as soon as the batch is too large. Never cap the data query itself.
        count = f"SELECT count(*) AS n FROM (SELECT ts FROM {kind}{where} LIMIT {DIRECT_SQL_POINTS + 1}) AS samples"
        if int(json.loads(_query_json(client, count))["n"]) > DIRECT_SQL_POINTS:
            return None
    request = sql_pb2.SqlServiceQueryRequest(
        workspace_rid=client._clients.resolve_default_workspace_rid(),
        query=query,
        result_format=sql_pb2.SQL_SERVICE_QUERY_RESULT_FORMAT_ARROW_STREAM,
    )
    with tempfile.TemporaryFile() as file:
        if stop.is_set():
            raise RuntimeError("Export stopped before SQL query")
        try:
            with translate_grpc_errors():
                for part in client._clients.sql.Query(request):
                    if stop.is_set():
                        raise RuntimeError("Export stopped during SQL query")
                    file.write(part.payload)
        except NominalInvalidArgumentError as error:
            if not _result_too_large(error):
                raise
            logger.debug("Direct SQL exceeded the result size limit, retrying as a Parquet job")
            return None
        logger.debug("Direct SQL read %d bytes in %.3fs", file.tell(), time.monotonic() - started)
        file.seek(0)
        return pl.read_ipc_stream(file)


def compute_export_request(
    workspace: str,
    channels: Mapping[str, Channel],
    bounds: Bounds,
    tags: Mapping[str, str],
    buckets: int | None,
    resolution: int | None,
) -> jobs.CreateExportJobRequest:
    """Build a compute job that writes an Arrow IPC file with integer nanosecond timestamps.

    Args:
        workspace: Workspace that owns the job and its output file.
        channels: Channels keyed by the column name to use in the file. Compute appends tag values
            to that name when a channel matches several series.
        bounds: Time range to export.
        tags: Exact tag values each channel must match.
        buckets: Decimate to this many buckets. Mutually exclusive with ``resolution``.
        resolution: Decimate to this sample interval in nanoseconds. With neither option, the job
            exports every sample.
    """
    if buckets is not None:
        spacing = data.ExportResolution(bucket_count=buckets)
    elif resolution is not None:
        spacing = data.ExportResolution(step=_to_proto_duration(resolution, common_pb2.Duration))
    else:
        spacing = data.ExportResolution(full=data.FullResolution())
    start_time = Timestamp()
    start_time.FromNanoseconds(bounds.start)
    end_time = Timestamp()
    end_time.FromNanoseconds(bounds.end)
    definition = data.ExportDefinition(
        context=expressions_pb2.ComputeContext(),
        start_time=start_time,
        end_time=end_time,
        resolution=spacing,
        format=data.ExportFileFormat(arrow=data.ArrowFormat()),
        time_domain=data.TimeDomainColumns(
            columns=[
                data.ExportColumn(
                    name=name,
                    series=ch._to_proto_compute_series(tags),
                )
                for name, ch in channels.items()
            ],
            gap_fill=data.GapFill(leave_empty=data.LeaveEmpty()),
            timestamp_format=data.ExportTimestampFormat(
                relative=data.RelativeTimestamps(
                    relative_to=Timestamp(),
                    unit=time_pb2.NANOSECONDS,
                )
            ),
        ),
    )
    return jobs.CreateExportJobRequest(workspace_rid=workspace, compute=jobs.ComputeExportSource(definition=definition))


def _fetch(
    url: str, file: BinaryIO, verify: str | None, expected_bytes: int, stop: threading.Event
) -> tuple[str, bool] | None:
    """Download ``url`` into ``file`` from its start.

    Returns:
        None on success. Otherwise why the attempt failed and whether another attempt could succeed.
        The reason never includes the URL, which is signed and therefore a credential.
    """
    if stop.is_set():
        return "export stopped", False
    file.seek(0)
    file.truncate()
    try:
        with requests.get(url, stream=True, timeout=_DOWNLOAD_TIMEOUT_SECONDS, verify=verify) as response:
            if response.status_code != 200:
                # Storage rejects an expired or invalid URL with a 4xx status every time.
                transient = response.status_code in _TRANSIENT_STATUSES or response.status_code >= 500
                return f"HTTP {response.status_code}", transient
            while chunk := response.raw.read(_DOWNLOAD_CHUNK_BYTES):
                if stop.is_set():
                    return "export stopped", False
                file.write(chunk)
    except (requests.RequestException, HTTPError) as error:
        return type(error).__name__, True
    if expected_bytes and file.tell() != expected_bytes:
        return f"received {file.tell()} of {expected_bytes} bytes", True
    return None


def _wait_for_export(service: ExportJobServiceStub, export_id: str, stop: threading.Event) -> jobs.ExportJob:
    """Poll a submitted job under a single deadline, including any transient retries."""
    lookup = jobs.GetExportJobRequest(export_id=export_id)
    deadline = time.monotonic() + _POLL_TIMEOUT_SECONDS
    interval = _POLL_INITIAL_SECONDS
    failures = 0
    while time.monotonic() < deadline:
        try:
            job = service.GetExportJob(lookup).export_job
        except grpc.RpcError as error:
            failures += 1
            if error.code().name not in _RETRYABLE_STATUS or failures > _POLL_FAILURES_TOLERATED:
                raise
            logger.debug("Polling export job %s again after %s", export_id, error.code().name)
        else:
            failures = 0
            if job.status == jobs.EXPORT_JOB_STATUS_COMPLETED:
                return job
            if job.status not in (jobs.EXPORT_JOB_STATUS_SUBMITTED, jobs.EXPORT_JOB_STATUS_IN_PROGRESS):
                status = jobs.ExportJobStatus.Name(job.status)
                raise RuntimeError(f"Export job {export_id} ended with status {status}")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if stop.wait(min(interval, remaining)):
            raise RuntimeError(f"Stopped waiting for export job {export_id} because the export ended")
        interval = min(interval * 2, _POLL_MAX_SECONDS)
    raise TimeoutError(f"Timed out waiting for export job {export_id} after {_POLL_TIMEOUT_SECONDS} seconds")


@contextmanager
def download_export(
    client: NominalClient, request: jobs.CreateExportJobRequest, stop: threading.Event
) -> Iterator[BinaryIO]:
    """Run an export job and yield its result as a temporary file positioned at the start.

    Blocks while the job runs, polling with a short backoff. A status poll or download that fails
    for a transient reason is repeated, because the poll only reads and the file is immutable. Job
    creation is not retried, since a replay could start a second job.

    Args:
        client: Client whose export service runs the job.
        request: Job to create.
        stop: Set this to stop waiting. A job that has not finished is then abandoned with an error.

    Raises:
        TimeoutError: If the job is still pending after an hour of polling.
        RuntimeError: If the job does not complete, the wait is stopped, or the download keeps failing.
        NominalError: If the job cannot be created, or its status cannot be read.
    """
    if stop.is_set():
        raise RuntimeError("Export stopped before job creation")
    started = time.monotonic()
    service = client._clients.export_jobs
    with translate_grpc_errors():
        export_id = service.CreateExportJob(request).export_job.export_id
        job = _wait_for_export(service, export_id, stop)

    # Both compute and SQL write a single object. Only GetExportJob supplies the URL.
    if len(job.files) != 1 or not job.files[0].download_url:
        raise RuntimeError(f"Export job {export_id} did not return a single downloadable file")
    result = job.files[0]
    ready = time.monotonic()
    with tempfile.TemporaryFile() as file:
        for attempt in range(1, _DOWNLOAD_ATTEMPTS + 1):
            failure = _fetch(result.download_url, file, client._clients.trust_store_path, result.size_bytes, stop)
            if failure is None:
                break
            reason, transient = failure
            if not transient or attempt == _DOWNLOAD_ATTEMPTS or stop.wait(attempt):
                raise RuntimeError(f"Could not download the result of export job {export_id}: {reason}")
            logger.debug("Retrying the download for export job %s after %s", export_id, reason)
        logger.debug(
            "Export job %s (%s): ready in %.3fs, downloaded %d bytes in %.3fs",
            export_id,
            request.WhichOneof("source"),
            ready - started,
            file.tell(),
            time.monotonic() - ready,
        )
        file.seek(0)
        yield file
