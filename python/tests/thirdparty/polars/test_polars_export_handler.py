from __future__ import annotations

import datetime
import io
import json
import logging
import threading
from bisect import bisect_left, bisect_right
from concurrent.futures import Future
from contextlib import contextmanager
from unittest.mock import MagicMock

import grpc
import polars as pl
import pytest
import requests
from google.rpc import error_details_pb2, status_pb2

from nominal.core import NominalClient
from nominal.core.bounds import Bounds
from nominal.core.channel import ChannelDataType
from nominal.exceptions import NominalError, NominalInvalidArgumentError, NominalPermissionDeniedError
from nominal.experimental.http_transcoding import with_http_shim
from nominal.protos.compute.v1 import (
    execution_results_pb2,
)
from nominal.protos.exportjobs.v1 import export_jobs_pb2 as jobs
from nominal.protos.sql.v1 import sql_pb2
from nominal.thirdparty.polars._export_jobs import (
    _POLL_FAILURES_TOLERATED,
    DIRECT_SQL_POINTS,
    MAX_SQL_QUERY_LENGTH,
    direct_points,
    download_export,
)
from nominal.thirdparty.polars._frames import read_compute_frames, read_raw_frames
from nominal.thirdparty.polars._point_counts import PointEstimate, _estimate_response
from nominal.thirdparty.polars.polars_export_handler import (
    PolarsExportHandler,
    _export_job,
    _ExportJob,
)
from nominal.ts import Relative

TEN_SECONDS_NS = 10_000_000_000
TWENTY_SECONDS_NS = 20_000_000_000


def test_numeric_and_categorical_bucket_rates(make_numeric_response, make_enum_response):
    """Bucket counts give a peak rate and a complete total; an unrecognized response gives no estimate."""
    assert _estimate_response(make_numeric_response([50, 75]), TWENTY_SECONDS_NS, 2) == PointEstimate(7.5, 125)
    assert _estimate_response(make_enum_response([{0: 30, 1: 20}, {0: 10}]), TWENTY_SECONDS_NS, 2) == PointEstimate(
        5, 60
    )
    assert _estimate_response(execution_results_pb2.ComputationResult(), TEN_SECONDS_NS, 2) is None


@pytest.mark.parametrize("kind", ["numeric", "categorical", "log"])
@pytest.mark.parametrize(("times", "peak"), [([], 0), ([1, 6, 11], 0.2), ([1, 1], 0.1)])
def test_undecimated_rate_uses_sample_spacing(kind, times, peak):
    """Raw samples are sized by their closest spacing, ignoring repeated timestamps."""
    result = execution_results_pb2.ComputationResult()
    series = getattr(result, f"{kind}_samples")
    series.SetInParent()
    for second in times:
        series.samples.add().timestamp.seconds = second
    assert _estimate_response(result, TWENTY_SECONDS_NS, 100) == PointEstimate(peak, len(times))


@pytest.mark.parametrize("kind", ["numeric", "categorical", "log"])
def test_single_sample_estimate(kind):
    """A single-sample response counts one point across the requested span."""
    result = execution_results_pb2.ComputationResult()
    getattr(result, f"{kind}_sample").sample.timestamp.nanos = 123
    assert _estimate_response(result, TEN_SECONDS_NS, 100) == PointEstimate(0.1, 1)


def set_storage_types(mock_client, rows, *, multiple_tags=(), count=None):
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    types = {}
    for name, kind in rows:
        types.setdefault(name, []).append(kind)
    payload = "\n".join(
        json.dumps({"channel": name, "kinds": kinds, "tag_sets": 2 if name in multiple_tags else 1})
        for name, kinds in types.items()
    ).encode()
    query = mock_client._clients.sql.Query
    query.return_value = [sql_pb2.SqlServiceQueryResponse(payload=payload)]
    if count is not None:
        result = sql_pb2.SqlServiceQueryResponse(payload=json.dumps({"n": count}).encode())
        query.side_effect = [query.return_value, [result]]


@pytest.mark.parametrize(
    ("rates", "budget", "cap", "expected"),
    [
        ([100, 100, 50], 250, 3, [([0, 1, 2], None)]),
        ([200] * 5, 500, 5, [([0, 1], None), ([2, 3], None), ([4], None)]),
        ([10_000, 100], 500, 2, [([0], PointEstimate(10_000, None)), ([1], None)]),
        ([1, 0, 0], 1000, 2, [([0, 1], None), ([2], None)]),
        ([], 1000, 2, []),
    ],
)
def test_channel_groups_respect_both_budgets(mock_client, make_channel, rates, budget, cap, expected):
    """Groups stay within the point budget and channel cap, and an oversized channel gets shorter jobs."""
    channels = [make_channel(str(i)) for i in range(len(rates))]
    handler = PolarsExportHandler(mock_client, points_per_request=budget, channels_per_request=cap)
    groups = handler._channel_groups(
        channels,
        {(ch.data_source, ch.name): PointEstimate(rate, None) for ch, rate in zip(channels, rates)},
        10**9,
        set(),
    )
    assert [([int(ch.name) for ch in group], size) for group, size in groups] == expected


def test_offset_first_bucket_does_not_split_a_steady_channel_into_tiny_requests(
    mock_client,
    mock_clients,
    make_channel,
    make_series_count_response,
    make_compute_result,
    make_numeric_response,
):
    """Bucket labels offset from the range start do not inflate a steady channel's peak rate."""
    channel = make_channel("steady")
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    summary = make_numeric_response([6] * 100)
    for i, bucket in enumerate(summary.numeric_buckets.buckets):
        ns = 7751995 + i * 600_000_000
        bucket.end.seconds, bucket.end.nanos = divmod(ns, 10**9)
    mock_client._clients.compute.BatchComputeWithUnits.return_value.results = [make_compute_result(success=summary)]
    plan = PolarsExportHandler(mock_client, points_per_request=60)._compute_export_jobs(
        [channel], Bounds(0, 60 * 10**9), batch_duration=datetime.timedelta(minutes=1)
    )
    assert len(list(next(plan))) == 10


@pytest.mark.parametrize(("series_count", "expected_jobs"), [(1, 1), (2, 2)])
def test_request_budget_uses_total_only_for_known_single_series(
    mock_client,
    mock_clients,
    make_channel,
    make_numeric_response,
    make_compute_result,
    make_series_count_response,
    make_enriched_dataset,
    series_count,
    expected_jobs,
):
    """A complete count caps a burst's projected size only when the channel matches one series."""
    channels = [make_channel("a"), make_channel("b")]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([series_count] * 2)
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    set_storage_types(mock_client, [(ch.name, "DOUBLE") for ch in channels])
    # Both channels have six samples in a burst. Projecting the peak over a minute
    # would split them even though the entire selection fits in one request.
    summary = make_numeric_response([3, 3], bucket_interval_seconds=1)
    mock_client._clients.compute.BatchComputeWithUnits.return_value.results = [
        make_compute_result(success=summary) for _ in channels
    ]
    plan = PolarsExportHandler(mock_client, points_per_request=300)._compute_export_jobs(
        channels, Bounds(0, 60 * 10**9), batch_duration=datetime.timedelta(minutes=1)
    )
    assert len(list(next(plan))) == expected_jobs


@pytest.mark.parametrize("seconds", [6000, 12 * 86400])
def test_sparse_bursts_split_by_sample_count(
    mock_client,
    mock_clients,
    make_channel,
    make_numeric_response,
    make_compute_result,
    make_series_count_response,
    make_enriched_dataset,
    seconds,
):
    """Each channel gets 1,000 samples per job across long gaps and disjoint inclusive bounds."""
    channels = [make_channel("left"), make_channel("right")]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 1])
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    set_storage_types(mock_client, [(ch.name, "DOUBLE") for ch in channels])
    clocks = {
        ch.name: [offset + burst + i * 100_000 for burst in (0, 5998 * 10**9) for i in range(20_000)]
        for ch, offset in zip(channels, [0, 50_000])
    }

    def summary(clock, coarse):
        groups = [clock] if coarse else [clock[:20_000], clock[20_000:]]
        result = make_numeric_response([len(group) for group in groups])
        for bucket, group in zip(result.numeric_buckets.buckets, groups):
            bucket.statistics.first.timestamp.seconds, bucket.statistics.first.timestamp.nanos = divmod(group[0], 10**9)
            bucket.statistics.last.timestamp.seconds, bucket.statistics.last.timestamp.nanos = divmod(group[-1], 10**9)
        return make_compute_result(success=result)

    compute = mock_client._clients.compute.BatchComputeWithUnits
    coarse = seconds == 12 * 86400
    compute.side_effect = [
        MagicMock(results=[summary(clock, coarse) for clock in clocks.values()]),
        MagicMock(results=[summary(clock, False) for clock in clocks.values()]),
    ]
    end = seconds * 10**9 - 1
    plan = PolarsExportHandler(mock_client, points_per_request=1000)._compute_export_jobs(
        channels, Bounds(0, end), batch_duration=datetime.timedelta(seconds=seconds)
    )
    (jobs,) = map(list, plan)
    if coarse:
        # Both channels are refined together, each over its own observed endpoints.
        assert compute.call_count == 2
        assert [(i.start.nanos, i.end.nanos) for i in compute.call_args.args[0].inputs] == [
            (clock[0] % 10**9, clock[-1] % 10**9) for clock in clocks.values()
        ]
    else:
        assert compute.call_count == 1
    for ch in channels:
        bounds = [job.bounds for job in jobs if ch in job.channels]
        clock = clocks[ch.name]
        assert len(bounds) == 40
        assert bounds[0].start == 0 and bounds[-1].end == end
        assert all(a.end + 1 == b.start for a, b in zip(bounds, bounds[1:]))
        assert [bisect_right(clock, b.end) - bisect_left(clock, b.start) for b in bounds] == [1000] * 40


def test_burst_slices_clip_to_window_and_keep_equal_timestamps_together(make_numeric_response):
    """Repeated timestamps stay in one job and a partially overlapping bucket splits inside the output window."""
    summary = make_numeric_response([5, 11])
    for bucket, (first, last) in zip(summary.numeric_buckets.buckets, [(10, 10), (100, 200)]):
        bucket.statistics.first.timestamp.nanos = first
        bucket.statistics.last.timestamp.nanos = last
    size = _estimate_response(summary, 300, 100, budget=2)
    assert list(size.request_slices(Bounds(0, 99), 2)) == [Bounds(0, 99)]
    assert list(size.request_slices(Bounds(116, 159), 2)) == [Bounds(116, 139), Bounds(140, 159)]
    assert list(size.request_slices(Bounds(201, 300), 2)) == [Bounds(201, 300)]


def test_auto_sizing_keeps_channels_with_failed_rates(
    mock_client, mock_clients, make_channel, make_compute_result, make_numeric_response, make_series_count_response
):
    """Confirmed channels survive a failed estimate, while successful zero-rate results are excluded."""
    channels = [
        make_channel("known", ChannelDataType.DOUBLE),
        make_channel("none_rate", ChannelDataType.DOUBLE),
        make_channel("zero_rate", ChannelDataType.DOUBLE),
    ]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 1, 1])
    mock_client._clients.compute.BatchComputeWithUnits.return_value = MagicMock(
        results=[
            make_compute_result(success=make_numeric_response([50, 100])),
            make_compute_result(error="compute failed"),
            make_compute_result(success=make_numeric_response([])),
        ]
    )

    handler = PolarsExportHandler(client=mock_client)
    jobs = handler._compute_export_jobs(channels, Bounds(0, TEN_SECONDS_NS))

    exported_names = {ch.name for job_list in jobs for job in job_list for ch in job.channels}
    assert exported_names == {"known", "none_rate"}


@pytest.mark.parametrize("failure", ["unavailable", "missing", "malformed", "no-count"])
def test_explicit_point_budget_fails_before_export_when_counts_are_unknown(
    mock_client, mock_clients, make_channel, make_compute_result, make_series_count_response, failure
):
    """An explicit point budget raises before any job starts when a channel cannot be sized."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    sample = mock_client._clients.compute.BatchComputeWithUnits
    if failure == "unavailable":
        sample.side_effect = RuntimeError("service unavailable")
    elif failure == "no-count":
        summary = execution_results_pb2.ComputationResult()
        summary.numeric_buckets.buckets.add().statistics.mean = 13
        sample.return_value.results = [make_compute_result(success=summary)]
    else:
        sample.return_value.results = [] if failure == "missing" else [make_compute_result()]
    handler = PolarsExportHandler(mock_client, points_per_request=10)
    with pytest.raises(RuntimeError, match="Could not size export jobs for 1 channels"):
        next(handler.export([make_channel("signal")], 0, TEN_SECONDS_NS))
    mock_client._clients.export_jobs.CreateExportJob.assert_not_called()


def test_compute_export_jobs_handles_cross_datasource_name_collision(
    mock_client, mock_clients, make_channel, make_compute_result, make_numeric_response, make_series_count_response
):
    """Same-named channels in different datasets are planned separately with their own types."""
    channels = [
        make_channel("temp", ChannelDataType.DOUBLE, data_source="ds-a"),
        make_channel("temp", ChannelDataType.INT, data_source="ds-b"),
    ]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 1])
    mock_client._clients.compute.BatchComputeWithUnits.return_value = MagicMock(
        results=[
            make_compute_result(success=make_numeric_response([50, 100])),
            make_compute_result(success=make_numeric_response([50, 100])),
        ]
    )

    handler = PolarsExportHandler(client=mock_client)
    jobs = handler._compute_export_jobs(channels, Bounds(0, TEN_SECONDS_NS))

    assert {(ch.data_source, ch.name, ch.data_type) for group in jobs for job in group for ch in job.channels} == {
        ("ds-a", "temp", ChannelDataType.DOUBLE),
        ("ds-b", "temp", ChannelDataType.INT),
    }


def test_export_excludes_unsupported_channel_types(
    mock_client, mock_clients, make_channel, make_compute_result, make_series_count_response
):
    """A log-only summary can size the export after unsupported channels are removed."""
    channels = [make_channel("logs", ChannelDataType.LOG), make_channel("mystery", ChannelDataType.UNKNOWN)]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    result = execution_results_pb2.ComputationResult()
    result.log_samples.samples.add().timestamp.seconds = 1
    mock_client._clients.compute.BatchComputeWithUnits.return_value.results = [make_compute_result(success=result)]
    service = mock_client._clients.export_jobs
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    service.CreateExportJob.return_value.export_job.export_id = "job-id"
    service.GetExportJob.return_value.export_job = jobs.ExportJob(
        export_id="job-id", status=jobs.EXPORT_JOB_STATUS_FAILED
    )

    with pytest.raises(RuntimeError, match="job-id.*FAILED"):
        list(PolarsExportHandler(mock_client).export(channels, start=0, end=TEN_SECONDS_NS, buckets=10))

    request = service.CreateExportJob.call_args.args[0]
    assert request.workspace_rid == "workspace"
    definition = request.compute.definition
    assert len(definition.time_domain.columns) == 1
    assert definition.time_domain.columns[0].series.HasField("log")
    assert definition.format.HasField("arrow")
    assert definition.resolution.bucket_count == 10
    service.GetExportJob.assert_called_once_with(jobs.GetExportJobRequest(export_id="job-id"))


def test_completed_compute_export_downloads_arrow(
    mock_client,
    mock_clients,
    make_channel,
    make_series_count_response,
    make_compute_result,
    make_numeric_response,
    monkeypatch,
):
    """A completed compute export yields a typed frame from the presigned file."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    mock_client._clients.compute.BatchComputeWithUnits.return_value = MagicMock(
        results=[make_compute_result(success=make_numeric_response([50, 100]))]
    )
    service = mock_client._clients.export_jobs
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    service.CreateExportJob.return_value.export_job.export_id = "job"
    service.GetExportJob.side_effect = [
        jobs.GetExportJobResponse(
            export_job=jobs.ExportJob(export_id="job", status=jobs.EXPORT_JOB_STATUS_IN_PROGRESS)
        ),
        jobs.GetExportJobResponse(
            export_job=jobs.ExportJob(
                export_id="job",
                status=jobs.EXPORT_JOB_STATUS_COMPLETED,
                files=[jobs.ExportFile(download_url="https://storage.example/file")],
            )
        ),
    ]
    response = MagicMock()
    response.__enter__.return_value.status_code = 200
    response.__enter__.return_value.raw = pl.DataFrame({"timestamp": [0], "0": [12.5]}).write_ipc(None)
    response.__enter__.return_value.raw.seek(0)
    monkeypatch.setattr("requests.get", MagicMock(return_value=response))
    frames = list(
        PolarsExportHandler(mock_client).export(
            [make_channel("timestamp")], start=0, end=TEN_SECONDS_NS, resolution=TEN_SECONDS_NS
        )
    )
    assert len(frames) == 1
    assert frames[0].equals(pl.DataFrame({"timestamp.1": [0.0], "timestamp": [12.5]}))


def test_request_budget_splits_by_rate_without_sample_positions(
    mock_client, mock_clients, make_channel, make_compute_result, make_numeric_response, make_series_count_response
):
    """Explicit sample budgets split a high-rate channel into gapless, disjoint inclusive windows."""
    points_per_request = 500
    parent_range = Bounds(0, TEN_SECONDS_NS)
    batch_duration = datetime.timedelta(seconds=10)
    channel = make_channel("firehose", ChannelDataType.DOUBLE)

    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    mock_client._clients.compute.BatchComputeWithUnits.return_value = MagicMock(
        results=[make_compute_result(success=make_numeric_response([1000, 1000]))]
    )

    handler = PolarsExportHandler(client=mock_client, points_per_request=points_per_request)
    jobs = handler._compute_export_jobs([channel], parent_range, batch_duration=batch_duration)

    # The busiest 100 ms bucket has 1,000 points, so each 500-point job covers 50 ms.
    (slices,) = map(list, jobs)
    assert len(slices) == 200
    assert all(list(job.channels) == [channel] for job in slices)
    assert [job.bounds.start for job in slices] == list(range(0, TEN_SECONDS_NS, 50_000_000))
    assert all(a.bounds.end + 1 == b.bounds.start for a, b in zip(slices, slices[1:]))
    assert slices[-1].bounds.end == parent_range.end


def test_raw_parquet_uses_typed_points_and_skips_rate_sampling(
    mock_client, mock_clients, make_channel, make_series_count_response, make_enriched_dataset, monkeypatch
):
    """Raw exports preserve Int64 values, adjacent nanoseconds and exact-tag filters."""
    start = 1_800_000_000_000_000_000
    name = "count's"
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([3])
    set_storage_types(mock_client, [(name, "INT64")], count=DIRECT_SQL_POINTS + 1)
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    service = mock_client._clients.export_jobs
    service.CreateExportJob.return_value.export_job.export_id = "raw"
    service.GetExportJob.return_value.export_job = jobs.ExportJob(
        export_id="raw",
        status=jobs.EXPORT_JOB_STATUS_COMPLETED,
        files=[jobs.ExportFile(download_url="https://example.test/raw")],
    )
    payload = io.BytesIO()
    pl.DataFrame({"ts": [start, start + 1], "channel": [name, name], "value": [2**53 + 1, 2**53 + 3]}).with_columns(
        pl.col("ts").cast(pl.Datetime("ns"))
    ).write_parquet(payload)
    payload.seek(0)
    response = MagicMock()
    response.__enter__.return_value.status_code = 200
    response.__enter__.return_value.raw = payload
    monkeypatch.setattr("requests.get", MagicMock(return_value=response))
    frames = list(
        PolarsExportHandler(mock_client).export(
            [make_channel(name, ChannelDataType.DOUBLE)],
            start,
            start + 10_000,
            tags={"flight": "pilot's"},
            batch_duration=datetime.timedelta(seconds=1),
            timestamp_type=Relative("nanoseconds", start),
        )
    )
    assert len(frames) == 1
    assert frames[0].schema[name] == pl.Int64
    assert frames[0].equals(pl.DataFrame({"timestamp": [0.0, 1.0], name: [2**53 + 1, 2**53 + 3]}))
    request = service.CreateExportJob.call_args.args[0]
    assert request.settings.file_format == jobs.EXPORT_FILE_FORMAT_PARQUET
    assert "FROM points_int" in request.sql.query
    assert "'count''s'" in request.sql.query
    assert "tags['flight'] = 'pilot''s'" in request.sql.query
    mock_client._clients.compute.BatchComputeWithUnits.assert_not_called()


def test_direct_sql_reuses_summary_and_restores_native_clocks(
    mock_client,
    mock_clients,
    make_channel,
    make_series_count_response,
    make_enriched_dataset,
    make_numeric_response,
    make_compute_result,
):
    """Use the existing full-range summary without a SQL count, and restore names by ID even out of order."""
    names = ["first's", "timestamp", "0"]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 1, 1])
    clients = mock_client._clients
    clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    set_storage_types(mock_client, [(name, "INT64") for name in names])
    clients.compute.BatchComputeWithUnits.return_value.results = [
        make_compute_result(success=make_numeric_response([count])) for count in (2, 1, 1)
    ]
    data = io.BytesIO()
    pl.DataFrame(
        {"ts": [0, 0, 1, 2], "channel": [2, 1, 0, 0], "value": [5, 6, 7, 2**60 + 1]},
        schema_overrides={"ts": pl.Datetime("ns"), "channel": pl.UInt8},
    ).write_ipc_stream(data)
    clients.sql.Query.side_effect = [
        clients.sql.Query.return_value,
        [sql_pb2.SqlServiceQueryResponse(payload=data.getvalue())],
    ]
    frames = list(
        PolarsExportHandler(mock_client, num_workers=1).export(
            [make_channel(name) for name in names],
            0,
            600 * 10**9,
            join_batches=False,
            timestamp_type=Relative("nanoseconds", 0),
        )
    )
    assert {tuple(df.columns[1:]) for df in frames} == {("first's",), ("timestamp", "0")}
    values = {name: df[name].to_list() for df in frames for name in df.columns[1:]}
    assert values == {"first's": [7, 2**60 + 1], "timestamp": [6], "0": [5]}
    assert "WHEN channel = 'first''s' THEN 0" in clients.sql.Query.call_args.args[0].query
    clients.export_jobs.CreateExportJob.assert_not_called()


def test_joined_direct_sql_counts_each_window_and_preserves_channel_names(
    mock_client,
    mock_clients,
    make_channel,
    make_series_count_response,
    make_enriched_dataset,
    make_numeric_response,
    make_compute_result,
):
    """A large total can still fit per window. Only the count query is capped, even for an empty window."""
    names = ["1", "rpm"]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 1])
    clients = mock_client._clients
    clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    set_storage_types(mock_client, [(name, "INT64") for name in names])
    clients.compute.BatchComputeWithUnits.return_value.results = [
        make_compute_result(success=make_numeric_response([DIRECT_SQL_POINTS // 2 + 1])) for _ in names
    ]
    points = pl.DataFrame(
        {"ts": [1, 2, 2], "channel": [1, 1, 0], "value": [10, 20, 2**60 + 1]},
        schema_overrides={"ts": pl.Datetime("ns", "UTC"), "channel": pl.UInt8},
    )
    query = clients.sql.Query
    query.side_effect = [
        query.return_value,
        [sql_pb2.SqlServiceQueryResponse(payload=b'{"n":3}')],
        [sql_pb2.SqlServiceQueryResponse(payload=points.write_ipc_stream(None).getvalue())],
        [sql_pb2.SqlServiceQueryResponse(payload=b'{"n":0}')],
        [sql_pb2.SqlServiceQueryResponse(payload=points.clear().write_ipc_stream(None).getvalue())],
    ]
    handler = PolarsExportHandler(mock_client, num_workers=1, points_per_request=DIRECT_SQL_POINTS * 2)
    (frame,) = handler.export(
        [make_channel(name) for name in names],
        0,
        TWENTY_SECONDS_NS,
        batch_duration=datetime.timedelta(seconds=10),
        timestamp_type=Relative("nanoseconds", 0),
    )
    assert frame.to_dict(as_series=False) == {"timestamp": [1, 2], "1": [None, 2**60 + 1], "rpm": [10, 20]}
    _, count, data, empty_count, empty_data = [call.args[0].query for call in query.call_args_list]
    for estimate, read in [(count, data), (empty_count, empty_data)]:
        assert f"LIMIT {DIRECT_SQL_POINTS + 1}" in estimate
        assert "LIMIT" not in read
        assert estimate.split(" WHERE ")[1].split(" LIMIT ")[0] == read.split(" WHERE ")[1].split(" ORDER BY ")[0]
    clients.export_jobs.CreateExportJob.assert_not_called()


def test_split_query_does_not_apply_a_large_total_to_each_half(make_channel):
    """A batch split by SQL length needs fresh counts for the smaller channel selections."""
    channels = [make_channel("a" * (MAX_SQL_QUERY_LENGTH // 3)), make_channel("b" * (MAX_SQL_QUERY_LENGTH * 2 // 3))]
    job = _ExportJob(channels, Bounds(1, 2), {}, raw_kind="points_int", point_count=DIRECT_SQL_POINTS + 1)
    halves = list(job.fit_query_limit())
    assert [part.channels for part in halves] == [channels[:1], channels[1:]]
    assert all(part.point_count is None for part in halves)


def test_long_channel_ids_skip_direct_sql_without_counting(mock_client, make_channel, no_stop):
    """The plain Parquet query fits, but repeating the names in a CASE expression would exceed the limit."""
    job = _ExportJob([make_channel("x" * (MAX_SQL_QUERY_LENGTH // 2))], Bounds(1, 2), {}, raw_kind="points_int")
    assert len(job.sql_query) < MAX_SQL_QUERY_LENGTH
    assert direct_points(mock_client, job.raw_kind, job.channels, job.sql_filter, None, no_stop) is None
    mock_client._clients.sql.Query.assert_not_called()


def test_direct_size_limit_discards_partial_result_and_retries_parquet(
    mock_client, make_channel, no_stop, fake_rpc_error, monkeypatch
):
    """The full Parquet retry uses the same bounds and tags, without exposing any partial Arrow data."""
    status = status_pb2.Status(code=3)
    status.details.add().Pack(
        error_details_pb2.ErrorInfo(domain="nominal.sql.v1", reason="SQL_ERROR_RESULT_SIZE_EXCEEDED")
    )

    def stream(request):
        yield sql_pb2.SqlServiceQueryResponse(payload=b"partial")
        raise fake_rpc_error(
            grpc.StatusCode.INVALID_ARGUMENT, "over limit", (("grpc-status-details-bin", status.SerializeToString()),)
        )

    clients = mock_client._clients
    clients.resolve_default_workspace_rid.return_value = "workspace"
    clients.sql.Query.side_effect = stream
    job = _ExportJob(
        [make_channel("counter")], Bounds(1, 2), {"flight": "A"}, raw_kind="points_int", point_count=DIRECT_SQL_POINTS
    )

    @contextmanager
    def download(_, request, _stop):
        assert request.sql.query.split(" WHERE ")[1] == clients.sql.Query.call_args.args[0].query.split(" WHERE ")[1]
        file = io.BytesIO()
        pl.DataFrame(
            {"ts": [1], "channel": ["counter"], "value": [2**60 + 1]}, schema_overrides={"ts": pl.Datetime("ns")}
        ).write_parquet(file)
        file.seek(0)
        yield file

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    (frame,) = _export_job(job, mock_client, "timestamp", True, no_stop)
    assert frame.to_dict(as_series=False) == {"timestamp": [1], "counter": [2**60 + 1]}


def test_direct_sql_http_size_limit_selects_parquet(mock_client, make_channel, no_stop, monkeypatch):
    """A size rejection from the HTTP gateway selects the same Parquet fallback as gRPC."""
    client = with_http_shim(NominalClient.from_token("test", "https://example.test/api"))
    mock_client._clients.sql = client._clients.sql
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    response = requests.Response()
    response.status_code = 400
    response.headers["Content-Type"] = "application/json"
    response.raw = io.BytesIO(b'{"errorCode":"INVALID_ARGUMENT","errorName":"NominalSqlV1:SqlErrorResultSizeExceeded"}')
    monkeypatch.setattr(requests.Session, "send", MagicMock(return_value=response))

    job = _ExportJob([make_channel("counter")], Bounds(1, 2), {}, raw_kind="points_int")
    assert direct_points(mock_client, job.raw_kind, job.channels, job.sql_filter, 1, no_stop) is None


@pytest.mark.parametrize("metadata", [(), (("grpc-status-details-bin", b"invalid"),)])
def test_direct_sql_invalid_arguments_are_not_replayed(mock_client, make_channel, no_stop, fake_rpc_error, metadata):
    """Neither a similar error message nor undecodable metadata authorizes another query."""
    clients = mock_client._clients
    clients.resolve_default_workspace_rid.return_value = "workspace"
    clients.sql.Query.side_effect = fake_rpc_error(
        grpc.StatusCode.INVALID_ARGUMENT, "SQL_ERROR_RESULT_SIZE_EXCEEDED", metadata
    )
    job = _ExportJob([make_channel("signal")], Bounds(0, 1), {}, raw_kind="points_double", point_count=1)
    with pytest.raises(NominalInvalidArgumentError):
        _export_job(job, mock_client, "timestamp", True, no_stop)
    clients.export_jobs.CreateExportJob.assert_not_called()


@pytest.mark.parametrize("integer", [17, 2**53 + 1])
@pytest.mark.parametrize("split", [False, True], ids=["native-frame", "joined-across-requests"])
def test_raw_numeric_type_change_logs_only_on_rounding(
    mock_client,
    mock_clients,
    make_channel,
    make_enriched_dataset,
    make_series_count_response,
    make_compute_result,
    make_numeric_response,
    monkeypatch,
    integer,
    split,
    caplog,
):
    """Mixed numeric samples use Float64 and log rounding within a job and across jobs."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    set_storage_types(mock_client, [("signal", "DOUBLE"), ("signal", "INT64")])
    mock_client._clients.compute.BatchComputeWithUnits.return_value.results = [
        make_compute_result(success=make_numeric_response([2]))
    ]
    data = pl.DataFrame(
        {"ts": [0, 10**9], "channel": ["signal", "signal"], "value": [None, 1.5], "integer_value": [integer, None]},
        schema={"ts": pl.Datetime("ns"), "channel": pl.String, "value": pl.Float64, "integer_value": pl.Int64},
    )
    files = iter(data.iter_slices(1) if split else [data])

    @contextmanager
    def download(_, request, _stop):
        assert "UNION ALL" in request.sql.query
        file = io.BytesIO()
        next(files).write_parquet(file)
        file.seek(0)
        yield file

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    handler = PolarsExportHandler(mock_client, points_per_request=1 if split else None, num_workers=1)
    frames = handler.export(
        [make_channel("signal")], 0, 2 * 10**9, batch_duration=datetime.timedelta(seconds=2), join_batches=split
    )
    (frame,) = frames
    assert frame.to_dict(as_series=False) == {"timestamp": [0.0, 1.0], "signal": [float(integer), 1.5]}
    if integer == 17:
        assert "lost precision" not in caplog.text
    else:
        assert "Channel 'signal' lost precision converting from Int64 to Float64" in caplog.messages


@pytest.mark.parametrize("kinds", [("UINT64",), ("INT64", "STRING")])
def test_unsupported_storage_fails_before_export(
    mock_client, mock_clients, make_channel, make_enriched_dataset, make_series_count_response, kinds
):
    """Reject a lossy selection before starting even the supported channel's job."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 1])
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    set_storage_types(mock_client, [("speed", "DOUBLE")] + [("counter", kind) for kind in kinds])
    frames = PolarsExportHandler(mock_client).export([make_channel("speed"), make_channel("counter")], 0, 1)
    with pytest.raises(ValueError, match=f"counter.*{kinds[0]}"):
        next(frames)
    mock_client._clients.export_jobs.CreateExportJob.assert_not_called()


@pytest.mark.parametrize(
    ("point_target", "join_batches", "buckets", "fixed_windows"),
    [
        pytest.param(None, False, None, True, id="native"),
        pytest.param(25_000_000, False, None, False, id="explicit-frame-target"),
        pytest.param(None, True, None, False, id="joined"),
        pytest.param(None, False, 100, False, id="decimated"),
    ],
)
def test_automatic_window_sizing(
    mock_client,
    mock_clients,
    make_channel,
    make_series_count_response,
    make_enriched_dataset,
    make_numeric_response,
    make_compute_result,
    point_target,
    join_batches,
    buckets,
    fixed_windows,
):
    """Only an unjoined full-resolution export with no size options skips rate sampling for fixed windows."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    set_storage_types(mock_client, [("signal", "DOUBLE")])
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    sample = mock_client._clients.compute.BatchComputeWithUnits
    sample.return_value = MagicMock(results=[make_compute_result(success=make_numeric_response([10]))])
    end = 310_000_000_000
    plan = PolarsExportHandler(mock_client, points_per_dataframe=point_target)._compute_export_jobs(
        [make_channel("signal")], Bounds(0, end), join_batches=join_batches, buckets=buckets
    )
    bounds = [job.bounds for window in plan for job in window]
    if fixed_windows:
        assert bounds == [Bounds(0, 299_999_999_999), Bounds(300_000_000_000, end)]
        sample.assert_not_called()
    else:
        assert bounds == [Bounds(0, end)]
        sample.assert_called_once()


@pytest.mark.parametrize(
    ("kinds", "multiple_tags", "first_window_seconds"),
    [
        pytest.param(["INT64"], False, 300, id="multiple-files"),
        pytest.param(["INT64"], True, 120, id="multiple-tags"),
        pytest.param(["INT64", "DOUBLE"], False, 120, id="mixed-storage"),
    ],
)
def test_native_windows_across_files(
    mock_client,
    mock_clients,
    make_channel,
    make_enriched_dataset,
    make_series_count_response,
    kinds,
    multiple_tags,
    first_window_seconds,
):
    """Only widen across files when the window cannot change the source or numeric type."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([2])
    set_storage_types(
        mock_client, [("counter", kind) for kind in kinds], multiple_tags={"counter"} if multiple_tags else ()
    )
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    plan = PolarsExportHandler(mock_client)._compute_export_jobs(
        [make_channel("counter")], Bounds(0, 3600 * 10**9), join_batches=False
    )
    (first,) = next(plan)
    assert first.bounds == Bounds(0, first_window_seconds * 10**9 - 1)
    assert first.raw_kind is not None
    mock_client._clients.compute.BatchComputeWithUnits.assert_not_called()


@pytest.mark.parametrize(
    ("minutes", "count", "expected_windows"),
    [
        pytest.param(35, 6000, 1, id="sparse-within-one-wave"),
        pytest.param(7 * 1440, 30_240_000, 31, id="week-at-50-hz"),
        pytest.param(7 * 1440, None, 2016, id="missing"),
        pytest.param(7 * 1440, "paged", 2016, id="paged"),
    ],
)
def test_long_native_numeric_export_uses_complete_counts(
    mock_client,
    mock_clients,
    make_channel,
    make_enriched_dataset,
    make_series_count_response,
    make_numeric_response,
    make_compute_result,
    minutes,
    count,
    expected_windows,
):
    """Only complete counts can widen the default window for sparse numeric data."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    set_storage_types(mock_client, [("signal", "DOUBLE")])
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    compute = mock_client._clients.compute.BatchComputeWithUnits
    if count == "paged":
        summary = execution_results_pb2.ComputationResult()
        summary.numeric_samples.samples.add().timestamp.seconds = 1
        summary.numeric_samples.next_page_token = "next"
        compute.return_value.results = [make_compute_result(success=summary)]
    else:
        compute.return_value.results = (
            [] if count is None else [make_compute_result(success=make_numeric_response([count]))]
        )
    end = minutes * 60 * 10**9 - 1
    plan = PolarsExportHandler(mock_client)._compute_export_jobs(
        [make_channel("signal")], Bounds(0, end), join_batches=False
    )
    windows = [job.bounds for group in plan for job in group]
    assert len(windows) == expected_windows
    assert windows[0].start == 0 and windows[-1].end == end
    compute.assert_called_once()


@pytest.mark.parametrize("missing_error", ["LogicalSeries:UnableToResolve", "Compute:SelectSeriesResolvedNoChannels"])
@pytest.mark.parametrize("batch_duration", [None, datetime.timedelta(seconds=10)])
def test_derived_tag_selects_only_matching_channels_despite_zero_series_counts(
    missing_error,
    batch_duration,
    mock_client,
    mock_clients,
    make_channel,
    make_enriched_dataset,
    make_series_count_response,
    make_compute_result,
    make_numeric_response,
):
    """A derived input can add a tag that does not exist on the stored series."""
    stored = make_channel("stored", data_source="physical")
    derived = make_channel("derived", data_source="view")
    other = make_channel("other", data_source="view")
    unsized = make_channel("unsized", data_source="view")
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([0, 0, 0, 0])
    mock_client._clients.compute.BatchComputeWithUnits.return_value.results = [
        make_compute_result(success=make_numeric_response([3])),
        make_compute_result(error=missing_error),
        # Open-ended ranges can fail sizing even though the series can be exported.
        make_compute_result(error="Compute:ResolutionIntervalTooSmallForRange"),
    ]
    mock_client._clients.catalog.get_enriched_datasets.return_value = [
        make_enriched_dataset("physical"),
        make_enriched_dataset("view", derived_definition=MagicMock()),
    ]
    tags = {"source": "daq1"}
    plan = PolarsExportHandler(mock_client)._compute_export_jobs(
        [stored, derived, other, unsized],
        Bounds(0, TEN_SECONDS_NS - 1),
        tags=tags,
        batch_duration=batch_duration,
    )
    (job,) = (job for window in plan for job in window)
    assert job.raw_kind is None
    assert list(job.channels) == [derived, unsized]
    assert job.tags == tags
    mock_client._clients.compute.BatchComputeWithUnits.assert_called_once()


def test_derived_tag_check_supplies_the_window_estimate(
    mock_client,
    mock_clients,
    make_channel,
    make_enriched_dataset,
    make_series_count_response,
    make_compute_result,
    make_numeric_response,
):
    """Channels with stored and derived tags share a catalog lookup and each contribute one rate."""
    channels = [make_channel(name, data_source="view") for name in ("stored_tag", "added_tag")]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 0])
    catalog = mock_client._clients.catalog.get_enriched_datasets
    catalog.return_value = [make_enriched_dataset("view", derived_definition=MagicMock())]
    compute = mock_client._clients.compute.BatchComputeWithUnits
    compute.side_effect = [
        MagicMock(results=[make_compute_result(success=make_numeric_response([count]))]) for count in (8, 2)
    ]

    plan = PolarsExportHandler(mock_client, points_per_dataframe=5, points_per_request=10)._compute_export_jobs(
        channels, Bounds(0, TEN_SECONDS_NS), tags={"source": "daq1"}
    )
    jobs = [job for window in plan for job in window]
    assert [job.bounds for job in jobs] == [Bounds(0, 4_999_999_999), Bounds(5_000_000_000, TEN_SECONDS_NS)]
    # With a point budget, the faster channel goes first even when its rate came from tag resolution.
    for job in jobs:
        assert job.raw_kind is None
        assert [ch.name for ch in job.channels] == ["added_tag", "stored_tag"]
    catalog.assert_called_once()
    inputs = [item for call in compute.call_args_list for item in call.args[0].inputs]
    assert len(inputs) == 2
    assert inputs[0] != inputs[1]


def test_raw_jobs_require_plain_dataset_and_single_series(
    mock_client, mock_clients, make_channel, make_enriched_dataset, make_series_count_response
):
    """Use compute for ambiguous series and derived datasets even without decimation."""
    channels = [
        make_channel("raw", data_source="physical"),
        make_channel("multi", data_source="physical"),
        make_channel("derived", data_source="view"),
    ]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 2, 1])
    set_storage_types(mock_client, [("raw", "DOUBLE"), ("multi", "DOUBLE")], multiple_tags={"multi"})
    mock_client._clients.catalog.get_enriched_datasets.return_value = [
        make_enriched_dataset("physical"),
        make_enriched_dataset("view", derived_definition=MagicMock()),
    ]
    plan = PolarsExportHandler(mock_client)._compute_export_jobs(
        channels, Bounds(0, TEN_SECONDS_NS), batch_duration=datetime.timedelta(seconds=10)
    )
    assert {ch.name: job.raw_kind for group in plan for job in group for ch in job.channels} == {
        "raw": "points_double",
        "multi": None,
        "derived": None,
    }


def test_unjoined_raw_frames_follow_exact_sample_times(
    mock_client, mock_clients, make_channel, make_series_count_response, make_enriched_dataset, monkeypatch
):
    """One SQL download can contain shared, unequal, and partially coincident clocks."""
    names = ["slow", "fast", "timestamp", "jitter", "empty"]
    clocks = [[0, 4], [0, 1, 4], [0, 1, 4], [0, 2, 4], []]
    points = (
        pl.DataFrame(
            [(ts, name, 2**53 + i + ts) for i, (name, clock) in enumerate(zip(names, clocks)) for ts in clock],
            schema=["ts", "channel", "value"],
            orient="row",
        )
        .sort("ts")
        .with_columns(pl.col("ts").cast(pl.Datetime("ns")))
    )
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1] * len(names))
    set_storage_types(mock_client, [(n, "INT64") for n in names], count=DIRECT_SQL_POINTS + 1)
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    requests = []

    @contextmanager
    def download(_, request, _stop):
        requests.append(request)
        payload = io.BytesIO()
        points.write_parquet(payload)
        payload.seek(0)
        yield payload

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    frames = list(
        PolarsExportHandler(mock_client).export(
            [make_channel(name, ChannelDataType.INT) for name in names],
            0,
            4,
            join_batches=False,
            timestamp_type=Relative("nanoseconds", 0),
        )
    )
    assert len(requests) == 1
    assert requests[0].HasField("sql")
    assert {tuple(df.columns[1:]) for df in frames} == {("slow",), ("fast", "timestamp"), ("jitter",)}
    for df in frames:
        for name in df.columns[1:]:
            i = names.index(name)
            assert df["timestamp.1"].to_list() == clocks[i]
            assert df[name].to_list() == [2**53 + i + ts for ts in clocks[i]]


@pytest.mark.parametrize(
    ("join_batches", "initial_jobs", "remaining_frames"),
    [(False, [0, 1, 2, 2], [1, 2, 2, 3, 4, 5]), (True, [0, 1], [1, 2, 3, 4, 5])],
)
def test_export_prefetch_preserves_window_order(
    mock_client, make_channel, monkeypatch, join_batches, initial_jobs, remaining_frames
):
    """Later windows are prefetched within the worker limit and still yielded in window order."""
    windows = [Bounds(i, i) for i in range(6)]
    jobs = {window: [_ExportJob(channels=[make_channel("left")], bounds=window, tags={})] for window in windows}
    # Two channel groups in the third window require two worker slots.
    jobs[windows[2]].append(_ExportJob(channels=[make_channel("right")], bounds=windows[2], tags={}))
    submitted = []

    def submit(_fn, job, *_args):
        submitted.append(job.bounds.start)
        future = Future()
        future.set_result([pl.DataFrame({"timestamp": [job.bounds.start], job.channels[0].name: [10]})])
        return future

    pool = MagicMock()
    pool.submit.side_effect = submit
    monkeypatch.setattr("concurrent.futures.ThreadPoolExecutor", lambda max_workers: pool)
    handler = PolarsExportHandler(mock_client, num_workers=4)
    frames = handler._export_dataframes(
        iter(jobs.values()), "timestamp", "epoch_nanoseconds", join_batches=join_batches
    )

    assert next(frames)["timestamp"].item() == 0
    assert submitted == initial_jobs
    assert [frame["timestamp"][0] for frame in frames] == remaining_frames


@pytest.mark.parametrize("overlap_count", [2, None])
def test_mixed_raw_job_resolves_ambiguous_channels_for_its_own_window(
    mock_client, mock_clients, make_channel, make_enriched_dataset, make_series_count_response, overlap_count
):
    """A multi-series channel stays in the raw job for windows that match at most one series."""
    channels = [make_channel("slow"), make_channel("fast")]
    ds = mock_clients.grpc_datasource.BatchGetSeriesCounts
    ds.return_value = make_series_count_response([1, 2])
    set_storage_types(mock_client, [("slow", "DOUBLE"), ("fast", "DOUBLE")], multiple_tags={"fast"})
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    tags = {"flight": "a"}
    plan = PolarsExportHandler(mock_client)._compute_export_jobs(
        channels,
        Bounds(0, TWENTY_SECONDS_NS - 1),
        tags=tags,
        batch_duration=datetime.timedelta(seconds=10),
    )
    first = list(next(plan))
    tags["flight"] = "b"
    second = list(next(plan))
    assert second[0].tags == {"flight": "a"}
    assert len(first) == len(second) == 1

    ds.return_value = make_series_count_response([1])
    assert [(job.raw_kind, list(job.channels)) for job in first[0].resolve_sources()] == [("points_double", channels)]
    request = ds.call_args.args[0].queries
    assert len(request) == 1 and request[0].channel == "fast"
    assert request[0].time_range.end.seconds == 9 and request[0].time_range.end.nanos == 999_999_999
    assert request[0].HasField("tag_predicate")

    ds.return_value = make_series_count_response([0])
    assert [(job.raw_kind, list(job.channels)) for job in second[0].resolve_sources()] == [("points_double", channels)]

    if overlap_count is None:
        ds.side_effect = RuntimeError("unavailable")
    else:
        ds.return_value = make_series_count_response([overlap_count])
    assert [(job.raw_kind, list(job.channels)) for job in second[0].resolve_sources()] == [
        ("points_double", channels[:1]),
        (None, channels[1:]),
    ]


def test_multifile_channel_can_use_sql_on_its_own(
    mock_client, mock_clients, make_channel, make_enriched_dataset, make_series_count_response, caplog
):
    """Multiple files with the same tags do not need per-window count requests."""
    channel = make_channel("fast")
    counts = mock_clients.grpc_datasource.BatchGetSeriesCounts
    counts.return_value = make_series_count_response([3])
    set_storage_types(mock_client, [("fast", "DOUBLE")])
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    windows = PolarsExportHandler(mock_client)._compute_export_jobs(
        [channel], Bounds(0, TWENTY_SECONDS_NS - 1), batch_duration=datetime.timedelta(seconds=10)
    )
    assert [source.raw_kind for window in windows for job in window for source in job.resolve_sources()] == [
        "points_double",
        "points_double",
    ]
    counts.assert_called_once()
    assert "multiple series" not in caplog.text


def test_missing_series_count_uses_compute(mock_client, mock_clients, make_channel, make_series_count_response):
    """A channel without a series count uses compute, and a confirmed zero is dropped."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([None, 0])
    plan = PolarsExportHandler(mock_client)._compute_export_jobs(
        [make_channel("external"), make_channel("absent")],
        Bounds(0, 10),
        batch_duration=datetime.timedelta(seconds=1),
    )
    assert [(job.raw_kind, [ch.name for ch in job.channels]) for group in plan for job in group] == [
        (None, ["external"])
    ]


@pytest.mark.parametrize(
    ("paged", "series_count", "target", "first_end"),
    [
        pytest.param(False, 1, None, 6000 * 10**9 - 1, id="complete"),
        pytest.param(True, 1, None, 24_999_999, id="paged"),
        pytest.param(False, 2, None, 24_999_999, id="multiple-series"),
        pytest.param(False, 1, 1, 0, id="over-target"),
    ],
)
def test_joined_burst_window_uses_only_complete_single_series_counts(
    mock_client,
    mock_clients,
    make_channel,
    make_series_count_response,
    make_enriched_dataset,
    make_compute_result,
    paged,
    series_count,
    target,
    first_end,
):
    """Two adjacent samples in 100 minutes should fit one window when the full count is known."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([series_count])
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    set_storage_types(mock_client, [("counter", "INT64")])
    summary = execution_results_pb2.ComputationResult()
    for ns in (0, 1):
        summary.numeric_samples.samples.add().timestamp.nanos = ns
    if paged:
        summary.numeric_samples.next_page_token = "more"
    mock_client._clients.compute.BatchComputeWithUnits.return_value.results = [make_compute_result(success=summary)]
    handler = PolarsExportHandler(mock_client, points_per_dataframe=target)
    plan = handler._compute_export_jobs([make_channel("counter")], Bounds(0, 6000 * 10**9 - 1))
    (first,) = next(plan)
    assert first.bounds == Bounds(0, first_end)


@pytest.mark.parametrize(("target", "window_end"), [(4, 1), (8, 10**9 - 1)])
def test_joined_burst_accounts_for_nulls_and_request_budget(
    mock_client,
    mock_clients,
    make_channel,
    make_series_count_response,
    make_enriched_dataset,
    make_compute_result,
    target,
    window_end,
):
    """Two disjoint pairs need eight joined cells, with at most one sample per job here."""
    channels = [make_channel("left"), make_channel("right")]
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 1])
    mock_client._clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    set_storage_types(mock_client, [(ch.name, "DOUBLE") for ch in channels])
    results = []
    for times in [(0, 1), (2, 3)]:
        summary = execution_results_pb2.ComputationResult()
        for ns in times:
            summary.numeric_samples.samples.add().timestamp.nanos = ns
        results.append(make_compute_result(success=summary))
    mock_client._clients.compute.BatchComputeWithUnits.return_value.results = results
    handler = PolarsExportHandler(mock_client, points_per_dataframe=target, points_per_request=1)
    plan = handler._compute_export_jobs(channels, Bounds(0, 10**9 - 1))
    jobs = list(next(plan))
    assert max(job.bounds.end for job in jobs) == window_end
    assert [job.bounds for job in jobs if job.channels[0].name == "left"] == [Bounds(0, 0), Bounds(1, window_end)]


def test_submicrosecond_window_keeps_channel(
    mock_client, mock_clients, make_channel, make_series_count_response, make_compute_result, make_numeric_response
):
    """A range shorter than the smallest sized window still exports its channel."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    mock_client._clients.compute.BatchComputeWithUnits.return_value.results = [
        make_compute_result(success=make_numeric_response([1]))
    ]
    plan = PolarsExportHandler(mock_client, points_per_dataframe=1, points_per_request=1)._compute_export_jobs(
        [make_channel("edge")], Bounds(0, 10)
    )
    assert [job.bounds for group in plan for job in group] == [Bounds(0, 10)]


def test_joined_export_rejects_duplicate_channel_names(mock_client, make_channel):
    """A joined export of same-named channels from two datasets raises before any job starts."""
    channels = [make_channel("temp", data_source=rid) for rid in ("first", "second")]
    with pytest.raises(ValueError, match="temp.*join_batches=False"):
        list(PolarsExportHandler(mock_client).export(channels, 0, 100))
    mock_client._clients.export_jobs.CreateExportJob.assert_not_called()


def test_joined_subdivisions_keep_tag_expansions_in_one_column(mock_client, make_channel, monkeypatch):
    """A single worker can refill the queue mid-window without splitting tag-expanded columns."""
    channel = make_channel("signal")
    jobs = [_ExportJob([channel], Bounds(i, i), {}) for i in range(2)]

    def export(job, *_):
        i = job.bounds.start
        return [pl.DataFrame({"timestamp": [i], "signal": [None], "signal_a": [i], **({"signal_b": [7]} if i else {})})]

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler._export_job", export)
    frames = PolarsExportHandler(mock_client, num_workers=1)._export_dataframes(
        iter([jobs]), "timestamp", "epoch_nanoseconds", True
    )
    (frame,) = frames
    assert frame.to_dict(as_series=False) == {
        "timestamp": [0.0, 1.0],
        "signal": [None, None],
        "signal_a": [0, 1],
        "signal_b": [None, 7],
    }


def test_joined_slices_keep_submission_order_when_workers_finish_out_of_order(mock_client, make_channel, monkeypatch):
    """The second slice frees a worker for the third before the first slice finishes."""
    third_started = threading.Event()
    jobs = [_ExportJob([make_channel("signal")], Bounds(i, i), {}) for i in range(3)]

    def export(job, *_):
        i = job.bounds.start
        if i == 0:
            assert third_started.wait(3)
        elif i == 2:
            third_started.set()
        return [pl.DataFrame({"timestamp": [i], "signal": [10 + i]})]

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler._export_job", export)
    (frame,) = PolarsExportHandler(mock_client, num_workers=2)._export_dataframes(
        iter([jobs]), "timestamp", "epoch_nanoseconds", join_batches=True
    )
    assert frame.to_dict(as_series=False) == {"timestamp": [0.0, 1.0, 2.0], "signal": [10, 11, 12]}


def test_joined_disjoint_clocks_preserve_both_timestamps(mock_client, make_channel, monkeypatch):
    """Joining jobs with disjoint clocks keeps every timestamp, including a column named like the join suffix."""
    window = Bounds(0, 1)
    jobs = [_ExportJob([make_channel(name)], window, {}) for name in ("slow", "timestamp_right", "empty")]

    def export(job, *_):
        name = job.channels[0].name
        timestamps = {"slow": [0], "timestamp_right": [1], "empty": []}[name]
        return [
            pl.DataFrame({"timestamp": timestamps, name: timestamps}, schema={"timestamp": pl.Int64, name: pl.Int64})
        ]

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler._export_job", export)
    (frame,) = PolarsExportHandler(mock_client)._export_dataframes(iter([jobs]), "timestamp", "epoch_nanoseconds", True)
    assert frame.to_dict(as_series=False) == {
        "timestamp": [0.0, 1.0],
        "slow": [0, None],
        "timestamp_right": [None, 1],
        "empty": [None, None],
    }


def test_first_window_does_not_plan_the_remaining_export(
    mock_client, mock_clients, make_channel, make_series_count_response, monkeypatch
):
    """Planning is lazy: reading the first job does not build jobs for later windows."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    planned = []

    def fit_query_limit(job):
        planned.append(job.bounds)
        return (job,)

    monkeypatch.setattr(_ExportJob, "fit_query_limit", fit_query_limit)
    plan = PolarsExportHandler(mock_client)._compute_export_jobs(
        [make_channel("signal")], Bounds(0, 10**15), batch_duration=datetime.timedelta(seconds=1)
    )
    assert next(next(plan)).bounds == Bounds(0, 10**9 - 1)
    assert planned == [Bounds(0, 10**9 - 1)]


@pytest.mark.parametrize(
    ("reported", "value", "expected"),
    [(ChannelDataType.INT, 0.9, 0), (ChannelDataType.INT, -2.7, -2), (ChannelDataType.DOUBLE, 2**53 + 1, float(2**53))],
)
def test_compute_arrow_logs_lossy_numeric_casts(make_channel, reported, value, expected, caplog):
    """Return converted samples and preserve gaps while logging the affected column."""
    arrow = pl.DataFrame({"timestamp": [1, 2], "0": [value, None]}).write_ipc(None)
    (frame,) = read_compute_frames(arrow, {"0": make_channel("counter", reported)}, "timestamp", joined=True)
    assert frame["counter"].to_list() == [expected, None]
    (record,) = caplog.records
    assert record.levelno == logging.WARNING
    assert "Channel 'counter' lost precision" in record.getMessage()


def test_compute_arrow_overflow_cannot_turn_a_sample_into_a_gap(make_channel):
    """A value outside Int64 has no converted sample to return."""
    arrow = pl.DataFrame({"timestamp": [1, 2], "0": [float(2**63), None]}).write_ipc(None)
    with pytest.raises(ValueError, match="counter.*Int64"):
        read_compute_frames(arrow, {"0": make_channel("counter", ChannelDataType.INT)}, "timestamp", joined=True)


def test_compute_arrow_preserves_exact_integer_values_and_nulls(make_channel, caplog):
    """Integral floats and gaps in tag-expanded columns can safely use the reported integer type."""
    arrow = pl.DataFrame({"timestamp": [1, 2, 3], "0_a": [-2.0, None, 3.0]}).write_ipc(None)
    channels = {"0": make_channel("counter", ChannelDataType.INT)}
    (frame,) = read_compute_frames(arrow, channels, "timestamp", joined=False)
    assert frame["counter_a"].dtype == pl.Int64
    assert frame["counter_a"].to_list() == [-2, None, 3]
    assert "lost precision" not in caplog.text


@pytest.mark.parametrize("stored", [True, False])
def test_log_messages_preserve_literal_text(
    mock_client, mock_clients, make_channel, make_series_count_response, make_enriched_dataset, monkeypatch, stored
):
    """Stored logs use SQL message text and computed logs use Arrow strings without CSV inference."""
    clients = mock_client._clients
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    set_storage_types(mock_client, [("events", "LOG")])
    clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")] if stored else []
    _completed_job(mock_client)
    messages = ["NA", "001"]
    file = io.BytesIO()
    if stored:
        pl.DataFrame(
            {"ts": [1, 2], "channel": ["events", "events"], "value": messages},
            schema_overrides={"ts": pl.Datetime("ns")},
        ).write_parquet(file)
    else:
        pl.DataFrame({"timestamp": [1, 2], "0": messages}).write_ipc(file)
    monkeypatch.setattr("requests.get", MagicMock(return_value=_download_response(file.getvalue())))

    (frame,) = PolarsExportHandler(mock_client).export(
        [make_channel("events", ChannelDataType.LOG)], 0, 10, batch_duration=datetime.timedelta(seconds=1)
    )
    assert frame["events"].to_list() == messages
    if stored:
        assert 'message AS "value" FROM logs' in clients.export_jobs.CreateExportJob.call_args.args[0].sql.query


def test_tag_expansion_cannot_overwrite_a_channel_without_samples(
    mock_client, mock_clients, make_channel, make_series_count_response, monkeypatch
):
    """An empty channel still reserves its name in a joined frame."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([2, 0])
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    _completed_job(mock_client)
    payload = pl.DataFrame({"timestamp": [1], "0_left": [10.0]}).write_ipc(None).getvalue()
    monkeypatch.setattr("requests.get", MagicMock(return_value=_download_response(payload)))

    channels = [make_channel("rpm"), make_channel("rpm_left")]
    with pytest.raises(ValueError, match="rpm_left"):
        list(PolarsExportHandler(mock_client).export(channels, 0, 10, batch_duration=datetime.timedelta(seconds=1)))


def test_tag_expanded_compute_arrow_preserves_string_values(
    mock_client, mock_clients, make_channel, make_series_count_response, monkeypatch
):
    """Tag-expanded compute columns keep the channel's type, including leading zeros and large integers."""
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([2, 1])

    @contextmanager
    def download(_, request, _stop):
        grouped, plain = [col.name for col in request.compute.definition.time_domain.columns]
        yield pl.DataFrame(
            {"timestamp": [123], f"{grouped}_region_eu": ["00042"], plain: [9007199254740993]}
        ).write_ipc(None)

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    channels = [make_channel("timestamp", ChannelDataType.STRING), make_channel("count", ChannelDataType.INT)]
    (df,) = PolarsExportHandler(mock_client).export(channels, 0, 1000, batch_duration=datetime.timedelta(seconds=1))
    assert df["timestamp_region_eu"].to_list() == ["00042"]
    assert df["timestamp"].to_list() == [None]
    assert df["count"].to_list() == [9007199254740993]


def test_a_large_unjoined_window_starts_with_bounded_work(mock_client, make_channel, monkeypatch):
    """The consumer can stop after one frame without planning or submitting the entire window."""
    planned = []

    def jobs():
        for i in range(100):
            planned.append(i)
            yield _ExportJob([make_channel("signal")], Bounds(i, i), {})

    def export(job, *_):
        return [pl.DataFrame({"timestamp": [job.bounds.start], "signal": [1]})]

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler._export_job", export)
    frames = PolarsExportHandler(mock_client, num_workers=3)._export_dataframes(
        iter([jobs()]), "timestamp", "epoch_nanoseconds", join_batches=False
    )
    assert next(frames)["signal"].item() == 1
    frames.close()
    # Three worker slots plus at most one unsubmitted job for lookahead.
    assert len(planned) <= 4


def test_repeated_channel_is_exported_once(
    mock_client, mock_clients, make_channel, make_series_count_response, monkeypatch
):
    """Passing the same channel twice yields one column instead of a duplicate-name failure."""
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    requests = []

    @contextmanager
    def download(_, request, _stop):
        requests.append(request)
        yield pl.DataFrame({"timestamp": [0], "0": [1.5]}).write_ipc(None)

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    channel = make_channel("signal")
    (frame,) = PolarsExportHandler(mock_client).export(
        [channel, channel], 0, 10, batch_duration=datetime.timedelta(seconds=1), buckets=10
    )
    assert frame.columns == ["timestamp", "signal"]
    assert len(requests[0].compute.definition.time_domain.columns) == 1


def test_closing_iterator_does_not_wait_for_a_blocked_worker(mock_client, make_channel, monkeypatch):
    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def export(job, *args):
        if job.bounds.start == 0:
            assert started.wait(5)
            return [pl.DataFrame({"timestamp": [0], "signal": [1]})]
        started.set()
        release.wait(5)
        finished.set()
        return []

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler._export_job", export)
    jobs = [_ExportJob([make_channel("signal")], Bounds(i, i), {}) for i in range(2)]
    frames = PolarsExportHandler(mock_client, num_workers=2)._export_dataframes(
        iter([jobs]), "timestamp", "epoch_nanoseconds", join_batches=False
    )
    try:
        next(frames)
        frames.close()
        assert not finished.is_set()
    finally:
        release.set()
        assert finished.wait(5)


def test_stop_abandons_a_job_that_has_not_finished(mock_client):
    """A stopped export stops polling a running job instead of waiting for it to finish."""
    service = mock_client._clients.export_jobs
    service.CreateExportJob.return_value.export_job.export_id = "slow"
    stop = threading.Event()

    def poll(request):
        stop.set()
        return jobs.GetExportJobResponse(
            export_job=jobs.ExportJob(export_id=request.export_id, status=jobs.EXPORT_JOB_STATUS_IN_PROGRESS)
        )

    service.GetExportJob.side_effect = poll
    with pytest.raises(RuntimeError, match="Stopped waiting for export job slow"):
        with download_export(mock_client, jobs.CreateExportJobRequest(), stop):
            pass
    service.GetExportJob.assert_called_once()


@pytest.fixture
def no_stop(monkeypatch):
    stop = threading.Event()
    monkeypatch.setattr(stop, "wait", lambda seconds: False)
    return stop


def test_poll_deadline_stops_a_stuck_job(mock_client, no_stop, monkeypatch):
    """A job that stays in progress times out without another poll or submission."""
    service = mock_client._clients.export_jobs
    service.CreateExportJob.return_value.export_job.export_id = "stuck"
    running = jobs.ExportJob(export_id="stuck", status=jobs.EXPORT_JOB_STATUS_IN_PROGRESS)
    service.GetExportJob.side_effect = [jobs.GetExportJobResponse(export_job=running), AssertionError("extra poll")]
    clock = MagicMock()
    clock.monotonic.side_effect = lambda: 3600.0 if service.GetExportJob.called else 0.0
    monkeypatch.setattr("nominal.thirdparty.polars._export_jobs.time", clock)

    with pytest.raises(TimeoutError, match="stuck"):
        with download_export(mock_client, jobs.CreateExportJobRequest(), no_stop):
            pytest.fail("A stuck job cannot produce a file")
    service.CreateExportJob.assert_called_once()


def test_poll_outlasts_a_transient_service_failure(mock_client, no_stop, monkeypatch, fake_rpc_error):
    """A status poll that fails with a retryable code is repeated, so a brief outage does not end the export."""
    _completed_job(mock_client)
    service = mock_client._clients.export_jobs
    completed = service.GetExportJob.return_value
    unavailable = fake_rpc_error(grpc.StatusCode.UNAVAILABLE, "Received http2 header with status: 502")
    service.GetExportJob.side_effect = [unavailable, unavailable, completed]
    monkeypatch.setattr("requests.get", MagicMock(return_value=_download_response(b"complete")))
    with download_export(mock_client, jobs.CreateExportJobRequest(), no_stop) as file:
        assert file.read() == b"complete"
    service.CreateExportJob.assert_called_once()


@pytest.mark.parametrize(
    ("code", "error_type", "polls"),
    [
        (grpc.StatusCode.UNAVAILABLE, NominalError, _POLL_FAILURES_TOLERATED + 1),
        (grpc.StatusCode.PERMISSION_DENIED, NominalPermissionDeniedError, 1),
    ],
)
def test_poll_gives_up_on_a_lasting_or_permanent_failure(mock_client, no_stop, fake_rpc_error, code, error_type, polls):
    """A retryable poll failure ends the export once it has repeated too often; any other ends it at once."""
    service = mock_client._clients.export_jobs
    service.CreateExportJob.return_value.export_job.export_id = "job"
    service.GetExportJob.side_effect = fake_rpc_error(code)
    with pytest.raises(error_type):
        with download_export(mock_client, jobs.CreateExportJobRequest(), no_stop):
            pass
    assert service.GetExportJob.call_count == polls


def test_joined_failure_interrupts_an_earlier_job(mock_client, make_channel, monkeypatch):
    """A failed second job must release the first worker even while it is still polling."""
    started = threading.Event()

    def export(job, client, time_col, joined, stop):
        if job.channels[0].name == "slow":
            started.set()
            assert stop.wait(3), "Waited for the first job before checking the second failure"
            return []
        assert started.wait(3)
        raise RuntimeError("second job failed")

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler._export_job", export)
    jobs = [_ExportJob([make_channel(name)], Bounds(0, 1), {}) for name in ("slow", "failed")]
    frames = PolarsExportHandler(mock_client, num_workers=2)._export_dataframes(
        iter([jobs]), "timestamp", "iso_8601", join_batches=True
    )
    with pytest.raises(RuntimeError, match="second job failed"):
        next(frames)


def test_failed_job_does_not_wait_for_running_jobs(mock_client, mock_clients, make_channel, make_series_count_response):
    """One failed job ends the export even while another job in the window is still running."""
    mock_client._clients.resolve_default_workspace_rid.return_value = "workspace"
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1, 1])
    service = mock_client._clients.export_jobs
    export_ids = iter(["failed", "running"])
    service.CreateExportJob.side_effect = lambda _: MagicMock(export_job=jobs.ExportJob(export_id=next(export_ids)))
    statuses = {"failed": jobs.EXPORT_JOB_STATUS_FAILED, "running": jobs.EXPORT_JOB_STATUS_IN_PROGRESS}
    service.GetExportJob.side_effect = lambda request: jobs.GetExportJobResponse(
        export_job=jobs.ExportJob(export_id=request.export_id, status=statuses[request.export_id])
    )
    frames = PolarsExportHandler(mock_client, channels_per_request=1).export(
        [make_channel("a"), make_channel("b")],
        0,
        10,
        batch_duration=datetime.timedelta(seconds=1),
        buckets=10,
        join_batches=False,
    )
    with pytest.raises(RuntimeError, match="failed.*FAILED"):
        list(frames)


def _completed_job(mock_client, size_bytes=0):
    service = mock_client._clients.export_jobs
    service.CreateExportJob.return_value.export_job.export_id = "job"
    service.GetExportJob.return_value.export_job = jobs.ExportJob(
        export_id="job",
        status=jobs.EXPORT_JOB_STATUS_COMPLETED,
        files=[jobs.ExportFile(download_url="https://storage.example/file?signature=secret", size_bytes=size_bytes)],
    )


def _download_response(body: bytes, status_code: int = 200):
    response = MagicMock()
    response.__enter__.return_value.status_code = status_code
    response.__enter__.return_value.raw = io.BytesIO(body)
    return response


def test_stopping_a_download_skips_remaining_chunks_and_retries(mock_client, monkeypatch):
    _completed_job(mock_client)
    stop = threading.Event()

    def read(size):
        assert not stop.is_set()
        stop.set()
        return b"partial"

    response = _download_response(b"")
    response.__enter__.return_value.raw = MagicMock(read=MagicMock(side_effect=read))
    get = MagicMock(return_value=response)
    monkeypatch.setattr("requests.get", get)
    with pytest.raises(RuntimeError, match="export stopped"):
        with download_export(mock_client, jobs.CreateExportJobRequest(), stop):
            pytest.fail("An incomplete file must not reach the decoder")
    get.assert_called_once()
    response.__enter__.return_value.raw.read.assert_called_once()


def test_download_retries_and_discards_a_partial_file(mock_client, no_stop, monkeypatch):
    """A truncated or failed download is retried from the start, so the caller reads only the complete file."""
    _completed_job(mock_client, size_bytes=8)
    attempts = [_download_response(b"part"), requests.ConnectionError("reset"), _download_response(b"complete")]
    monkeypatch.setattr("requests.get", MagicMock(side_effect=attempts))
    with download_export(mock_client, jobs.CreateExportJobRequest(), no_stop) as file:
        assert file.read() == b"complete"


def test_download_failure_does_not_reveal_the_signed_url(mock_client, no_stop, monkeypatch):
    """After the last attempt the error names the job and failure, never the signed URL."""
    _completed_job(mock_client)
    get = MagicMock(side_effect=requests.ConnectionError("https://storage.example/file?signature=secret"))
    monkeypatch.setattr("requests.get", get)
    with pytest.raises(RuntimeError, match="export job job: ConnectionError") as raised:
        with download_export(mock_client, jobs.CreateExportJobRequest(), no_stop):
            pass
    assert "secret" not in str(raised.value)
    assert raised.value.__cause__ is None and raised.value.__suppress_context__ is False
    assert get.call_count == 3


@pytest.mark.parametrize(("status", "attempts"), [(403, 1), (503, 3)])
def test_download_retries_only_transient_statuses(mock_client, no_stop, monkeypatch, status, attempts):
    """A rejected signed URL fails at once, while a server error uses every attempt."""
    _completed_job(mock_client)
    get = MagicMock(side_effect=lambda *_, **__: _download_response(b"", status))
    monkeypatch.setattr("requests.get", get)
    with pytest.raises(RuntimeError, match=f"HTTP {status}"):
        with download_export(mock_client, jobs.CreateExportJobRequest(), no_stop):
            pass
    assert get.call_count == attempts


@pytest.mark.parametrize("name", ["^rpm$", "*"])
def test_joined_column_names_are_literal(make_channel, name):
    """SQL and compute frames preserve channel names that Polars treats as selectors."""
    channel = make_channel(name, ChannelDataType.INT)
    points = pl.DataFrame({"ts": [1], "channel": [name], "value": [42]}, schema_overrides={"ts": pl.Datetime("ns")})
    arrow = pl.DataFrame({"timestamp": [1], "0": [42]}).write_ipc(None)
    expected = pl.DataFrame({"timestamp": [1], name: [42]})
    (raw,) = read_raw_frames(points, [channel], "timestamp", joined=True)
    (compute,) = read_compute_frames(arrow, {"0": channel}, "timestamp", joined=True)
    assert raw.equals(expected)
    assert compute.equals(expected)


def test_joined_raw_frame_rejects_repeated_samples(make_channel):
    """Two samples for one channel at one timestamp raise a clear error instead of a Polars pivot failure."""
    points = pl.DataFrame(
        {"ts": [0, 0], "channel": ["signal", "signal"], "value": [1.0, 2.0]},
        schema={"ts": pl.Datetime("ns"), "channel": pl.String, "value": pl.Float64},
    )
    with pytest.raises(ValueError, match="same timestamp.*separately.*join_batches=False"):
        read_raw_frames(points, [make_channel("signal")], "timestamp", joined=True)
