"""Stream channel data out of Nominal as Polars DataFrames."""

# An export runs in three stages:
#
# 1. Plan (PolarsExportHandler._compute_export_jobs). Drop channels without data, find which
#    channels raw SQL can read, choose the length of each output window, and group channels into
#    jobs. Planning is lazy: the jobs of a window are built when the export reaches that window.
# 2. Run (PolarsExportHandler._export_dataframes). Submit jobs to a bounded worker pool in
#    plan order. Each worker creates the export job, waits for it, and downloads its file
#    (nominal.thirdparty.polars._export_jobs).
# 3. Assemble (nominal.thirdparty.polars._frames). Decode each file into frames, then either
#    join all frames of a window into one frame or yield them as they are.
#
# An output window is the time range covered by the frames yielded together. A window holds one
# or more jobs. A job exports a group of channels from one dataset over the window, or over a
# shorter slice of it when a point budget requires that.

import collections
import concurrent.futures
import dataclasses
import datetime
import functools
import logging
import threading
import time
from typing import Iterable, Iterator, Mapping, Self, Sequence

import polars as pl
from nominal._utils.iterator_tools import batched
from nominal.core._utils.api_tools import build_compute_tag_filter
from nominal.core.bounds import Bounds
from nominal.core.channel import (
    Channel,
    _batch_series_counts,
    _channels_with_series_counts,
)
from nominal.core.client import NominalClient
from nominal.protos.exportjobs.v1 import export_jobs_pb2 as jobs_api
from nominal.thirdparty.polars._export_jobs import (
    MAX_SQL_QUERY_LENGTH,
    RawSource,
    compute_export_request,
    download_export,
    raw_export_query,
    raw_sources,
)
from nominal.thirdparty.polars._frames import (
    POLARS_TYPES,
    format_time_col,
    join_window,
    read_compute_frames,
    read_raw_frames,
)
from nominal.thirdparty.polars._point_counts import (
    SAMPLE_BATCH_SIZE,
    PointEstimate,
    estimate_export_sizes,
    request_distributions,
    sample_sizes,
)
from nominal.ts import (
    IntegralNanosecondsDuration,
    IntegralNanosecondsUTC,
    _AnyExportableTimestampType,
    _SecondsNanos,
)

DEFAULT_NUM_WORKERS = 8
"""Jobs processed at once when ``num_workers`` is not given."""

DEFAULT_POINTS_PER_DATAFRAME = 25_000_000
"""Samples targeted per output window when the window length is estimated from channel rates."""

DEFAULT_POINTS_PER_REQUEST = 1_000_000
"""A reasonable ``points_per_request`` for callers that want a per-job budget. No budget applies by default."""

DEFAULT_CHANNELS_PER_REQUEST = 256
"""Channels per job when ``channels_per_request`` is not given."""

MAX_NUM_BUCKETS = 1000
"""No longer used by the handler. Kept so existing imports continue to work."""

DEFAULT_EXPORTED_TIMESTAMP_COL_NAME = "timestamp"
"""Name of the timestamp column, unless a requested channel already has that name."""

# Window length for full-resolution, unjoined exports that skip rate sampling.
_NATIVE_WINDOW_NS = 120_000_000_000
# Widen sparse numeric windows up to this target to avoid thousands of tiny jobs.
_NATIVE_WINDOW_POINTS = 1_000_000
# Channels per series-count request. Larger batches are more likely to exceed service limits.
_SERIES_COUNT_BATCH_SIZE = 40

logger = logging.getLogger(__name__)

_ChannelKey = tuple[str, str]


def _key(channel: Channel) -> _ChannelKey:
    """Identify a channel by dataset RID and name, since names repeat across datasets."""
    return channel.data_source, channel.name


def _windows(bounds: Bounds, step: int) -> Iterator[Bounds]:
    """Split an inclusive interval without duplicating a sample at the next window's start."""
    for start in range(bounds.start, max(bounds.start + 1, bounds.end), step):
        end = bounds.end if start + step >= bounds.end else start + step - 1
        yield Bounds(start, end)


@dataclasses.dataclass(frozen=True)
class _ExportJob:
    """One independently downloadable job within an output window.

    Attributes:
        channels: Channels to export, all from one dataset.
        bounds: Inclusive time range of the job.
        tags: Exact tag values each channel must match.
        buckets: Bucket count for a decimated export.
        resolution: Sample interval for a decimated export.
        raw_kind: Point table to read with raw SQL, or None to use compute.
        ambiguous_channels: Names of multi-series channels that may have distinct tag sets.
            Raw SQL cannot merge series, so each job checks these again for its own bounds.
    """

    channels: Sequence[Channel]
    bounds: Bounds
    tags: Mapping[str, str]
    buckets: int | None = None
    resolution: IntegralNanosecondsDuration | None = None

    raw_kind: RawSource | None = None
    ambiguous_channels: frozenset[str] = frozenset()

    def resolve_sources(self) -> Iterator[Self]:
        """Yield the jobs to run in place of this one, moving channels to compute where needed.

        A channel that matches several series over the whole export often matches only one within
        a single window, for example when a tag value changes between windows. Such a
        channel stays in the raw job. A channel that still matches several series in this job's
        bounds, or whose count cannot be checked, moves to a compute job.
        """
        if not self.raw_kind or not self.ambiguous_channels:
            yield self
            return

        candidates = [ch for ch in self.channels if ch.name in self.ambiguous_channels]
        compute_names: set[str] = set()
        start = _SecondsNanos.from_nanoseconds(self.bounds.start).to_api()
        end = _SecondsNanos.from_nanoseconds(self.bounds.end).to_api()
        filters = build_compute_tag_filter(self.tags)
        for group in batched(candidates, _SERIES_COUNT_BATCH_SIZE):
            try:
                matches = _batch_series_counts(group[0]._clients, group, filters, start, end)
            except Exception:
                logger.debug("Using compute after a window series check failed", exc_info=True)
                compute_names.update(ch.name for ch in group)
                continue
            # Confirmed zeros are omitted from matches. They can share the raw job with single-series channels.
            compute_names.update(ch.name for ch, count in matches if count != 1)
        if not compute_names:
            yield self
            return
        raw = [ch for ch in self.channels if ch.name not in compute_names]
        if raw:
            yield dataclasses.replace(self, channels=raw)
        yield dataclasses.replace(
            self,
            channels=[ch for ch in candidates if ch.name in compute_names],
            raw_kind=None,
        )

    def fit_query_limit(self) -> Iterator[Self]:
        """Yield jobs whose SQL fits the query length limit, halving the channel group as needed."""
        if self.raw_kind is None or len(self.sql_query) <= MAX_SQL_QUERY_LENGTH:
            yield self
        elif len(self.channels) == 1:
            # A large tag predicate alone can exceed the SQL limit.
            yield dataclasses.replace(self, raw_kind=None)
        else:
            midpoint = len(self.channels) // 2
            for group in (self.channels[:midpoint], self.channels[midpoint:]):
                yield from dataclasses.replace(self, channels=group).fit_query_limit()

    @functools.cached_property
    def sql_query(self) -> str:
        """SQL for a raw job. Only valid when ``raw_kind`` is set."""
        assert self.raw_kind is not None
        return raw_export_query(self.raw_kind, self.channels, self.bounds, self.tags)


def _get_exported_timestamp_channel(channel_names: list[str]) -> str:
    """Return ``timestamp``, or the first ``timestamp.N`` that no requested channel uses."""
    name = DEFAULT_EXPORTED_TIMESTAMP_COL_NAME
    index = 0
    while name in channel_names:
        index += 1
        name = f"{DEFAULT_EXPORTED_TIMESTAMP_COL_NAME}.{index}"
    return name


def _export_job(
    job: _ExportJob, client: NominalClient, time_col: str, join_batches: bool, stop: threading.Event
) -> list[pl.DataFrame]:
    """Run one planned job on a worker thread and return its frames with integer nanosecond timestamps."""
    workspace = client._clients.resolve_default_workspace_rid()
    frames = []
    for batch in job.resolve_sources():
        if batch.raw_kind is not None:
            request = jobs_api.CreateExportJobRequest(
                workspace_rid=workspace,
                sql=jobs_api.SqlExportSource(query=batch.sql_query),
                settings=jobs_api.ExportSettings(file_format=jobs_api.EXPORT_FILE_FORMAT_PARQUET),
            )
            with download_export(client, request, stop) as file:
                frames.extend(
                    read_raw_frames(file, batch.channels, time_col, join_batches, batch.raw_kind == "mixed_numeric")
                )
        else:
            # Short column names keep the request small. They map back to channel names when the file is read.
            wire_channels = {str(i): ch for i, ch in enumerate(batch.channels)}
            request = compute_export_request(
                workspace,
                wire_channels,
                batch.bounds,
                batch.tags,
                batch.buckets,
                batch.resolution,
            )
            with download_export(client, request, stop) as file:
                frames.extend(read_compute_frames(file, wire_channels, time_col, join_batches))
    if logger.isEnabledFor(logging.DEBUG):
        logger.debug(
            "Export window [%d, %d], %d channels returned %d frames, %d bytes before joining",
            job.bounds.start,
            job.bounds.end,
            len(job.channels),
            len(frames),
            sum(frame.estimated_size() for frame in frames),
        )
    return frames


class PolarsExportHandler:
    """Streams data out of Nominal into Polars DataFrames.

    Raw channels can share a typed Parquet SQL job when each matches one tag set within
    its time window. Derived, external, decimated, and unresolved multi-series channels
    use compute jobs. The default joins each output window on integer nanosecond timestamps
    before conversion to the requested time format.
    """

    def __init__(
        self,
        client: NominalClient,
        points_per_request: int | None = None,
        points_per_dataframe: int | None = None,
        channels_per_request: int = DEFAULT_CHANNELS_PER_REQUEST,
        num_workers: int = DEFAULT_NUM_WORKERS,
    ):
        """Configure export batching and concurrency.

        Args:
            client: Client whose selected workspace owns the export.
            points_per_request: Optional sample budget per job. Setting it enables rate estimation
                even when the export specifies a batch duration.
            points_per_dataframe: Optional target sample count per window. Setting it requests
                rate-based sizing when ``batch_duration`` is omitted.
            channels_per_request: Maximum number of channels in one job.
            num_workers: Maximum number of jobs processed concurrently.

        Raises:
            ValueError: If any size or count is less than one.
        """
        options = {
            "points_per_request": points_per_request,
            "points_per_dataframe": points_per_dataframe,
            "channels_per_request": channels_per_request,
            "num_workers": num_workers,
        }
        for name, value in options.items():
            if value is not None and value < 1:
                raise ValueError(f"{name} must be positive")
        self._client = client
        self._points_per_request = points_per_request
        self._points_per_dataframe = points_per_dataframe
        self._channels_per_request = channels_per_request
        self._num_workers = num_workers

    def _compute_export_jobs(
        self,
        channels: Sequence[Channel],
        time_range: Bounds,
        tags: Mapping[str, str] | None = None,
        buckets: int | None = None,
        resolution: IntegralNanosecondsDuration | None = None,
        batch_duration: datetime.timedelta | None = None,
        *,
        join_batches: bool = True,
    ) -> Iterator[Iterator[_ExportJob]]:
        """Plan the export and yield the jobs of each output window, in time order.

        Channel grouping is decided once. The jobs of a window are only built when that window is
        consumed, so a long export does not hold its whole plan in memory.

        `channels` is expected to be already filtered to exportable data types by the caller.
        """
        started = time.monotonic()
        tags = dict(tags or {})

        # 1. Keep channels that have data, with the number of series each one matches.
        matches = list(
            _channels_with_series_counts(
                channels,
                tags=tags,
                start_time=time_range.start,
                end_time=time_range.end,
                num_workers=min(self._num_workers, 4),
                batch_size=_SERIES_COUNT_BATCH_SIZE,
            )
        )
        if not matches:
            return
        channels = [ch for ch, _ in matches]
        multi_series = {_key(ch) for ch, count in matches if count is not None and count > 1}

        # 2. Find the channels raw SQL can read. Decimation and unknown series counts need compute.
        decimated = buckets is not None or resolution is not None
        counted = [ch for ch, count in matches if count is not None]
        sources, single_tag_set = ({}, set()) if decimated else raw_sources(self._client, counted, tags)
        # The series count includes separate files for the same tagged channel.
        ambiguous = multi_series - single_tag_set

        # 3. Choose the output window. Rates are sampled only when a size option needs them.
        window_ns, sizes = self._window_size(
            channels,
            time_range,
            tags,
            batch_duration,
            sources,
            join_batches=join_batches,
            any_multi_series=bool(multi_series),
        )
        if sizes is not None:
            # A channel that was sampled and has no rate has nothing to export.
            channels = [ch for ch in channels if _key(ch) in sizes]
        if not channels:
            return

        # 4. Group channels that can share a job: same dataset and same source.
        # A channel with several tag sets can still match just one series within a window.
        multiple_windows = time_range.duration > window_ns
        compatible: dict[tuple[str, RawSource | None, str | None], list[Channel]] = collections.defaultdict(list)
        for channel in channels:
            key = _key(channel)
            kind = sources.get(key) if multiple_windows or key not in ambiguous else None
            # A channel with historical type changes needs its own lossless dtype decision per window.
            alone = channel.name if kind == "mixed_numeric" else None
            compatible[channel.data_source, kind, alone].append(channel)

        # 5. Split each group to respect the channel cap and any point budget.
        single_series = {key for key, kind in sources.items() if kind != "mixed_numeric"} - multi_series
        templates: list[tuple[_ExportJob, int | None]] = []
        for (_, kind, _), group_channels in compatible.items():
            for group, slice_ns in self._channel_groups(group_channels, sizes or {}, window_ns, single_series):
                template = _ExportJob(
                    channels=group,
                    bounds=time_range,
                    tags=tags,
                    buckets=buckets,
                    resolution=resolution,
                    raw_kind=kind,
                    ambiguous_channels=frozenset(ch.name for ch in group if _key(ch) in ambiguous),
                )
                templates.append((template, slice_ns))
        budget = self._points_per_request
        distributions = {}
        if sizes and budget is not None:
            oversized = [
                job.channels[0]
                for job, step in templates
                if step is not None and _key(job.channels[0]) in single_series
            ]
            distributions = request_distributions(self._client, oversized, sizes, tags, time_range, budget)
        logger.debug(
            "Export plan: %d channels, window %.3fs, %d channel groups, %d workers, planning %.3fs",
            len(channels),
            window_ns / 1e9,
            len(templates),
            self._num_workers,
            time.monotonic() - started,
        )

        def jobs_for_window(window: Bounds) -> Iterator[_ExportJob]:
            for template, slice_ns in templates:
                distribution = distributions.get(_key(template.channels[0]))
                slices: Iterable[Bounds]
                if distribution is not None and budget is not None:
                    slices = distribution.request_slices(window, budget)
                else:
                    slices = _windows(window, slice_ns) if slice_ns is not None else (window,)
                for bounds in slices:
                    yield from dataclasses.replace(template, bounds=bounds).fit_query_limit()

        for window in _windows(time_range, window_ns):
            yield jobs_for_window(window)

    def _window_size(
        self,
        channels: Sequence[Channel],
        bounds: Bounds,
        tags: Mapping[str, str],
        duration: datetime.timedelta | None,
        sources: Mapping[_ChannelKey, RawSource],
        *,
        join_batches: bool,
        any_multi_series: bool,
    ) -> tuple[int, dict[_ChannelKey, PointEstimate] | None]:
        """Choose the output window length in nanoseconds.

        The first rule that applies wins:

        1. ``batch_duration`` without ``points_per_request`` is used as given.
        2. A zero-length range is a single window and is never sampled.
        3. An unjoined export with no size options, whose channels can all use raw SQL, uses
           two-minute windows, widened for long, low-rate numeric exports.
        4. Otherwise channel rates are sampled. ``batch_duration`` is kept if given. If not, the
           window targets ``points_per_dataframe`` samples at the combined peak rate.

        Returns:
            The window length, and each channel's estimate when rule 4 sampled rates. The estimates
            omit channels with no samples. Other rules return None.
        """
        span = bounds.duration
        fixed_ns = duration // datetime.timedelta(microseconds=1) * 1000 if duration is not None else None
        if fixed_ns is not None and self._points_per_request is None:
            return fixed_ns, None
        if span == 0:
            return fixed_ns or 1, None

        no_size_options = fixed_ns is None and self._points_per_request is None and self._points_per_dataframe is None
        if not join_batches and no_size_options and all(_key(ch) in sources for ch in channels):
            if any_multi_series:
                return _NATIVE_WINDOW_NS, None
            return self._native_window_size(channels, bounds, tags, sources), None

        sizes = estimate_export_sizes(
            self._client,
            channels,
            bounds,
            tags,
            self._num_workers,
            point_budget=self._points_per_request,
        )
        if fixed_ns is not None:
            return fixed_ns, sizes
        rate = sum(size.peak_rate for size in sizes.values())
        target = self._points_per_dataframe or DEFAULT_POINTS_PER_DATAFRAME
        window_ns = max(1, int(target * 1e9 / rate)) if rate else span
        return min(span, window_ns), sizes

    def _native_window_size(
        self,
        channels: Sequence[Channel],
        bounds: Bounds,
        tags: Mapping[str, str],
        sources: Mapping[_ChannelKey, RawSource],
    ) -> int:
        """Widen two-minute windows when one summary request can save many waves of small jobs."""
        if bounds.duration <= 2 * self._num_workers * _NATIVE_WINDOW_NS or len(channels) > SAMPLE_BATCH_SIZE:
            return _NATIVE_WINDOW_NS
        if any(source not in ("points_int", "points_double") for source in sources.values()):
            return _NATIVE_WINDOW_NS
        samples = sample_sizes(self._client, [(ch, bounds) for ch in channels], tags)
        totals = [size.total for size in samples.values() if size.total is not None]
        if len(totals) != len(channels):
            return _NATIVE_WINDOW_NS
        if sum(totals) <= _NATIVE_WINDOW_POINTS:
            return bounds.duration
        rate = sum(size.peak_rate for size in samples.values())
        return max(_NATIVE_WINDOW_NS, int(_NATIVE_WINDOW_POINTS * 1e9 / rate))

    def _channel_groups(
        self,
        channels: Sequence[Channel],
        sizes: Mapping[_ChannelKey, PointEstimate],
        duration_ns: int,
        single_series: set[_ChannelKey],
    ) -> Iterator[tuple[Sequence[Channel], int | None]]:
        """Split channels that may share a job into groups within the channel cap and point budget.

        Without ``points_per_request`` or rate estimates, groups are filled up to the channel cap.
        With both, channels are packed by estimated points per window, fastest channel first.

        Yields:
            A channel group and its time slice length in nanoseconds. The slice is None when the
            group runs once per window. A single channel that exceeds the point budget on its own
            gets a slice short enough to fit the budget.
        """
        if self._points_per_request is None or not sizes:
            for batch in batched(channels, self._channels_per_request):
                yield batch, None
            return

        group: list[Channel] = []
        group_points = 0.0
        for channel in sorted(channels, key=lambda ch: sizes[_key(ch)].peak_rate, reverse=True):
            size = sizes[_key(channel)]
            points = size.peak_rate * duration_ns / 1e9
            # A window cannot contain more samples than its single series has in the full export.
            if _key(channel) in single_series and size.total is not None:
                points = min(points, size.total)
            if points > self._points_per_request:
                yield [channel], max(1, int(self._points_per_request * 1e9 / size.peak_rate))
                continue
            if group and (group_points + points > self._points_per_request or len(group) == self._channels_per_request):
                yield group, None
                group = []
                group_points = 0.0
            group.append(channel)
            group_points += points
        if group:
            yield group, None

    def export(
        self,
        channels: Sequence[Channel],
        start: IntegralNanosecondsUTC,
        end: IntegralNanosecondsUTC,
        tags: Mapping[str, str] | None = None,
        batch_duration: datetime.timedelta | None = None,
        timestamp_type: _AnyExportableTimestampType = "epoch_seconds",
        buckets: int | None = None,
        resolution: IntegralNanosecondsDuration | None = None,
        join_batches: bool = True,
    ) -> Iterator[pl.DataFrame]:
        """Yield exported data one DataFrame at a time.

        Only DOUBLE, INT, and STRING channels flow through the export pipeline; channels of any
        other data type are filtered out with a warning. A channel passed more than once is
        exported once. Each batch requires export jobs and object storage in the client's selected
        workspace.

        Nothing is requested until the first DataFrame is read. Job and download failures
        propagate during iteration, including after earlier batches have been yielded. Closing
        the iterator early stops waiting for jobs that are still running.

        Args:
            channels: Channels to export. Frames carry channel names without a source dataset RID.
                Keep each input channel's ``data_source`` to identify its dataset.
            start: Start of the export time range (nanoseconds UTC).
            end: End of the export time range (nanoseconds UTC).
            tags: Exact tags to match. Export sizing uses the :ref:`compute-filter-limits`.
            batch_duration: Time covered by each output window. With no explicit size options,
                unjoined full-resolution exports use two-minute windows when all channels have
                known series counts in stored datasets without a default aggregation. Long numeric
                exports can use wider windows targeting one million samples. Other exports
                estimate the window from the channel rates, targeting 25 million samples by default.
            timestamp_type: Output timestamp representation (`epoch_seconds`, `iso_8601`, etc.).
            buckets: Decimate each channel to at most this many buckets per request. Mutually
                exclusive with `resolution`.
            resolution: Decimate each channel to samples at this interval (nanoseconds).
                Mutually exclusive with `buckets`.
            join_batches: If True (default), each yielded DataFrame is the outer-joined merge of
                all channel groups for a single time slice. If False, raw SQL jobs yield frames
                of channels with identical sample timestamps within that job and time slice.
                Only sampled channels appear. Compute jobs yield their original channel groups.
                Within a window, unjoined jobs can yield frames in any order.

        Yields:
            Polars DataFrames covering successive time slices of the export range.

        Raises:
            ValueError: On first iteration if the arguments are invalid, or if ``join_batches=True``
                and two exportable input channels have the same name, even across datasets.
                Iteration also raises for unsupported physical storage types, when a raw window
                mixes floats and integers that cannot be represented together without losing
                precision, or when a joined raw window has several samples for one channel at the
                same timestamp.
            RuntimeError: During iteration if an export job does not complete or its result cannot
                be downloaded. Also raised before any job starts if rate-based sizing is needed and
                a channel cannot be sized while a point budget is set, or no channel can be sized.
        """
        if not channels:
            logger.warning("No channels requested for export-- returning")
            return

        if None not in (buckets, resolution):
            raise ValueError("Cannot export data decimated with both buckets and resolution")
        if (resolution is not None and resolution < 1) or (buckets is not None and buckets < 1):
            raise ValueError("Decimation resolution and bucket count must be positive")
        if batch_duration is not None and batch_duration <= datetime.timedelta(0):
            raise ValueError("batch_duration must be positive")
        if end < start:
            raise ValueError("end must be at or after start")

        supported_channels = [ch for ch in channels if ch.data_type in POLARS_TYPES]
        unsupported = len(channels) - len(supported_channels)
        if unsupported:
            logger.warning("Could not determine datatypes of %d channels -- ignoring for export", unsupported)
        # A channel requested twice is still one column.
        supported_channels = list({_key(ch): ch for ch in supported_channels}.values())

        names = [channel.name for channel in supported_channels]
        if join_batches:
            duplicates = [name for name, count in collections.Counter(names).items() if count > 1]
            if duplicates:
                raise ValueError(f"Duplicate channel names {duplicates!r} in joined export. Use join_batches=False.")

        export_jobs = self._compute_export_jobs(
            supported_channels,
            Bounds(start, end),
            tags,
            buckets,
            resolution,
            batch_duration,
            join_batches=join_batches,
        )
        time_column = _get_exported_timestamp_channel(names)
        yield from self._export_dataframes(export_jobs, time_column, timestamp_type, join_batches)

    def _export_dataframes(
        self,
        export_jobs: Iterator[Iterable[_ExportJob]],
        time_column: str,
        timestamp_type: _AnyExportableTimestampType,
        join_batches: bool,
    ) -> Iterator[pl.DataFrame]:
        """Run planned jobs on a worker pool and yield frames one output window at a time.

        Jobs are submitted in plan order and at most ``num_workers`` are outstanding, counting
        finished jobs whose frames have not been yielded. That bounds both the work started ahead
        of the consumer and the frames held in memory. Windows are always yielded in time order.

        A joined export yields one frame per window and prefetches only the next window, because
        joined frames can be wide. An unjoined export yields each job's frames as the job finishes
        and may use idle workers for any later window.

        Args:
            export_jobs: The jobs of each output window, in time order.
            time_column: Name of the timestamp column in every frame.
            timestamp_type: Representation to convert timestamps to before yielding.
            join_batches: Whether to join each window's frames into one.
        """
        planned = ((window, job) for window, group in enumerate(export_jobs) for job in group)
        upcoming = next(planned, None)
        # Insertion order is submission order, so the first entry always belongs to the oldest window.
        pending: dict[concurrent.futures.Future[list[pl.DataFrame]], tuple[int, _ExportJob]] = {}
        window_results: list[tuple[str | None, list[pl.DataFrame]]] = []
        stop = threading.Event()
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=self._num_workers)
        try:
            while upcoming is not None or pending:
                while upcoming is not None and len(pending) < self._num_workers:
                    window, job = upcoming
                    if join_batches and pending and window > next(iter(pending.values()))[0] + 1:
                        break
                    future = pool.submit(_export_job, job, self._client, time_column, join_batches, stop)
                    pending[future] = upcoming
                    upcoming = next(planned, None)

                oldest = next(iter(pending))
                window = pending[oldest][0]
                if join_batches:
                    # Taking results in submission order keeps a channel's time slices adjacent and sorted.
                    _, job = pending.pop(oldest)
                    sole_channel = job.channels[0].name if len(job.channels) == 1 else None
                    window_results.append((sole_channel, oldest.result()))
                    more_submitted = bool(pending) and next(iter(pending.values()))[0] == window
                    more_planned = upcoming is not None and upcoming[0] == window
                    if not more_submitted and not more_planned:
                        joined = join_window(window_results, time_column)
                        window_results.clear()
                        if not joined.is_empty():
                            yield format_time_col(joined, time_column, timestamp_type)
                else:
                    in_window = (future for future, (index, _) in pending.items() if index == window)
                    done = next(concurrent.futures.as_completed(in_window))
                    del pending[done]
                    for frame in done.result():
                        yield format_time_col(frame, time_column, timestamp_type)
        finally:
            # A failure or an abandoned iterator must not wait for jobs whose results nobody will read.
            stop.set()
            pool.shutdown(wait=False, cancel_futures=True)
