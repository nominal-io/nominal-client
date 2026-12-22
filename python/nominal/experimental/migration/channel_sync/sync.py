"""Sync the channel data a destination dataset is missing, from a source dataset.

For a single ``(source_dataset, destination_dataset)`` pair over a window, this:

1. Lists the source channels (:meth:`Dataset.search_channels`) and detects, per channel and per
   time bucket, which buckets the destination is short on (see :mod:`.detect`). A channel that does
   not exist in the destination, or exists but is empty over the window, both read as "missing".
2. Exports only the missing time-ranges from the source with server-side export jobs
   (:meth:`PolarsExportHandler.export_to_files`) to gzipped CSVs on disk.
3. Re-reads those CSVs and streams the points into the destination via
   :meth:`Dataset.get_write_stream` (which auto-creates the series if absent).
4. Re-detects until the asynchronous ingestion has settled, then retries the buckets it could not
   stream, up to ``max_retries`` times. A run streams each channel bucket at most once. Whatever
   remains short is logged (channel + tags + time-slice) and recorded in the returned
   :class:`ChannelSyncReport`; it is non-fatal.

Resumability is implicit: detection is idempotent, so re-running simply re-syncs whatever is still
short. There is no state file.

Caveats:
* **Underconstrained channels.** A channel is underconstrained when a tag filter matches multiple
  series (e.g. ``{stand: "1"}`` matches both ``{stand: "1", ts: "1"}`` and ``{stand: "1", ts: "2"}``).
  Pass ``expand_underconstrained=True`` to :func:`sync_missing_channel_data_for_tag_filters` to
  automatically detect these channels and split them into per-combination passes so each series is
  synced with its fully-constraining tag set.
* **Bucket-granularity append.** A bucket that is *partially* present in the destination is
  re-streamed in full, which appends duplicate points for the portion already present. The common
  case -- an empty bucket (``dest_count == 0``) -- never duplicates. Streaming is append-only.
"""

from __future__ import annotations

import contextlib
import csv
import datetime
import gzip
import itertools
import json
import logging
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal, Protocol, get_args

import polars as pl

from nominal._utils.iterator_tools import batched
from nominal.core._stream.write_stream import DataStream
from nominal.core._utils.api_tools import build_compute_tag_filter
from nominal.core.channel import Channel, ChannelDataType, _batch_series_counts
from nominal.core.client import NominalClient
from nominal.core.dataset import Dataset
from nominal.experimental.migration.channel_sync.detect import (
    DEFAULT_DETECT_CHANNELS_PER_REQUEST,
    DEFAULT_DETECT_WORKERS,
    ChannelBucketCounts,
    _iter_bucket_starts,
    count_channels,
    halving_midpoint,
    merge_bucket_ranges,
    shortfall_buckets,
)
from nominal.thirdparty.polars._frames import POLARS_TYPES
from nominal.thirdparty.polars.polars_export_handler import (
    DEFAULT_CHANNELS_PER_REQUEST,
    DEFAULT_NUM_WORKERS,
    PolarsExportHandler,
    _get_exported_timestamp_channel,
)
from nominal.ts import IntegralNanosecondsUTC, _SecondsNanos

logger = logging.getLogger(__name__)

ONE_HOUR_NS = 3_600_000_000_000

# The exporter returns epoch timestamps as Float64, which rounds nanoseconds and which write streams
# reject. ISO 8601 keeps every nanosecond; _stream_file converts it back to integers.
_TIMESTAMP_TYPE: Literal["iso_8601"] = "iso_8601"


# How often to re-detect while waiting for streamed points to become countable.
_SETTLE_POLL_SECONDS = 10.0


Phase = Literal["all", "plan", "download", "stream"]


@dataclass(frozen=True)
class ChannelSyncOptions:
    """Configuration for a channel-data sync run.

    The window ``[start, end)`` is subdivided into ``bucket``-wide buckets for detection.
    ``tags`` is an optional datascope tag-filter applied on both the detection and the export, and
    carried verbatim on the re-uploaded points.
    """

    bucket: IntegralNanosecondsUTC = ONE_HOUR_NS
    tags: Mapping[str, str] | None = None
    max_retries: int = 2
    """How many times to retry the buckets that could not be streamed, after the first attempt."""
    settle_seconds: float = 120.0
    """The longest time to wait for streamed points to become countable in the destination. The wait
    ends early once nothing streamed is still short. STRING points can take more than 30 seconds."""
    detect_workers: int = DEFAULT_DETECT_WORKERS
    """Threads issuing batched detection (count) requests concurrently."""
    detect_channels_per_request: int = DEFAULT_DETECT_CHANNELS_PER_REQUEST
    """Channels summarized per batched detection request (BatchComputeWithUnits)."""
    detect_request_delay: float = 0.0
    """Seconds to sleep between consecutive BatchComputeWithUnits submissions (rate-limiting)."""
    num_workers: int = DEFAULT_NUM_WORKERS
    """Export jobs run concurrently by each export call."""
    batch_size: int = 50_000
    """Write-stream batch size."""
    points_per_request: int | None = None
    """Export tuning: optional sample budget per export job. None lets the exporter size jobs."""
    points_per_dataframe: int | None = None
    """Export tuning: optional target samples per written file. None lets the exporter size windows."""
    channels_per_request: int = DEFAULT_CHANNELS_PER_REQUEST
    """Export tuning: max channels per export job (column-partitions large channel sets)."""
    download_workers: int = 1
    """Concurrent ``export_to_files`` calls during ``phase="download"`` (1 = serial, the historical
    behaviour). Underconstrained-heavy datasets produce thousands of small per-channel export windows
    where each call is dominated by API round-trip latency, so fanning calls out gives a near-linear
    wall-clock win. Only applies to the download-only path (no shared write stream); streaming passes
    stay serial. Each concurrent call runs up to ``num_workers`` export jobs, so the effective backend
    concurrency is up to ``download_workers x num_workers`` -- size the product to stay under the
    backend's concurrent-query limit."""
    show_progress: bool = True
    """Render a single determinate progress bar for the whole pass, measured in slices (channel x
    missing-bucket units, the total known up front from detection). Route logs to a file when
    enabled, since the live display and interleaved log lines on stdout corrupt each other."""
    output_dir: Path | None = None
    """Directory for exported CSVs; a temporary directory is used (and cleaned up) when omitted.
    Required when ``phase`` is ``"download"`` or ``"stream"`` (those phases must persist/read files)."""
    phase: Phase = "all"
    """Which stage(s) to run. ``"all"`` (default) detects, downloads+streams (pipelined), then settles
    and re-detects/retries. ``"plan"`` only detects and reports what would sync. ``"download"`` detects
    and exports the missing ranges to ``output_dir`` without streaming (files are kept). ``"stream"``
    skips detection/export and streams every CSV already in ``output_dir`` into the destination. The
    single-stage phases run once with no settle/retry loop, and compose across separate invocations."""
    stream_skip_covered_buckets: bool = True
    """Stream-phase gate: before streaming, count the destination per bucket and skip any file rows
    in buckets the destination already fully covers (``dest_count >= that bucket's row count across
    the files``). Detection's shortfall rule over-downloads when the *source* holds overlapping duplicate
    ingest sessions (per-bucket counts sum across matching series, so a duplicated source reads as
    "short" against a complete destination) -- without this gate, streaming those buckets would
    append duplicate points. The downloaded files hold merged/deduplicated data, so the comparison
    is exact at whole-bucket granularity. Partially-covered buckets still stream in full (the
    documented bucket-granularity append caveat)."""
    channel_allowlist: frozenset[str] | None = None
    """If set, only channels whose names are in this set are processed. All others are skipped before
    detection and download. Used internally by :func:`sync_missing_channel_data_for_tag_filters` with
    ``expand_underconstrained=True`` to route each channel to exactly one fully-constraining filter pass."""

    def __post_init__(self) -> None:
        """Reject an unknown phase, which would otherwise run a full sync."""
        if self.phase not in get_args(Phase):
            raise ValueError(f"phase must be one of {get_args(Phase)}, got {self.phase!r}")


class _PointStream(Protocol):
    """The part of a write stream that the sync uses."""

    def enqueue_batch(
        self, channel_name: str, timestamps: Sequence[int], values: Sequence[Any], tags: Mapping[str, str] | None
    ) -> None: ...


@dataclass(frozen=True)
class _RecordingStream:
    """A write stream that records which buckets of each channel it was given."""

    stream: _PointStream
    bucket: IntegralNanosecondsUTC
    sent: dict[str, set[int]]

    def enqueue_batch(
        self, channel_name: str, timestamps: Sequence[int], values: Sequence[Any], tags: Mapping[str, str] | None
    ) -> None:
        # Record first: a batch that fails partway may already have sent some of its points.
        width = int(self.bucket)
        self.sent.setdefault(channel_name, set()).update(t // width * width for t in timestamps)
        self.stream.enqueue_batch(channel_name, timestamps, values, tags)


@dataclass(frozen=True)
class StillShort:
    """A (channel, tags, time-range) slice that remained short after all retries."""

    channel: str
    tags: dict[str, str]
    time_range: tuple[int, int]


@dataclass
class ChannelSyncReport:
    """Summary of what a sync run examined and moved."""

    channels_examined: int = 0
    channels_skipped_unsupported: int = 0
    channels_missing: int = 0
    """Channels that had at least one short bucket on the initial detection."""
    channels_synced: int = 0
    """Channels that started short and ended fully filled."""
    points_streamed: int = 0
    still_short: list[StillShort] = field(default_factory=list)
    unverified: list[str] = field(default_factory=list)
    """Channels that hold data on both sides but could not be counted on one of them, so the sync cannot
    tell whether the destination is complete. Data is not streamed again to a channel that cannot be
    counted in the destination, because that would append duplicates."""
    planned_ranges: dict[str, list[tuple[int, int]]] = field(default_factory=dict)
    """For ``phase="plan"``: ``{channel_name: [(start, end), ...]}`` of the missing ranges that a full
    run would sync. Empty for the other phases."""
    channels_already_present: list[str] = field(default_factory=list)
    """Channels in the source that were not short in the destination (already fully present).
    Populated for ``phase="plan"`` and ``phase="download"``."""


@contextlib.contextmanager
def _progress_bar(show: bool, total: int, description: str) -> Iterator[Callable[[int], None] | None]:
    """Yield an ``advance(n)`` callable rendering one determinate Rich bar, or ``None`` if not shown.

    Used for both the detection bars (counted in channels) and the streaming bar (counted in slices);
    ``total`` is known exactly up front in each case, so the bar shows a real percentage + ETA and
    fills to 100%. When there is nothing to count (``total <= 0`` -- e.g. detecting against a freshly
    empty destination), no bar is rendered rather than a misleading single phantom unit.
    """
    if not show or total <= 0:
        yield None
        return

    from rich.progress import (
        BarColumn,
        MofNCompleteColumn,
        Progress,
        TaskProgressColumn,
        TextColumn,
        TimeRemainingColumn,
    )

    progress = Progress(
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        MofNCompleteColumn(),
        TimeRemainingColumn(),
    )
    with progress:
        task = progress.add_task(description, total=total)
        yield lambda n: progress.advance(task, n)


def _csv_header_channel_names(header_line: str) -> list[str]:
    """Channel names from an exported CSV header row.

    Parses with the csv module so quoted (the exporter's style) and unquoted (hand-prepared or
    re-written files) headers both work -- a naive quote-split on a header of the other style
    yields garbage names that silently match nothing (the canary-run failure mode).
    """
    try:
        row = next(csv.reader([header_line]))
    except (StopIteration, csv.Error):
        return []
    return [name for name in row if name and name != "timestamp"]


def _run_stream_phase(  # noqa: PLR0915 - linear stream pipeline: scan, gate, snapshot, stream, record
    source_dataset: Dataset | None,
    destination_dataset: Dataset,
    options: ChannelSyncOptions,
) -> int:
    """Execute the stream phase: push pre-downloaded CSVs from output_dir into the destination.

    Channel types are loaded from the source dataset when provided, or inferred from CSV columns
    otherwise. Tags are loaded from sync_tags.json in output_dir when not set on options. Writes a
    ``stream_ingest_rids.json`` bookkeeping file recording the ingest-session RIDs this stream
    created (best effort; for undo).
    """
    assert options.output_dir is not None
    output_dir = options.output_dir

    type_by_name: dict[str, ChannelDataType] = {}
    if source_dataset is not None:
        all_channels = list(source_dataset.search_channels())
        type_by_name = {ch.name: dt for ch in all_channels if (dt := ch.data_type) is not None}

    if options.tags is None:
        tags_file = output_dir / _TAGS_METADATA_FILE
        if tags_file.exists():
            loaded_tags = json.loads(tags_file.read_text())
            options = replace(options, tags=loaded_tags)
            logger.info("Loaded tags from %s: %s", tags_file, loaded_tags)

    # Channels and window come from the files themselves: names from the CSV headers, and the window
    # from the range-stamped file names.
    file_names: set[str] = set()
    window_start: int | None = None
    window_end: int | None = None
    for path in sorted(output_dir.glob("sync_*.csv.gz")):
        parts = path.name.split("_")
        try:
            file_start, file_end = int(parts[1]), int(parts[2])
        except (IndexError, ValueError):
            continue
        window_start = file_start if window_start is None else min(window_start, file_start)
        window_end = file_end if window_end is None else max(window_end, file_end)
        try:
            with gzip.open(path, "rt") as fh:
                header = fh.readline().strip()
        except OSError:
            continue
        file_names.update(_csv_header_channel_names(header))

    # No range-stamped sync files (e.g. ad-hoc CSVs dropped in the dir) -> no gate, no snapshot;
    # everything streams exactly as before.
    dest_by_name = {ch.name: ch for ch in destination_dataset.search_channels()} if file_names else {}
    in_scope = [dest_by_name[name] for name in sorted(file_names) if name in dest_by_name]
    if file_names and not in_scope:
        # Expected only when streaming into a fresh destination (the write stream auto-creates
        # channels). Against a destination that should already hold these channels, this means the
        # coverage gate and the ingest-session snapshot are BOTH inactive -- say so loudly.
        logger.warning(
            "None of the %d channel(s) named in the downloaded files exist in the destination yet: "
            "the stream-time coverage gate and the ingest-session snapshot are INACTIVE for this "
            "stream. Expected for a brand-new destination; investigate before proceeding otherwise.",
            len(file_names),
        )
    canonical_tags = {k: v for k, v in (options.tags or {}).items() if not k.startswith("_nominal_")} or None

    dest_counts: dict[str, Mapping[int, int]] | None = None
    if options.stream_skip_covered_buckets and in_scope and window_start is not None and window_end is not None:
        logger.info(
            "Stream gate: counting destination coverage for %d channel(s) to skip already-covered buckets",
            len(in_scope),
        )
        counted = count_channels(
            in_scope,
            window_start,
            window_end,
            options.bucket,
            canonical_tags,
            channels_per_request=options.detect_channels_per_request,
            workers=options.detect_workers,
            request_delay=options.detect_request_delay,
            # Imprecise destination counts must never suppress streaming: "empty" makes the gate a
            # no-op for those channels (everything streams), the conservative direction here.
            presence_fallback="empty",
        )
        dest_counts = {name: cbc.counts for name, cbc in counted.items()}

    # Snapshot the destination's ingest-session RIDs before streaming so the sessions created BY
    # this stream can be identified afterwards (the write API never returns them client-side).
    rids_before = (
        _ingest_rid_snapshot(in_scope, window_start, window_end)
        if in_scope and window_start is not None and window_end is not None
        else {}
    )

    logger.info("Streaming pre-downloaded files from %s into the destination", output_dir)
    points = _stream_from_dir(destination_dataset, output_dir, type_by_name, options, dest_counts=dest_counts)

    if in_scope and window_start is not None and window_end is not None:
        if options.settle_seconds > 0:
            # Session tags surface with ingestion; give it a moment before the after-snapshot.
            time.sleep(options.settle_seconds)
        rids_after = _ingest_rid_snapshot(in_scope, window_start, window_end)
        new_by_channel = {
            name: sorted(rids_after.get(name, set()) - rids_before.get(name, set()))
            for name in rids_after
            if rids_after.get(name, set()) - rids_before.get(name, set())
        }
        new_union = sorted({rid for rids in new_by_channel.values() for rid in rids})
        record = {
            "window": [window_start, window_end],
            "streamed_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "points_streamed": points,
            "new_ingest_rids": new_union,
            "new_ingest_rids_by_channel": new_by_channel,
            "before_union": sorted({rid for rids in rids_before.values() for rid in rids}),
            "caveats": [
                "get_available_tags truncates to ~75 values per key; very session-dense channels may under-report",
                "sessions created concurrently by live ingest (e.g. dual-write) during the stream also appear as new",
            ],
        }
        rid_file = output_dir / _STREAM_SESSIONS_FILE
        rid_file.write_text(json.dumps(record, indent=2))
        logger.info(
            "Streaming wrote through %d new ingest session(s) (recorded in %s): %s",
            len(new_union),
            rid_file,
            ", ".join(new_union[:10]) + ("..." if len(new_union) > 10 else ""),
        )
    return points


def _ingest_rid_snapshot(
    channels: Sequence[Channel],
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
) -> dict[str, set[str]]:
    """Per-channel ``_nominal_ingest_rid`` values present over the window.

    Best-effort bookkeeping for undo: diffing snapshots taken before and after a stream identifies
    the streaming sessions the stream created (the write API never returns session RIDs). Subject to
    the ~75-values-per-key truncation of ``get_available_tags``.
    """
    snapshot: dict[str, set[str]] = {}
    for channel in channels:
        try:
            tags = channel.get_available_tags(start, end)
        except Exception:
            logger.warning("Could not snapshot ingest RIDs for channel %r; skipping", channel.name)
            continue
        snapshot[channel.name] = set(tags.get("_nominal_ingest_rid", set()))
    return snapshot


def sync_missing_channel_data(  # noqa: PLR0912, PLR0915 - linear phase dispatcher; splitting would obscure it
    source_dataset: Dataset | None,
    source_client: NominalClient | None,
    destination_dataset: Dataset | None,
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    options: ChannelSyncOptions | None = None,
) -> ChannelSyncReport:
    """Sync the channel data ``destination_dataset`` is missing relative to ``source_dataset``.

    Warning:
        For experimental use only. The behavior and signature can change without notice. Writes to the
        destination are append-only, so check the results on a test dataset first.

    ``source_client`` is the source tenant's client (used to drive the export). Returns a
    :class:`ChannelSyncReport`; channels/ranges that could not be filled are logged as warnings and
    listed in ``report.still_short`` rather than raising.

    ``destination_dataset`` may be ``None`` only for ``phase="plan"`` and ``phase="download"``: the
    destination is treated as empty (all source data in the window is considered missing). This lets
    you export and inspect data without configuring destination credentials.

    ``source_dataset`` and ``source_client`` may be ``None`` only for ``phase="stream"``: channel
    type metadata is inferred from the CSV files themselves so no source API call is needed.
    """
    options = options or ChannelSyncOptions()
    if options.phase in ("download", "stream") and options.output_dir is None:
        raise ValueError(f"phase={options.phase!r} requires output_dir (files must be persisted/read from disk)")
    if destination_dataset is None and options.phase in ("stream", "all"):
        raise ValueError(f"phase={options.phase!r} requires destination_dataset")
    if source_dataset is None and options.phase != "stream":
        raise ValueError(f"phase={options.phase!r} requires source_dataset")
    report = ChannelSyncReport()

    if options.phase == "stream":
        assert options.output_dir is not None  # guaranteed by the phase validation above
        assert destination_dataset is not None  # guaranteed by the phase validation above
        report.points_streamed = _run_stream_phase(source_dataset, destination_dataset, options)
        return report

    assert source_dataset is not None  # guaranteed by the phase != "stream" check above
    assert source_client is not None

    all_channels = list(source_dataset.search_channels())
    if options.channel_allowlist is not None:
        all_channels = [ch for ch in all_channels if ch.name in options.channel_allowlist]
    report.channels_examined = len(all_channels)
    source_channels = [ch for ch in all_channels if ch.data_type in POLARS_TYPES]
    report.channels_skipped_unsupported = len(all_channels) - len(source_channels)
    if report.channels_skipped_unsupported:
        logger.warning(
            "Skipping %d non-exportable channel(s) (only DOUBLE/INT/STRING are synced)",
            report.channels_skipped_unsupported,
        )
    if not source_channels:
        logger.info("No exportable channels found on source dataset %s", source_dataset.rid)
        return report

    source_by_name = {ch.name: ch for ch in source_channels}

    # Source counts never change across retries -- compute them once, in batch. Always running source
    # detection (even when destination is None) filters out channels with no data in the window,
    # avoiding wasted export requests for empty channels.
    logger.info("Counting source data across %d channel(s)", len(source_channels))
    with _progress_bar(options.show_progress, len(source_channels), "Counting source channels") as advance:
        source_counts = count_channels(
            source_channels,
            start,
            end,
            options.bucket,
            options.tags,
            channels_per_request=options.detect_channels_per_request,
            workers=options.detect_workers,
            request_delay=options.detect_request_delay,
            on_advance=advance,
        )

    # The export can't estimate the rate of channels detection could only presence-probe
    # (precise=False) or had to count over halved windows (high_cardinality, e.g. strings that error
    # with Compute:TooManyCategories). They get the per-channel recursive-halving export fallback
    # instead of the rate-sized grouped path.
    non_precise = {name for name, counts in source_counts.items() if not counts.precise or counts.high_cardinality}
    # When destination is None, _detect_missing treats it as empty: any source bucket with data > 0
    # is flagged as missing, so channels with zero source data are silently skipped.
    missing, unverified = _detect_missing(source_counts, destination_dataset, start, end, options)

    report.channels_missing = len(missing)
    report.channels_already_present = sorted(set(source_counts) - set(missing) - unverified)
    report.unverified = sorted(unverified)
    if unverified:
        logger.warning("Cannot verify that %d channel(s) are complete: %s", len(unverified), report.unverified)
    if not missing:
        logger.info("Found no missing data over the window; nothing to sync")
        return report

    # phase="plan": report what a full run would sync and stop before touching the destination.
    if options.phase == "plan":
        report.planned_ranges = {name: list(ranges) for name, ranges in missing.items()}
        total_ranges = sum(len(ranges) for ranges in missing.values())
        logger.info("Plan: %d channel(s) short across %d range(s)", len(missing), total_ranges)
        tags_label = f" tags={dict(options.tags)}" if options.tags else ""
        for name, ranges in missing.items():
            logger.info("  %s%s: %s", name, tags_label, [(rs, re) for rs, re in ranges])
        return report

    handler = PolarsExportHandler(
        source_client,
        points_per_request=options.points_per_request,
        points_per_dataframe=options.points_per_dataframe,
        channels_per_request=options.channels_per_request,
        num_workers=options.num_workers,
    )

    # phase="download": export the missing ranges to output_dir without streaming, then stop. A later
    # phase="stream" ingests them.
    if options.phase == "download":
        logger.info("Downloading %d channel(s) with missing data to %s", len(missing), options.output_dir)
        _stream_missing(handler, destination_dataset, missing, source_by_name, non_precise, options, download_only=True)
        # Trust nothing: verify the files on disk actually cover every detected-short bucket, and
        # surface what they don't in the report (the retry loop can bottom out and leave holes).
        report.still_short.extend(_reconcile_downloaded_files(missing, source_counts, source_by_name, options))
        if report.still_short:
            affected = sorted({s.channel for s in report.still_short})
            logger.warning(
                "Post-download verification: %d range(s) across %d channel(s) NOT covered by the "
                "downloaded files (see report / 'Still short'): %s",
                len(report.still_short),
                len(affected),
                ", ".join(affected[:10]) + ("..." if len(affected) > 10 else ""),
            )
        else:
            logger.info("Post-download verification: every detected-short bucket is covered by the downloaded files")
        return report

    # phase="all": stream, settle, re-detect, and retry whatever is still short. The phase validation
    # at the top guarantees a destination here.
    assert destination_dataset is not None
    _sync_and_retry(
        handler, destination_dataset, missing, source_by_name, non_precise, source_counts, start, end, options, report
    )
    return report


def _sync_and_retry(
    handler: PolarsExportHandler,
    destination_dataset: Dataset,
    missing: dict[str, list[tuple[int, int]]],
    source_by_name: Mapping[str, Channel],
    non_precise: set[str],
    source_counts: Mapping[str, ChannelBucketCounts],
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    options: ChannelSyncOptions,
    report: ChannelSyncReport,
) -> None:
    """Stream the missing ranges, wait for them to settle, and retry the buckets that never streamed.

    A bucket that was streamed but still reads as short can be late, so streaming it again could append
    duplicates. It is reported as still short instead. Mutates ``report`` (points_streamed,
    channels_synced, still_short, unverified).
    """
    initially_missing = set(missing)
    unverified = set(report.unverified)
    to_stream = missing
    sent: dict[str, set[int]] = {}
    for attempt in range(options.max_retries + 1):
        if attempt == 0:
            logger.info("Syncing %d channel(s) with missing data", len(missing))
        else:
            logger.info("Retry %d/%d: %d channel(s) not fully streamed", attempt, options.max_retries, len(to_stream))

        report.points_streamed += _stream_missing(
            handler, destination_dataset, to_stream, source_by_name, non_precise, options, sent=sent
        )

        deadline = time.monotonic() + options.settle_seconds
        to_check = set(missing)
        while True:
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(_SETTLE_POLL_SECONDS, remaining))
            unverified -= to_check
            missing, still_unverified = _detect_missing(
                source_counts, destination_dataset, start, end, options, only=[source_by_name[n] for n in to_check]
            )
            unverified |= still_unverified
            to_stream = _unsent_ranges(missing, sent, options.bucket)
            # A channel the stream just created cannot be counted until its metadata has caught up.
            uncounted = {name for name in still_unverified if source_counts[name].precise}
            # Stop once no streamed bucket is short: the rest never streamed, so waiting cannot fill it.
            if (to_stream == missing and not uncounted) or time.monotonic() >= deadline:
                break
            to_check = set(missing) | uncounted
        if not to_stream:
            break

    report.unverified = sorted(unverified)
    report.channels_synced = len(initially_missing - set(missing) - unverified)
    base_tags = dict(options.tags or {})
    for name, ranges in missing.items():
        for time_range in ranges:
            logger.warning(
                "Channel %r tags=%s range=[%d, %d) is still short after %d attempt(s); not synced",
                name,
                base_tags,
                time_range[0],
                time_range[1],
                options.max_retries + 1,
            )
            report.still_short.append(StillShort(name, base_tags, time_range))


def _unsent_ranges(
    missing: Mapping[str, list[tuple[int, int]]],
    sent: Mapping[str, set[int]],
    bucket: IntegralNanosecondsUTC,
) -> dict[str, list[tuple[int, int]]]:
    """Return the parts of ``missing`` whose buckets are not in ``sent``, without the emptied channels."""
    unsent: dict[str, list[tuple[int, int]]] = {}
    for name, ranges in missing.items():
        done = sent.get(name, set())
        for range_start, range_end in ranges:
            buckets = [b for b in _iter_bucket_starts(range_start, range_end, bucket) if b not in done]
            if buckets:
                left = _clip_ranges(merge_bucket_ranges(buckets, bucket), range_start, range_end)
                unsent.setdefault(name, []).extend(left)
    return unsent


def _detect_missing(
    source_counts: Mapping[str, ChannelBucketCounts],
    destination_dataset: Dataset | None,
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    options: ChannelSyncOptions,
    only: Sequence[Channel] | None = None,
) -> tuple[dict[str, list[tuple[int, int]]], set[str]]:
    """Return ``{channel_name: missing_ranges}`` and the names of channels that cannot be verified.

    A channel is unverified when it could not be counted on one side but holds data on both. An
    uncountable destination reads as empty the first time. On a retry its data has already been
    streamed, and streaming it again would append duplicates, so it is only reported.

    ``only`` restricts the comparison to the given channels (used on retries); otherwise every
    channel in ``source_counts`` is checked. Destination channels are looked up fresh each call so
    a re-detect sees newly-streamed data, and counted in batch.

    When ``destination_dataset`` is ``None``, the destination is treated as empty: every source
    bucket is considered missing.
    """
    scope_names = {ch.name for ch in only} if only is not None else set(source_counts)

    if destination_dataset is None:
        logger.info(
            "No destination configured; treating destination as empty — only channels with source data will sync"
        )
        dest_counts: Mapping[str, ChannelBucketCounts] = {}
    else:
        dest_by_name = {ch.name: ch for ch in destination_dataset.search_channels()}
        in_scope_dest = [dest_by_name[name] for name in scope_names if name in dest_by_name]

        logger.info(
            "Counting destination data across %d of %d in-scope channel(s)", len(in_scope_dest), len(scope_names)
        )
        # Strip _nominal_* tags for destination counting: internal tags (e.g. _nominal_ingest_rid)
        # identify source ingest sessions and will never match data written by the sync tool.
        # The destination is always queried with canonical (user-visible) tags only.
        dest_tags = {k: v for k, v in (options.tags or {}).items() if not k.startswith("_nominal_")} or None
        with _progress_bar(options.show_progress, len(in_scope_dest), "Counting destination channels") as advance:
            dest_counts = count_channels(
                in_scope_dest,
                start,
                end,
                options.bucket,
                dest_tags,
                channels_per_request=options.detect_channels_per_request,
                workers=options.detect_workers,
                request_delay=options.detect_request_delay,
                on_advance=advance,
                # A presence probe is anti-conservative on the destination: any data at all (e.g.
                # recent live ingest) would read as "every bucket covered" and silently mask real
                # gaps. Treat imprecisely-countable destination channels as empty instead.
                presence_fallback="empty",
            )

    missing: dict[str, list[tuple[int, int]]] = {}
    unverified: set[str] = set()
    for name in scope_names:
        src = source_counts[name]
        # Channel absent in the destination (not in dest_counts) -> zero data everywhere.
        dest = dest_counts.get(name) or ChannelBucketCounts(name, {}, precise=True)
        if not dest.precise:
            unverified.add(name)
            if only is not None:
                continue
        elif not src.precise and any(n and dest.counts.get(b) for b, n in src.counts.items()):
            unverified.add(name)
        short = shortfall_buckets(src, dest)
        if short:
            missing[name] = _clip_ranges(merge_bucket_ranges(short, options.bucket), start, end)
    return missing, unverified


def _buckets_in_range(range_start: int, range_end: int, bucket: IntegralNanosecondsUTC) -> int:
    """Number of buckets that ``[range_start, range_end)`` touches."""
    return len(_iter_bucket_starts(range_start, range_end, bucket))


def _clip_ranges(ranges: Sequence[tuple[int, int]], start: int, end: int) -> list[tuple[int, int]]:
    """Trim bucket-aligned ranges to the sync window, whose edges can fall inside a bucket."""
    return [(max(range_start, start), min(range_end, end)) for range_start, range_end in ranges]


def _stream_missing(
    handler: PolarsExportHandler,
    destination_dataset: Dataset | None,
    missing: Mapping[str, list[tuple[int, int]]],
    source_by_name: Mapping[str, Channel],
    non_precise: set[str],
    options: ChannelSyncOptions,
    download_only: bool = False,
    sent: dict[str, set[int]] | None = None,
) -> int:
    """Export each channel's missing ranges from the source and stream them to the destination.

    Channels whose rate the export *can* estimate (``precise``) are grouped by identical missing-range
    signature and exported together. Channels detection could only presence-probe (``non_precise`` --
    e.g. high-cardinality enums the rate estimator rejects) are exported one channel at a time with a
    recursive-halving fallback (see :func:`_export_and_stream_channel`). Returns points streamed.

    When ``download_only`` is set, no write stream is opened: each exported file is downloaded to
    ``output_dir`` and kept (not streamed, not deleted). The progress bar still advances by the slices
    each downloaded file covers. The return value is the would-stream point count and is ignored.

    ``sent`` collects the bucket starts streamed per channel, including those of a file that fails partway.
    """
    # Source channels were filtered to exportable (non-None) data types upstream, so data_type is
    # always present here; the comprehension makes that explicit for the type checker.
    type_by_name: dict[str, ChannelDataType] = {
        name: dt for name in missing if (dt := source_by_name[name].data_type) is not None
    }

    # Group the rate-estimable channels by identical missing-range signature so each range is exported
    # once with all the channels that need exactly it.
    groups: dict[tuple[tuple[int, int], ...], list[Channel]] = {}
    for name, ranges in missing.items():
        if name not in non_precise:
            groups.setdefault(tuple(ranges), []).append(source_by_name[name])
    fallback = [(source_by_name[name], ranges) for name, ranges in missing.items() if name in non_precise]

    # A slice is one (channel, missing-bucket) unit -- the exact, up-front total for the progress bar.
    total_slices = sum(_buckets_in_range(rs, re, options.bucket) for ranges in missing.values() for rs, re in ranges)

    points = 0
    description = "Downloading slices" if download_only else "Syncing slices"
    # One progress display for the whole pass (the export's own per-call bars are disabled). The bar
    # advances per processed file -- by the slices that file covers -- so it moves smoothly and only
    # counts data that actually landed (failed exports don't advance it). In download-only mode no
    # write stream is opened; files are downloaded and kept rather than streamed.
    stream_ctx: contextlib.AbstractContextManager[DataStream | None]
    if download_only:
        stream_ctx = contextlib.nullcontext(None)
    else:
        # Not download-only -> the caller (phase "all"/retry) always passes a destination.
        assert destination_dataset is not None
        stream_ctx = destination_dataset.get_write_stream(batch_size=options.batch_size)
    # Flatten the nested loops into task lists so the download-only path can fan them out. Each task
    # is fully self-contained: both worker functions swallow their own failures (returning 0 and
    # leaving the range short for re-detect), so tasks never poison each other.
    grouped_tasks = [
        (group_idx, channels, range_start, range_end)
        for group_idx, (signature, channels) in enumerate(groups.items())
        for range_start, range_end in signature
    ]
    # Indexes continue after the groups: they name the files, so the two kinds must not share one.
    fallback_tasks = [
        (ch_idx, channel, range_start, range_end)
        for ch_idx, (channel, ranges) in enumerate(fallback, start=len(groups))
        for range_start, range_end in ranges
    ]

    with (
        _progress_bar(options.show_progress, total_slices, description) as advance,
        stream_ctx as write_stream,
    ):
        stream: _PointStream | None = write_stream
        if write_stream is not None and sent is not None:
            stream = _RecordingStream(write_stream, options.bucket, sent)
        if download_only and options.download_workers > 1:
            # Download-only opens no shared write stream, so range exports are independent — fan them
            # out. Rich's Progress locks internally, so `advance` is safe from worker threads. The
            # streaming path stays serial: every exported file feeds one shared write stream.
            # Grouped tasks go through the halving path: download-only has no re-detect loop, so a
            # whole-export failure (timeout, transient no-file return) must retry here or the range
            # is silently lost.
            with ThreadPoolExecutor(max_workers=options.download_workers, thread_name_prefix="sync-download") as pool:
                futures = [
                    pool.submit(
                        _export_and_stream_halving,
                        handler,
                        stream,
                        channels,
                        range_start,
                        range_end,
                        type_by_name,
                        options,
                        advance,
                        group_idx=group_idx,
                    )
                    for group_idx, channels, range_start, range_end in grouped_tasks
                ] + [
                    pool.submit(
                        _export_and_stream_channel,
                        handler,
                        stream,
                        channel,
                        range_start,
                        range_end,
                        type_by_name,
                        options,
                        advance,
                        channel_idx=ch_idx,
                    )
                    for ch_idx, channel, range_start, range_end in fallback_tasks
                ]
                for future in as_completed(futures):
                    points += future.result()
        else:
            # Streaming (phase="all") keeps the log-and-continue behaviour: its verify loop re-detects
            # and retries. Download-only has no such loop, so failures retry via halving even serially.
            grouped_export = _export_and_stream_halving if download_only else _export_and_stream_range
            for group_idx, channels, range_start, range_end in grouped_tasks:
                points += grouped_export(
                    handler,
                    stream,
                    channels,
                    range_start,
                    range_end,
                    type_by_name,
                    options,
                    advance,
                    group_idx=group_idx,
                )
            for ch_idx, channel, range_start, range_end in fallback_tasks:
                points += _export_and_stream_channel(
                    handler,
                    stream,
                    channel,
                    range_start,
                    range_end,
                    type_by_name,
                    options,
                    advance,
                    channel_idx=ch_idx,
                )
    # Exiting the context flushes and closes the stream (wait=True).
    return points


def _reconcile_downloaded_files(
    missing: Mapping[str, list[tuple[int, int]]],
    source_counts: Mapping[str, ChannelBucketCounts],
    source_by_name: Mapping[str, Channel],
    options: ChannelSyncOptions,
) -> list[StillShort]:
    """Verify the files in ``output_dir`` cover every detected-short bucket; return what they don't.

    The download loop retries failures, but retries can bottom out (a single-bucket export that keeps
    failing is left short) -- this pass makes those holes loud instead of trusting the loop. A short
    bucket is covered when the files hold at least one point for the channel in it. A channel that was
    only probed for presence may have no source data in some buckets, so one point covers its range.

    Returns:
        One :class:`StillShort` per (channel, contiguous uncovered range), empty when fully covered.
    """
    assert options.output_dir is not None
    type_by_name = {name: dt for name in missing if (dt := source_by_name[name].data_type) is not None}
    rows = _count_file_rows(sorted(options.output_dir.glob("sync_*.csv.gz")), type_by_name, options.bucket)

    still: list[StillShort] = []
    tags = dict(options.tags or {})
    for name, ranges in missing.items():
        downloaded = rows.get(name, {})
        for range_start, range_end in ranges:
            uncovered = [b for b in _iter_bucket_starts(range_start, range_end, options.bucket) if b not in downloaded]
            if not source_counts[name].precise and len(uncovered) < _buckets_in_range(
                range_start, range_end, options.bucket
            ):
                continue
            holes = _clip_ranges(merge_bucket_ranges(uncovered, options.bucket), range_start, range_end)
            still.extend(StillShort(name, tags, hole) for hole in holes)
    return still


def _count_file_rows(
    paths: Sequence[Path], type_by_name: Mapping[str, ChannelDataType], bucket: IntegralNanosecondsUTC
) -> dict[str, dict[int, int]]:
    """Count the points per channel and bucket across exported files. Buckets without points are omitted."""
    totals: dict[str, dict[int, int]] = {}
    for path in paths:
        try:
            frame, time_col, data_columns = _read_export(path, type_by_name)
        except Exception:
            logger.warning("Could not read exported file %s; ignoring it", path, exc_info=True)
            continue
        starts = frame[time_col] // int(bucket) * int(bucket)
        for name in data_columns:
            channel_totals = totals.setdefault(name, {})
            for bucket_start, count in starts.filter(frame[name].is_not_null()).value_counts().iter_rows():
                channel_totals[bucket_start] = channel_totals.get(bucket_start, 0) + count
    return totals


def _export_and_stream(
    handler: PolarsExportHandler,
    stream: _PointStream | None,
    channels: Sequence[Channel],
    range_start: int,
    range_end: int,
    type_by_name: Mapping[str, ChannelDataType],
    options: ChannelSyncOptions,
    advance: Callable[[int], None] | None,
    *,
    skip_rate_estimation: bool = False,
    group_idx: int = 0,
    stream_after_export: bool = False,
) -> int:
    """Export ``channels`` over ``[range_start, range_end)`` to CSV, streaming each file the instant it
    finishes downloading. Returns points streamed; **re-raises** any whole-export failure so callers can
    decide how to handle it. A single-file *streaming* failure is non-fatal (logged, range left short).

    ``stream_after_export`` holds every file back until the whole export succeeds. A caller that exports
    the range again after a failure needs it, or the points of the finished files would stream twice.

    ``on_file_complete`` fires serially from the export's download-driving thread (no locking needed);
    ``advance`` (when given) moves the shared bar by the slices each file covers as it streams. When
    ``stream`` is ``None`` (download-only), each file is downloaded and kept but not streamed; the bar
    still advances by the file's slices.
    """
    if options.output_dir is not None:
        options.output_dir.mkdir(parents=True, exist_ok=True)
    tmp_ctx: contextlib.AbstractContextManager[str] = (
        contextlib.nullcontext(str(options.output_dir))
        if options.output_dir is not None
        else tempfile.TemporaryDirectory()
    )
    # When exporting to a temporary directory, delete each file once streamed so peak disk stays at
    # ~one file instead of the whole batch. A caller-provided output_dir is left intact for inspection.
    cleanup_files = options.output_dir is None
    points = 0

    def _on_file_complete(path: Path) -> None:
        nonlocal points
        try:
            streamed, slices, _skipped = _stream_file(stream, path, type_by_name, options.tags, options.bucket)
            points += streamed
            if advance is not None:
                advance(slices)
        except Exception:
            logger.exception("Failed to process exported file %s; range will be retried on re-detect", path)
        finally:
            if cleanup_files:
                path.unlink(missing_ok=True)

    with tmp_ctx as out_dir:
        paths = handler.export_to_files(
            channels,
            range_start,
            range_end - 1,  # the exporter includes samples at the end of its range
            out_dir,
            tags=options.tags,
            timestamp_type=_TIMESTAMP_TYPE,
            file_prefix=f"sync_{range_start}_{range_end}_g{group_idx:04d}",
            on_file_complete=None if stream_after_export else _on_file_complete,
            skip_rate_estimation=skip_rate_estimation,
        )
        if stream_after_export:
            for path in paths:
                _on_file_complete(path)
    # Download-only ranges come straight from detection, so source data exists by construction: an
    # export that produced no file is always a failure (observed cause: a transient estimation miss
    # makes the planner "see" no data and return silently). Raise so the halving caller retries.
    if stream is None and not paths:
        raise RuntimeError(
            f"export produced no file for [{range_start}, {range_end}) over {len(channels)} channel(s) "
            "despite detected shortfall"
        )
    return points


def _export_and_stream_range(
    handler: PolarsExportHandler,
    stream: _PointStream | None,
    channels: Sequence[Channel],
    range_start: int,
    range_end: int,
    type_by_name: Mapping[str, ChannelDataType],
    options: ChannelSyncOptions,
    advance: Callable[[int], None] | None = None,
    *,
    group_idx: int = 0,
) -> int:
    """Grouped, rate-sized export of ``channels`` over a range (the normal path). A whole-export
    failure is non-fatal: logged, and the range is left short for the verify/re-detect loop to retry.
    """
    try:
        return _export_and_stream(
            handler,
            stream,
            channels,
            range_start,
            range_end,
            type_by_name,
            options,
            advance,
            group_idx=group_idx,
        )
    except Exception as exc:
        logger.exception(
            "Export failed for range [%d, %d) over %d channel(s) (%s); range will be retried on re-detect",
            range_start,
            range_end,
            len(channels),
            exc,
        )
        return 0


def _export_and_stream_halving(
    handler: PolarsExportHandler,
    stream: _PointStream | None,
    channels: Sequence[Channel],
    range_start: int,
    range_end: int,
    type_by_name: Mapping[str, ChannelDataType],
    options: ChannelSyncOptions,
    advance: Callable[[int], None] | None,
    *,
    skip_rate_estimation: bool = False,
    group_idx: int = 0,
) -> int:
    """Export+stream ``channels`` over a range, halving the range and retrying on export failure.

    On any whole-export failure (backend timeout on a dense request, a transient no-file return, a
    dropped connection) the range splits at a bucket-aligned midpoint and each half retries -- a
    retry that also discovers a workable request size by trial. Bottoms out at one
    ``bucket``: a single-bucket export that still fails is left short (logged; the download phase's
    post-download reconciliation reports it).
    """
    try:
        return _export_and_stream(
            handler,
            stream,
            channels,
            range_start,
            range_end,
            type_by_name,
            options,
            advance,
            skip_rate_estimation=skip_rate_estimation,
            group_idx=group_idx,
            stream_after_export=True,
        )
    except Exception as exc:
        if _buckets_in_range(range_start, range_end, options.bucket) == 1:
            logger.warning(
                "%d channel(s) range [%d, %d) could not be exported even at one-bucket granularity (%s); leaving short",
                len(channels),
                range_start,
                range_end,
                exc,
            )
            return 0
        # A partially-successful export may have written some of its files before failing (a
        # column-partitioned request can succeed for one partition and fail for another). The halves
        # below re-export the WHOLE range, so any survivors of this attempt would overlap the
        # retried halves -- duplicate rows on disk that a later stream would re-append. Delete this
        # attempt's files (matched by their exact range-and-group prefix) before retrying.
        if options.output_dir is not None:
            prefix = f"sync_{range_start}_{range_end}_g{group_idx:04d}"
            for stale in options.output_dir.glob(f"{prefix}*"):
                if stale.name[len(prefix) : len(prefix) + 1].isdigit():
                    continue  # a longer group index that happens to share this prefix
                stale.unlink(missing_ok=True)
                logger.info("Removed partial file from failed export attempt: %s", stale.name)
        mid = halving_midpoint(range_start, range_end, int(options.bucket))
        logger.info(
            "Export failed for %d channel(s) over [%d, %d) (%s); halving at %d and retrying",
            len(channels),
            range_start,
            range_end,
            exc,
            mid,
        )
        return _export_and_stream_halving(
            handler,
            stream,
            channels,
            range_start,
            mid,
            type_by_name,
            options,
            advance,
            skip_rate_estimation=skip_rate_estimation,
            group_idx=group_idx,
        ) + _export_and_stream_halving(
            handler,
            stream,
            channels,
            mid,
            range_end,
            type_by_name,
            options,
            advance,
            skip_rate_estimation=skip_rate_estimation,
            group_idx=group_idx,
        )


def _export_and_stream_channel(
    handler: PolarsExportHandler,
    stream: _PointStream | None,
    channel: Channel,
    range_start: int,
    range_end: int,
    type_by_name: Mapping[str, ChannelDataType],
    options: ChannelSyncOptions,
    advance: Callable[[int], None] | None,
    *,
    channel_idx: int = 0,
) -> int:
    """Export+stream one channel whose rate can't be estimated (see :func:`_export_and_stream_halving`)."""
    return _export_and_stream_halving(
        handler,
        stream,
        [channel],
        range_start,
        range_end,
        type_by_name,
        options,
        advance,
        skip_rate_estimation=True,
        group_idx=channel_idx,
    )


def _stream_from_dir(
    destination_dataset: Dataset,
    output_dir: Path,
    type_by_name: Mapping[str, ChannelDataType],
    options: ChannelSyncOptions,
    dest_counts: Mapping[str, Mapping[int, int]] | None = None,
) -> int:
    """Stream every exported CSV already in ``output_dir`` into the destination (the ``"stream"`` phase).

    This is the read-from-disk counterpart of the download phase: no detection or export runs, so the
    files are taken as-is and each is fed through :func:`_stream_file`. There is no detection plan to
    size the bar in slices, so it advances per file. Files are left on disk. Returns points streamed.
    """
    files = sorted(p for p in output_dir.glob("*.csv*") if p.is_file())
    if not files:
        logger.warning("No exported CSVs found in %s; nothing to stream", output_dir)
        return 0

    covered: dict[str, set[int]] = {}
    if dest_counts is not None:
        # An export can split a bucket across files, so compare the destination with their total.
        for name, rows in _count_file_rows(files, type_by_name, options.bucket).items():
            channel_dest = dest_counts.get(name, {})
            covered[name] = {b for b, count in rows.items() if channel_dest.get(b, 0) >= count}

    logger.info("Streaming %d file(s) from %s", len(files), output_dir)
    points = 0
    skipped = 0
    with (
        _progress_bar(options.show_progress, len(files), "Streaming files") as advance,
        destination_dataset.get_write_stream(batch_size=options.batch_size) as stream,
    ):
        for path in files:
            try:
                streamed, _, file_skipped = _stream_file(
                    stream,
                    path,
                    type_by_name,
                    options.tags,
                    options.bucket,
                    covered=covered,
                )
                points += streamed
                skipped += file_skipped
            except Exception:
                logger.exception("Failed to stream file %s; skipping", path)
            finally:
                if advance is not None:
                    advance(1)
    if skipped:
        logger.info("Stream gate skipped %d point(s) in buckets the destination already fully covers", skipped)
    # Exiting the context flushes and closes the stream (wait=True).
    return points


def _polars_dtype(data_type: ChannelDataType) -> pl.DataType:
    """Map a channel data type to the polars dtype used to force the CSV re-read schema.

    STRING channels are read as strings (so numeric-looking labels stay strings). ``INT`` channels are
    too, and :func:`_parse_int_sample` parses each value: an ``INT``-typed channel may export floats,
    which ``Int64`` cannot parse, and ``Float64`` rounds integers beyond 2**53. ``Float64`` keeps a
    ``DOUBLE`` channel whose values look integral from being inferred as an integer.
    """
    if data_type in (ChannelDataType.STRING, ChannelDataType.INT):
        return pl.String()
    return pl.Float64()


def _parse_int_sample(text: str) -> int | float:
    """Parse one exported value of an INT channel, keeping a fractional value as a float."""
    try:
        return int(text)
    except ValueError:
        value = float(text)
        return int(value) if value.is_integer() else value


def _to_epoch_nanos(timestamps: pl.Series) -> pl.Series:
    """Convert exported ISO 8601 timestamps to integer nanoseconds. Integers are returned unchanged."""
    if timestamps.dtype != pl.String:
        return timestamps
    return timestamps.str.to_datetime(time_unit="ns", time_zone="UTC").dt.epoch("ns")


def _read_export(path: Path, type_by_name: Mapping[str, ChannelDataType]) -> tuple[pl.DataFrame, str, list[str]]:
    """Read one exported gzipped CSV.

    The file is a wide CSV: one timestamp column (ISO 8601, or integer epoch nanoseconds in
    hand-prepared files) plus one column per channel. The timestamp column is the single column that is
    not a known channel name.

    Returns:
        The frame with integer nanosecond timestamps, its timestamp column and its channel columns.
    """
    # Peek the header to know which columns this column-partitioned file carries, then force the
    # schema for the channel columns (ISO 8601 timestamps are read as strings and converted below).
    with gzip.open(path, "rb") as fh:
        raw = fh.read()
    # infer_schema_length=0 reads every column as a string -- we only need the names here, and this
    # peek must NOT infer types: a numeric column that looks integral within the inference sample but
    # holds a float later would otherwise raise "could not parse '<float>' as dtype i64" *before* the
    # type-forced main read below ever runs.
    header = pl.read_csv(raw, n_rows=0, infer_schema_length=0).columns
    schema_overrides = {col: _polars_dtype(type_by_name[col]) for col in header if col in type_by_name}
    # Wide multi-channel exports merge on timestamp, so a channel without a sample at a given row has
    # an empty cell. Treat empty as null (not the string "") so those rows are dropped, not streamed.
    # infer_schema_length=None scans the whole file when inferring any column not covered by the
    # overrides above, so a numeric column whose first rows look integral can't be typed Int64 and
    # then fail on a later float ("could not parse '12.65' as dtype i64").
    frame = pl.read_csv(raw, schema_overrides=schema_overrides, null_values=[""], infer_schema_length=None)

    if type_by_name:
        data_columns = [col for col in frame.columns if col in type_by_name]
        time_candidates = [col for col in frame.columns if col not in type_by_name]
        if len(time_candidates) == 1:
            time_col = time_candidates[0]
        else:
            # Fallback: a channel literally named "timestamp" can confuse the heuristic above.
            time_col = _get_exported_timestamp_channel(data_columns)
    else:
        # No source type metadata: identify the timestamp column by the exported name convention,
        # treat every other column as a data column, and let polars infer each column's type.
        time_col = _get_exported_timestamp_channel([])
        data_columns = [col for col in frame.columns if col != time_col]

    frame = frame.with_columns(_to_epoch_nanos(frame[time_col]))
    return frame, time_col, data_columns


def _stream_file(
    stream: _PointStream | None,
    path: Path,
    type_by_name: Mapping[str, ChannelDataType],
    tags: Mapping[str, str] | None,
    bucket: IntegralNanosecondsUTC,
    covered: Mapping[str, set[int]] | None = None,
) -> tuple[int, int, int]:
    """Re-read one exported gzipped CSV and enqueue every non-null point into ``stream``.

    When ``stream`` is ``None`` the file is read and measured but not enqueued (download-only mode):
    the returned point count reflects what *would* stream, and the slice count still advances the bar.

    ``covered`` holds the bucket starts per channel that the destination already has in full (the
    stream-phase coverage gate). Their rows are skipped, and the third returned element counts them.

    Returns ``(points_streamed, slices_covered, points_skipped)`` where a slice is one (channel,
    ``bucket``-wide bucket) cell that had data in this file -- used to advance the per-file progress
    bar.
    """
    frame, time_col, data_columns = _read_export(path, type_by_name)
    starts = frame[time_col] // int(bucket) * int(bucket)

    points = 0
    slices = 0
    skipped = 0
    for channel_name in data_columns:
        present = frame[channel_name].is_not_null()
        keep = present & ~starts.is_in(list((covered or {}).get(channel_name, ())))
        skipped += int(present.sum() - keep.sum())
        if not keep.any():
            continue
        timestamps = frame[time_col].filter(keep).to_list()
        values = frame[channel_name].filter(keep).to_list()
        if type_by_name.get(channel_name) == ChannelDataType.INT:
            values = [_parse_int_sample(v) for v in values]
        if stream is not None:
            stream.enqueue_batch(channel_name, timestamps, values, tags)
        points += len(values)
        # Distinct buckets this channel has data in within this file -- one slice each.
        slices += starts.filter(keep).n_unique()
    return points, slices, skipped


_TAGS_METADATA_FILE = "sync_tags.json"

_STREAM_SESSIONS_FILE = "stream_ingest_rids.json"

_UNDERCONSTRAINED_PROBE_BATCH = 200


def _build_underconstrained_expansion(  # noqa: PLR0912, PLR0915 - cohesive channel classifier; splitting would obscure it
    channels: Sequence[Channel],
    tag_filter: Mapping[str, str],
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    expand_user_visible: bool = True,
) -> list[tuple[dict[str, str], frozenset[str] | None]]:
    """Expand one tag filter into per-combination passes if any channels are underconstrained.

    Uses batchGetSeriesCount to efficiently identify channels where ``series_count > 1`` (the given
    filter matches multiple series), then calls ``get_available_tags()`` on each to find discriminating
    tag keys and their values, and builds the cartesian product of those values.

    Returns a list of ``(export_tags, channel_allowlist_or_None)`` pairs:

    * ``export_tags``: the tags to use for the actual export API call.
    * ``channel_allowlist_or_None``: if set, only these channels are processed in this pass.

    Behaviour:

    * If no channels are underconstrained: returns ``[(dict(tag_filter), None)]`` unchanged.
    * Channels underconstrained *only* by ``_nominal_*`` tags (e.g. ``_nominal_ingest_rid``) use the
      original filter, because the list of ingest RIDs can be truncated.
    * For channels underconstrained by non-internal tags (e.g. ``ts``): one pass per combination
      of those tag values, plus one pass for fully-constrained channels. Only when
      ``expand_user_visible=True``; otherwise these channels route through the original filter.

    Every channel appears in exactly one returned pass, routed to the most-constrained tag set.
    """
    if not channels:
        return [(dict(tag_filter), None)]

    clients = channels[0]._clients
    api_start = _SecondsNanos.from_flexible(start).to_api()
    api_end = _SecondsNanos.from_flexible(end).to_api()
    api_tag_filters = build_compute_tag_filter(dict(tag_filter))

    underconstrained_names: set[str] = set()
    channels_with_data_names: set[str] = set()

    for batch in batched(channels, _UNDERCONSTRAINED_PROBE_BATCH):
        batch_list = list(batch)
        try:
            matches = _batch_series_counts(clients, batch_list, api_tag_filters, api_start, api_end)
            channels_with_data_names.update(ch.name for ch, count in matches if count)
            underconstrained_names.update(ch.name for ch, count in matches if count is not None and count > 1)
        except Exception:
            logger.warning(
                "Underconstrained probe failed for a batch of %d channel(s); treating as fully constrained",
                len(batch_list),
            )
            for ch in batch_list:
                channels_with_data_names.add(ch.name)

    if not underconstrained_names:
        logger.debug("No underconstrained channels for filter %s", dict(tag_filter))
        return [(dict(tag_filter), None)]

    logger.info(
        "Found %d underconstrained channel(s) under filter %s; computing per-combination passes",
        len(underconstrained_names),
        dict(tag_filter),
    )

    fully_constrained: set[str] = channels_with_data_names - underconstrained_names
    by_name = {ch.name: ch for ch in channels}
    combo_to_channels: dict[tuple[tuple[str, str], ...], set[str]] = {}
    internal_tag_only: list[str] = []

    for ch_name in sorted(underconstrained_names):
        channel = by_name.get(ch_name)
        if channel is None:
            continue
        try:
            available = channel.get_available_tags(start_time=start, end_time=end, initial_tags=dict(tag_filter))
        except Exception:
            logger.warning("get_available_tags failed for channel %r; routing through original filter", ch_name)
            fully_constrained.add(ch_name)
            continue

        # Non-internal discriminating keys (e.g. "ts") drive user-visible expansion passes.
        # Internal keys (prefixed "_nominal_") are system metadata and never expand.
        discriminating = {k: sorted(v) for k, v in available.items() if len(v) > 1 and not k.startswith("_nominal_")}
        if not discriminating:
            internal_tag_only.append(ch_name)
            # Route through the original (canonical) filter instead of per-_nominal_* passes.
            #
            # Per-RID expansion was designed to ensure each series exports cleanly by pinning the
            # _nominal_ingest_rid on the source query. But it has a critical blind spot: if a channel
            # has many recent sessions (e.g. 75+ in April-June), get_available_tags hits its value
            # limit and the older session RIDs are silently truncated. Any data from those older
            # sessions — or from the pre-tagging era (before _nominal_ingest_rid was auto-attached) —
            # would be missed entirely.
            #
            # The canonical filter (no RID restriction) captures all data regardless of tagging era
            # and avoids duplicate files in the output directory. The export warns about underconstrained
            # channels but returns all points, making the canonical approach strictly more complete.
            fully_constrained.add(ch_name)
            continue

        if expand_user_visible:
            keys = sorted(discriminating.keys())
            for combo_values in itertools.product(*(discriminating[k] for k in keys)):
                full_tags = {**dict(tag_filter), **dict(zip(keys, combo_values))}
                combo_key = tuple(sorted(full_tags.items()))
                combo_to_channels.setdefault(combo_key, set()).add(ch_name)
        else:
            # User-visible expansion disabled — route through original filter.
            fully_constrained.add(ch_name)

    if internal_tag_only:
        sample = ", ".join(internal_tag_only[:10]) + ("..." if len(internal_tag_only) > 10 else "")
        logger.info(
            "%d channel(s) underconstrained only by internal (_nominal_*) tags under filter %s "
            "(routing through canonical filter to capture pre-RID-tag data): %s",
            len(internal_tag_only),
            dict(tag_filter),
            sample,
        )

    # If every underconstrained channel fell back (no user-visible expansion),
    # return the original filter with no channel restriction.
    if not combo_to_channels and not fully_constrained:
        return [(dict(tag_filter), None)]

    passes: list[tuple[dict[str, str], frozenset[str] | None]] = []

    if fully_constrained:
        passes.append((dict(tag_filter), frozenset(fully_constrained)))
    else:
        logger.info(
            "All channels under filter %s are underconstrained; skipping original filter pass", dict(tag_filter)
        )

    for combo_key, ch_names in sorted(combo_to_channels.items()):
        combo_tags = dict(combo_key)
        sample = ", ".join(sorted(ch_names)[:5]) + ("..." if len(ch_names) > 5 else "")
        logger.info("  Expansion pass %s → %d channel(s): %s", combo_tags, len(ch_names), sample)
        passes.append((combo_tags, frozenset(ch_names)))

    return passes


def sync_missing_channel_data_for_tag_filters(
    source_dataset: Dataset | None,
    source_client: NominalClient | None,
    destination_dataset: Dataset | None,
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    tag_filters: Sequence[Mapping[str, str]] | None = None,
    base_options: ChannelSyncOptions | None = None,
    expand_underconstrained: bool = False,
) -> list[ChannelSyncReport]:
    """Run :func:`sync_missing_channel_data` once per tag filter, returning one report per filter.

    Warning:
        For experimental use only. The behavior and signature can change without notice. Writes to the
        destination are append-only, so check the results on a test dataset first.

    ``tag_filters`` is a list of tag dicts (e.g. ``[{"asset_id": "cr230"}, {"asset_id": "cr236"}]``).
    Each filter drives a separate sync pass over the same ``[start, end)`` window.

    When ``base_options.output_dir`` is set, each filter's exported files land in a subdirectory
    named after the filter (e.g. ``output_dir/asset_id_cr236/``), and a ``sync_tags.json`` file is
    written there so the stream phase can reconstruct the tag mapping without re-specifying it.

    For ``phase="stream"``, ``tag_filters`` may be omitted: the function auto-discovers subdirectories
    under ``base_options.output_dir`` that contain a ``sync_tags.json`` written by a prior download.

    ``expand_underconstrained`` splits channels that hold several series under one filter (e.g. several
    ``ts`` tag values) into one pass per tag combination. ``_nominal_*`` tags are never expanded.
    """
    import json

    base_options = base_options or ChannelSyncOptions()

    if tag_filters is None:
        if base_options.phase != "stream" or base_options.output_dir is None:
            raise ValueError("tag_filters is required unless phase='stream' and output_dir is set (auto-discovery)")
        tag_filters = _discover_tag_filters(base_options.output_dir)
        if not tag_filters:
            logger.warning(
                "No %s files found under %s; nothing to stream", _TAGS_METADATA_FILE, base_options.output_dir
            )
            return []

    filter_passes: list[tuple[dict[str, str], frozenset[str] | None]]
    if base_options.phase != "stream" and source_dataset is not None:
        all_source_channels = [ch for ch in source_dataset.search_channels() if ch.data_type in POLARS_TYPES]
        # Honour any user-specified channel_allowlist before probing for underconstrained channels
        # so the expansion only considers the channels the user cares about.
        if base_options.channel_allowlist is not None:
            all_source_channels = [ch for ch in all_source_channels if ch.name in base_options.channel_allowlist]
        filter_passes = []
        for tf in tag_filters:
            filter_passes.extend(
                _build_underconstrained_expansion(
                    all_source_channels, tf, start, end, expand_user_visible=expand_underconstrained
                )
            )
    else:
        filter_passes = [(dict(tf), None) for tf in tag_filters]

    reports = []
    for tags, allowlist in filter_passes:
        # Tag values come from the source dataset, so a separator must not redirect the files.
        tag_label = "_".join(f"{k}_{v}" for k, v in tags.items()).replace("/", "%2F").replace("\\", "%5C")
        output_dir = base_options.output_dir / tag_label if base_options.output_dir is not None else None
        # When expansion returns allowlist=None (no pass-level restriction), preserve any
        # channel_allowlist the caller set on base_options rather than clearing it.
        effective_allowlist = allowlist if allowlist is not None else base_options.channel_allowlist
        options = replace(base_options, tags=tags, output_dir=output_dir, channel_allowlist=effective_allowlist)
        logger.info("=== Syncing tag filter: %s ===", tags)

        if base_options.phase == "download" and output_dir is not None:
            output_dir.mkdir(parents=True, exist_ok=True)
            (output_dir / _TAGS_METADATA_FILE).write_text(json.dumps(tags))

        report = sync_missing_channel_data(source_dataset, source_client, destination_dataset, start, end, options)
        reports.append(report)
    return reports


def _discover_tag_filters(output_dir: Path) -> list[dict[str, str]]:
    """Return tag dicts from ``sync_tags.json`` files in subdirectories of ``output_dir``."""
    import json

    filters = []
    for subdir in sorted(output_dir.iterdir()):
        meta = subdir / _TAGS_METADATA_FILE
        if subdir.is_dir() and meta.exists():
            filters.append(json.loads(meta.read_text()))
            logger.debug("Discovered tag filter %s from %s", filters[-1], meta)
    return filters
