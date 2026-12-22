"""Per-channel, per-bucket detection of data the destination is missing over a window.

Detection answers one question for every channel in scope: *for each time bucket in the window,
does the destination have at least as much data as the source?* A bucket where the destination
falls short (``src_count > dest_count``, "any shortfall") is a sync target. A channel absent in the
destination reads as all-zero counts, so it is handled identically to a channel that exists but is
empty over the window.

Counts are obtained server-side and **in batch**: :func:`count_channels` summarizes many channels
in one ``BatchComputeWithUnits`` request (chunked, with chunks issued across a thread pool), so a
dataset with thousands of channels costs a few hundred requests rather than one per channel.

* **Numeric** (``DOUBLE`` / ``INT``) channels yield exact per-bucket counts from numeric decimation.
* **String** (``STRING``) channels yield exact per-bucket counts from enum decimation (the per-bucket
  histogram frequencies sum to the count).
* A **STRING** channel whose window holds too many distinct values for one request
  (``Compute:TooManyCategories``) is recounted alone over recursively halved windows, which keeps
  its counts exact.
* Any other channel whose batched compute result errored (or is non-batchable) falls back to a whole-window
  **presence** probe via ``batchGetSeriesCount`` (1 if ``series_count > 0`` in the window, else 0,
  uniform across buckets). This is tag-independent -- it does not require the series to carry tags --
  but it loses per-bucket granularity. Caveat: ``series_count`` is empty for non-Nominal/external
  datasources, which read as no-data; acceptable for Nominal->Nominal migration.
"""

from __future__ import annotations

import concurrent.futures
import logging
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from nominal._utils.iterator_tools import batched
from nominal.core._utils.api_tools import build_compute_tag_filter
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core.channel import Channel, ChannelDataType, _batch_series_counts
from nominal.experimental.compute._buckets import _enum_buckets_from_compute_response
from nominal.protos.compute.v1 import compute_pb2, execution_inputs_pb2, execution_results_pb2
from nominal.ts import IntegralNanosecondsUTC, _SecondsNanos

logger = logging.getLogger(__name__)

_BATCHABLE_TYPES = frozenset({ChannelDataType.DOUBLE, ChannelDataType.INT, ChannelDataType.STRING})
DEFAULT_DETECT_CHANNELS_PER_REQUEST = 100
DEFAULT_DETECT_WORKERS = 8
_PRESENCE_PROBE_BATCH = 200
# The compute backend rejects any summarize request where window / resolution exceeds
# DEFAULT_MAX_RESULT_POINTS = 10_000 (scout ComputeUtils.isResolutionIntervalTooSmall ->
# Compute:ResolutionIntervalTooSmallForRange). Long windows are therefore counted in segments of at
# most this many buckets per request and the per-bucket counts merged client-side.
MAX_BUCKETS_PER_REQUEST = 10_000
# A STRING channel whose window holds more distinct values than the backend's maxCategories (default
# 100, scout PlottingConfiguration) errors with Compute:TooManyCategories and is recounted by halving
# the window. This caps the requests spent on one channel; past it the channel takes the fallback.
MAX_HALVING_REQUESTS_PER_CHANNEL = 512


def _iter_bucket_starts(
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    bucket: IntegralNanosecondsUTC,
) -> list[int]:
    """Return the start (ns) of every bucket covering ``[start, end)``.

    Buckets are ``bucket`` nanoseconds wide and tile forward from ``start``. The final bucket may
    extend past ``end``; it is included as long as its start is strictly before ``end``.
    """
    if bucket <= 0:
        raise ValueError(f"bucket must be positive, got {bucket}")
    if end <= start:
        raise ValueError(f"end ({end}) must be after start ({start})")
    starts: list[int] = []
    current = int(start)
    while current < end:
        starts.append(current)
        current += int(bucket)
    return starts


def merge_bucket_ranges(bucket_starts: list[int], bucket: IntegralNanosecondsUTC) -> list[tuple[int, int]]:
    """Merge contiguous bucket-starts into ``[start, end)`` ranges.

    Warning:
        For experimental use only. The behavior and signature can change without notice.

    Adjacent buckets (where one bucket's start plus ``bucket`` equals the next start) coalesce into
    a single range so the export issues one request per contiguous span instead of one per bucket.

    Args:
        bucket_starts: Bucket-start timestamps (ns) to merge; duplicates and order are tolerated.
        bucket: Bucket width (nanoseconds), used to detect adjacency.

    Returns:
        The coalesced ``(start, end)`` ranges, sorted ascending.
    """
    ordered = sorted(set(bucket_starts))
    ranges: list[tuple[int, int]] = []
    for start in ordered:
        end = start + int(bucket)
        if ranges and start == ranges[-1][1]:
            ranges[-1] = (ranges[-1][0], end)
        else:
            ranges.append((start, end))
    return ranges


def _iter_window_segments(
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    bucket: IntegralNanosecondsUTC,
    max_buckets: int,
) -> list[tuple[int, int]]:
    """Split ``[start, end)`` into consecutive segments of at most ``max_buckets`` buckets each.

    Segment edges land on the global bucket grid (``start + k * max_buckets * bucket``), so a bucket
    never straddles two segments and per-segment counts merge without overlap.
    """
    span = int(bucket) * max_buckets
    edges = list(range(int(start), int(end), span)) + [int(end)]
    return list(zip(edges, edges[1:]))


@dataclass(frozen=True)
class ChannelBucketCounts:
    """Per-bucket data counts for a single channel.

    ``counts`` maps each bucket-start (ns) to a count. For numeric/string channels this is an exact
    point count; for the presence fallback it is 1 if the channel has any data in the window (else
    0), uniform across buckets. ``precise`` distinguishes the two so callers can report the coarser
    fallback granularity if desired.

    ``high_cardinality`` marks a STRING channel that was too varied to count in one request and was
    counted over halved windows instead. Its counts are exact, but the export cannot estimate its
    rate either, so it needs the per-channel halving export.
    """

    channel: str
    counts: Mapping[int, int]
    precise: bool
    high_cardinality: bool = False


def shortfall_buckets(source: ChannelBucketCounts, destination: ChannelBucketCounts) -> list[int]:
    """Return the bucket-starts (sorted) where the destination has fewer points than the source.

    Warning:
        For experimental use only. The behavior and signature can change without notice.

    "Any shortfall" rule: a bucket is a sync target when ``src_count > dest_count``.

    Args:
        source: Per-bucket counts on the source side.
        destination: Per-bucket counts on the destination side (missing buckets count as zero).

    Returns:
        The sorted bucket-starts (ns) that are short on the destination.
    """
    return sorted(
        bucket_start
        for bucket_start, src_count in source.counts.items()
        if src_count > destination.counts.get(bucket_start, 0)
    )


def count_channels(  # noqa: PLR0912 - one cohesive segment/chunk/fallback pipeline
    channels: Sequence[Channel],
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    bucket: IntegralNanosecondsUTC,
    tags: Mapping[str, str] | None = None,
    *,
    channels_per_request: int = DEFAULT_DETECT_CHANNELS_PER_REQUEST,
    workers: int = DEFAULT_DETECT_WORKERS,
    request_delay: float = 0.0,
    on_advance: Callable[[int], None] | None = None,
    presence_fallback: Literal["present", "empty"] = "present",
) -> dict[str, ChannelBucketCounts]:
    """Count per-bucket data for many channels using batched, parallel server-side compute.

    Warning:
        For experimental use only. The behavior and signature can change without notice.

    Numeric and string channels are summarized in ``BatchComputeWithUnits`` requests, chunked by
    ``channels_per_request`` with chunks issued across ``workers`` threads. Windows longer than
    ``MAX_BUCKETS_PER_REQUEST`` buckets are counted in multiple per-segment requests (the backend
    rejects summarize requests beyond that many buckets) and merged client-side.

    STRING channels whose batch result errored are first recounted one at a time over halved windows
    (see :func:`_count_string_by_halving`). Channels that still cannot be counted precisely
    (non-batchable data types, or a batch result that errored in any segment) take the fallback
    selected by ``presence_fallback``:

    * ``"present"``: a whole-window presence probe -- 1 in every bucket if the channel has any data
      in the window, else 0. Correct for the *source* side, where the worst case is syncing a range
      that was already fine.
    * ``"empty"``: 0 in every bucket, no probe. Required for the *destination* side: a probe that
      finds any data (e.g. recent live ingest) would otherwise read as "every bucket covered" and
      silently mask real gaps. Treating the side as empty makes the worst case a re-download, never
      a silent skip.

    Args:
        channels: The channels to count. Assumed to have unique names and share a single client
            (e.g. all from one dataset).
        start: Start of the window, inclusive (nanoseconds UTC).
        end: End of the window, exclusive (nanoseconds UTC).
        bucket: Bucket width (nanoseconds) the window is subdivided into.
        tags: Optional datascope tag filter applied to every channel's count.
        channels_per_request: Channels summarized per batched compute request.
        workers: Threads issuing batched requests concurrently.
        request_delay: Seconds to sleep between consecutive batch submissions (rate-limiting).
        on_advance: Optional progress hook called with the number of channels resolved each step
            (summing to ``len(channels)`` over the call) -- drives the caller's detection bar.
        presence_fallback: How imprecisely-countable channels are represented (see above).

    Returns:
        A mapping of channel name to its :class:`ChannelBucketCounts`, for every input channel.
    """
    starts = _iter_bucket_starts(start, end, bucket)
    batchable = [c for c in channels if c.data_type in _BATCHABLE_TYPES]
    fallback = [c for c in channels if c.data_type not in _BATCHABLE_TYPES]

    results: dict[str, ChannelBucketCounts] = {}
    errored_by_name: dict[str, Channel] = {}
    merged: dict[str, dict[int, int]] = {}
    chunks = [batchable[i : i + channels_per_request] for i in range(0, len(batchable), channels_per_request)]
    segments = _iter_window_segments(start, end, bucket, MAX_BUCKETS_PER_REQUEST)

    if chunks:
        logger.info(
            "Counting %d channel(s) over %d bucket(s) in %d batched request(s) across %d worker(s)%s",
            len(batchable),
            len(starts),
            len(chunks) * len(segments),
            workers,
            f" ({len(segments)} window segment(s) of <={MAX_BUCKETS_PER_REQUEST} buckets)" if len(segments) > 1 else "",
        )
        for seg_idx, (seg_start, seg_end) in enumerate(segments):
            seg_starts = _iter_bucket_starts(seg_start, seg_end, bucket)
            done = 0
            with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(workers, len(chunks)))) as pool:
                futures = []
                for i, chunk in enumerate(chunks):
                    if request_delay > 0 and (i > 0 or seg_idx > 0):
                        time.sleep(request_delay)
                    futures.append(pool.submit(_count_chunk, chunk, seg_start, seg_end, bucket, seg_starts, tags))
                for future in concurrent.futures.as_completed(futures):
                    chunk_counts, chunk_errored = future.result()
                    for name, cbc in chunk_counts.items():
                        merged.setdefault(name, {}).update(cbc.counts)
                    for ch in chunk_errored:
                        errored_by_name[ch.name] = ch
                    done += len(chunk_counts) + len(chunk_errored)
                    if len(segments) > 1:
                        logger.info(
                            "Detection progress: %d/%d channels counted (segment %d/%d)",
                            done,
                            len(batchable),
                            seg_idx + 1,
                            len(segments),
                        )
                    else:
                        logger.info("Detection progress: %d/%d channels counted", done, len(batchable))
                    # Advance once per channel over the whole call: every batchable channel advances
                    # during the first segment; non-batchable ones advance in the fallback pass.
                    if on_advance is not None and seg_idx == 0:
                        on_advance(len(chunk_counts) + len(chunk_errored))
        # A channel that errored in ANY segment has incomplete counts; route it to the fallback
        # rather than presenting a partial (silently gappy) precise result.
        for ch in batchable:
            if ch.name not in errored_by_name:
                results[ch.name] = ChannelBucketCounts(ch.name, merged.get(ch.name, {}), precise=True)

        # STRING channels usually error because the window holds more distinct values than one
        # request may summarize. Recount those one at a time over halved windows.
        for ch in [c for c in errored_by_name.values() if c.data_type == ChannelDataType.STRING]:
            halved = _count_string_by_halving(ch, segments, start, bucket, tags, request_delay)
            if halved is not None:
                results[ch.name] = ChannelBucketCounts(ch.name, halved, precise=True, high_cardinality=True)
                del errored_by_name[ch.name]

    errored = list(errored_by_name.values())
    presence_channels = fallback + errored
    if presence_channels:
        sample = ", ".join(sorted(c.name for c in presence_channels)[:10]) + (
            "..." if len(presence_channels) > 10 else ""
        )
        if presence_fallback == "empty":
            logger.warning(
                "%d channel(s) could not be counted precisely (non-batchable type or batch error); "
                "treating them as EMPTY on this side so every source bucket reads as short "
                "(worst case re-download, never a silent skip): %s",
                len(presence_channels),
                sample,
            )
            for channel in presence_channels:
                results[channel.name] = ChannelBucketCounts(channel.name, dict.fromkeys(starts, 0), precise=False)
        else:
            logger.warning(
                "%d channel(s) could not be counted precisely (non-batchable type or batch error); "
                "falling back to a whole-window presence probe (uniform per-bucket counts): %s",
                len(presence_channels),
                sample,
            )
            with_data = _channels_with_data(presence_channels, start, end, tags, None)
            for channel in presence_channels:
                present = 1 if channel.name in with_data else 0
                results[channel.name] = ChannelBucketCounts(channel.name, dict.fromkeys(starts, present), precise=False)
        if on_advance is not None:
            on_advance(len(fallback))

    return results


def _count_chunk(
    chunk: Sequence[Channel],
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    bucket: IntegralNanosecondsUTC,
    starts: list[int],
    tags: Mapping[str, str] | None,
) -> tuple[dict[str, ChannelBucketCounts], list[Channel]]:
    """Run one batched compute request for a chunk of channels; return counts and any that errored."""
    outcomes = _batch_compute(
        chunk[0]._clients, [_bucket_request(channel, tags, start, end, len(starts)) for channel in chunk]
    )

    # The API contract is one result per requested channel. A length mismatch would otherwise let
    # zip(strict=False) silently drop the trailing channels: they would land in neither counts nor
    # errored, never enter source_counts, and be excluded from the whole sync with no warning. Fail
    # loud instead -- this propagates out of count_channels (no try/except there) and aborts the run.
    if len(outcomes) != len(chunk):
        raise RuntimeError(
            f"BatchComputeWithUnits returned {len(outcomes)} result(s) for "
            f"{len(chunk)} requested channel(s); cannot map results to channels"
        )

    counts: dict[str, ChannelBucketCounts] = {}
    errored: list[Channel] = []
    for channel, outcome in zip(chunk, outcomes):  # lengths verified equal above
        binned = _counts_from_response(outcome.success, starts, bucket, start) if outcome.HasField("success") else None
        if binned is None:
            errored.append(channel)
        else:
            counts[channel.name] = ChannelBucketCounts(channel.name, binned, precise=True)
    return counts, errored


def _count_string_by_halving(
    channel: Channel,
    segments: Sequence[tuple[int, int]],
    start: IntegralNanosecondsUTC,
    bucket: IntegralNanosecondsUTC,
    tags: Mapping[str, str] | None,
    request_delay: float,
) -> dict[int, int] | None:
    """Count one STRING channel per bucket by halving any window that has too many distinct values.

    The backend rejects an enum summary whose window holds more than ``maxCategories`` distinct
    values with ``Compute:TooManyCategories``. Each rejected window is split in two and both halves
    are counted again. A window that spans several buckets splits on a bucket edge, so no bucket is
    split across requests unless the bucket itself is too large. Requests go out one at a time,
    ``request_delay`` seconds apart.

    Args:
        channel: The STRING channel to count.
        segments: The ``[start, end)`` segments of the full window, on the bucket grid.
        start: Start of the full window. Bucket edges are ``start + k * bucket``.
        bucket: Bucket width (nanoseconds).
        tags: Optional datascope tag filter.
        request_delay: Seconds to sleep before every request after the first.

    Returns:
        Per-bucket counts over the full window, or None when any request fails with another error,
        a window cannot be split further, or the channel needs more than
        ``MAX_HALVING_REQUESTS_PER_CHANNEL`` requests. On None the caller uses its usual fallback.
    """
    grid = int(start)
    width = int(bucket)
    sent = 0

    def count_window(lo: int, hi: int) -> dict[int, int] | None:
        nonlocal sent
        if sent >= MAX_HALVING_REQUESTS_PER_CHANNEL:
            return None
        if request_delay > 0 and sent > 0:
            time.sleep(request_delay)
        sent += 1
        first = grid + (lo - grid) // width * width
        starts = list(range(first, hi, width))
        counts, error_type = _count_single(channel, lo, hi, starts, bucket, tags)
        if counts is not None:
            return counts
        if error_type is None or "TooManyCategories" not in error_type or hi - lo <= 1:
            return None
        mid = _halving_midpoint(lo, hi, grid, width)
        left = count_window(lo, mid)
        if left is None:
            return None
        right = count_window(mid, hi)
        if right is None:
            return None
        for bucket_start, n in right.items():
            left[bucket_start] = left.get(bucket_start, 0) + n
        return left

    totals: dict[int, int] = {}
    for seg_start, seg_end in segments:
        seg_counts = count_window(int(seg_start), int(seg_end))
        if seg_counts is None:
            logger.warning(
                "Could not count high-cardinality channel %r by halving after %d request(s)", channel.name, sent
            )
            return None
        totals.update(seg_counts)
    logger.info("Counted high-cardinality channel %r in %d halved request(s)", channel.name, sent)
    return totals


def _halving_midpoint(lo: int, hi: int, grid: int, width: int) -> int:
    """Split point for ``[lo, hi)``: the bucket edge nearest the middle, else the exact middle."""
    first_edge = grid + ((lo - grid) // width + 1) * width
    if first_edge >= hi:
        return lo + (hi - lo) // 2
    last_edge = grid + ((hi - 1 - grid) // width) * width
    middle = lo + (hi - lo) // 2
    nearest = grid + (middle - grid + width // 2) // width * width
    return min(max(nearest, first_edge), last_edge)


def _count_single(
    channel: Channel,
    start: int,
    end: int,
    starts: list[int],
    bucket: IntegralNanosecondsUTC,
    tags: Mapping[str, str] | None,
) -> tuple[dict[int, int] | None, str | None]:
    """Count one channel over ``[start, end)`` in one request.

    Returns:
        ``(counts, None)`` on success, keyed by ``starts``. ``(None, error_type)`` when the compute
        result failed, where ``error_type`` is the backend's error name (or None if absent).
    """
    outcomes = _batch_compute(channel._clients, [_bucket_request(channel, tags, start, end, len(starts))])
    if len(outcomes) != 1:
        raise RuntimeError(f"BatchComputeWithUnits returned {len(outcomes)} result(s) for 1 requested channel")
    outcome = outcomes[0]
    if not outcome.HasField("success"):
        return None, outcome.failure.error_type if outcome.HasField("failure") else None
    return _counts_from_response(outcome.success, starts, bucket, starts[0]), None


def _batch_compute(
    clients: Channel._Clients, inputs: list[execution_inputs_pb2.ExecutionInput]
) -> list[execution_results_pb2.ComputationOutcome]:
    """Send one ``BatchComputeWithUnits`` request and return one outcome per input."""
    with translate_grpc_errors():
        response = clients.compute.BatchComputeWithUnits(compute_pb2.BatchComputeWithUnitsRequest(inputs=inputs))
    return [result.outcome for result in response.results]


def _bucket_request(
    channel: Channel,
    tags: Mapping[str, str] | None,
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    buckets: int,
) -> execution_inputs_pb2.ExecutionInput:
    """Build a bucketed series summary request for one channel (tag-filtered)."""
    return channel._series_summary_input(start, end, tags, buckets=buckets)


def _counts_from_response(
    response: execution_results_pb2.ComputationResult,
    starts: list[int],
    bucket: IntegralNanosecondsUTC,
    start: IntegralNanosecondsUTC,
) -> dict[int, int] | None:
    """Bin a single channel's compute result into per-bucket counts, or None if untyped.

    Each bucket is binned by its first sample -- a real sample inside the bucket, always within
    ``[start, end)``. A decimated bucket's own timestamp is its **exclusive right edge**, which the
    backend grid-aligns to the epoch (and at one bucket uses ``resolution = window + 1ns``), so it is
    *not* ``start + (i+1)*bucket`` and cannot be shifted back by one ``bucket`` reliably -- doing so
    underflows below ``start`` for a single bucket and drops the count entirely. Binning by the first
    sample is independent of the backend's bucket width and grid, so it is correct for raw and
    decimated results alike. Any other result kind is untyped for our purposes -> None, so the
    channel falls back to a presence probe.
    """
    counts = dict.fromkeys(starts, 0)
    match response.WhichOneof("kind"):
        case "numeric_buckets":
            for numeric_bucket in response.numeric_buckets.buckets:
                statistics = numeric_bucket.statistics
                if statistics.HasField("first"):
                    point_ns = _SecondsNanos.from_proto(statistics.first.timestamp).to_nanoseconds()
                    _add_to_bucket(counts, starts, point_ns, bucket, start, statistics.count)
        case "numeric_samples":
            for sample in response.numeric_samples.samples:
                point_ns = _SecondsNanos.from_proto(sample.timestamp).to_nanoseconds()
                _add_to_bucket(counts, starts, point_ns, bucket, start, 1)
        case "numeric_sample":
            if response.numeric_sample.HasField("sample"):
                point_ns = _SecondsNanos.from_proto(response.numeric_sample.sample.timestamp).to_nanoseconds()
                _add_to_bucket(counts, starts, point_ns, bucket, start, 1)
        case "categorical_buckets" | "categorical_samples":
            for enum_bucket in _enum_buckets_from_compute_response(response):
                total = sum(enum_bucket.frequencies.values())
                _add_to_bucket(counts, starts, enum_bucket.first_point.timestamp, bucket, start, total)
        case _:
            return None
    return counts


def _channels_with_data(
    channels: Sequence[Channel],
    start: IntegralNanosecondsUTC,
    end: IntegralNanosecondsUTC,
    tags: Mapping[str, str] | None,
    on_advance: Callable[[int], None] | None,
) -> set[str]:
    """Return the names of channels that have any data in ``[start, end)`` via ``batchGetSeriesCount``.

    Tag-independent presence probe: a channel counts as present when ``series_count > 0``, regardless
    of whether the series carries tags. Channels are probed in batches of ``_PRESENCE_PROBE_BATCH``.

    Args:
        channels: Channels to probe. Assumed to share a single client.
        start: Start of the window, inclusive (nanoseconds UTC).
        end: End of the window, exclusive (nanoseconds UTC).
        tags: Optional datascope tag filter applied to every channel's probe.
        on_advance: Optional progress hook, advanced by the batch length each step (summing to
            ``len(channels)`` over the call).

    Returns:
        The set of channel names confirmed to have data in the window.
    """
    if not channels:
        return set()

    clients = channels[0]._clients
    api_start = _SecondsNanos.from_nanoseconds(start).to_api()
    api_end = _SecondsNanos.from_nanoseconds(end).to_api()
    tag_filters = build_compute_tag_filter(tags)

    with_data: set[str] = set()
    for batch in batched(channels, _PRESENCE_PROBE_BATCH):
        batch_list = list(batch)
        try:
            matches = _batch_series_counts(clients, batch_list, tag_filters, api_start, api_end)
            with_data.update(ch.name for ch, count in matches if count)
        except Exception:
            # Conservative: never drop real data on a probe failure -- treat the whole batch as
            # present so its buckets are (re)synced rather than silently excluded (mirrors sync.py).
            logger.warning(
                "Presence probe failed for a batch of %d channel(s); treating them as present",
                len(batch_list),
            )
            with_data.update(ch.name for ch in batch_list)
        if on_advance is not None:
            on_advance(len(batch_list))

    return with_data


def _add_to_bucket(
    counts: dict[int, int],
    starts: list[int],
    point_ns: int,
    bucket: IntegralNanosecondsUTC,
    start: IntegralNanosecondsUTC,
    amount: int,
) -> None:
    index = (point_ns - int(start)) // int(bucket)
    if 0 <= index < len(starts):
        counts[starts[index]] += amount
