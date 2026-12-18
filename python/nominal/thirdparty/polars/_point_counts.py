"""Estimate how many samples channels hold, for optional export sizing.

Estimates come from compute's series summary, which returns either counted buckets or, for a
sparse series, the samples themselves. They are approximate: a burst shorter than a bucket is
averaged over that bucket.
"""

import bisect
import concurrent.futures
import functools
import logging
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import pairwise

from nominal._utils.iterator_tools import batched
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core.bounds import Bounds
from nominal.core.channel import Channel
from nominal.core.client import NominalClient
from nominal.protos.compute.v1 import categorical_results_pb2, compute_pb2, execution_results_pb2, numeric_results_pb2
from nominal.protos.types.time import time_pb2
from nominal.ts import _SecondsNanos

logger = logging.getLogger(__name__)

SAMPLE_BATCH_SIZE = 200
"""Channels summarized per compute request."""

_RATE_BUCKETS = 100
_BucketStatistics = numeric_results_pb2.NumericBucketStatistics | categorical_results_pb2.CategoricalBucketStatistics


def windows(bounds: Bounds, step: int) -> Iterator[Bounds]:
    """Split an inclusive interval without duplicating a sample at the next window's start."""
    for start in range(bounds.start, max(bounds.start + 1, bounds.end), step):
        end = bounds.end if start + step >= bounds.end else start + step - 1
        yield Bounds(start, end)


@dataclass(frozen=True)
class _SampleSpan:
    first: int
    last: int
    count: int

    def timestamp(self, index: int) -> int:
        """Interpolate a zero-based sample rank between the observed endpoints."""
        return self.first + (self.last - self.first) * index // max(1, self.count - 1)


@dataclass(frozen=True)
class PointEstimate:
    """Peak samples per second and the full-range count when available."""

    peak_rate: float
    total: int | None
    spans: tuple[_SampleSpan, ...] = ()

    def request_slices(self, window: Bounds, budget: int) -> Iterator[Bounds]:
        """Tile a window, starting a new slice at each estimated budget of samples."""
        if not self.spans:
            yield from windows(window, max(1, int(budget * 1e9 / self.peak_rate)))
            return
        start = window.start
        seen = 0
        first_sample = None
        for span in self.spans:
            if span.last < window.start or span.first > window.end:
                continue
            ranks = range(span.count)
            lo = bisect.bisect_left(ranks, window.start, key=span.timestamp) if window.start > span.first else 0
            hi = bisect.bisect_right(ranks, window.end, key=span.timestamp) if window.end < span.last else span.count
            if lo == hi:
                continue
            if first_sample is None:
                first_sample = span.timestamp(lo)
            offset = (-seen) % budget if seen else budget
            cuts = range(lo + offset, hi, budget)
            if span.first == span.last:
                cuts = cuts[:1]
            for rank in cuts:
                cut = span.timestamp(rank)
                if cut > max(start, first_sample):
                    yield Bounds(start, cut - 1)
                    start = cut
            seen += hi - lo
        yield Bounds(start, window.end)


def _bucket_spans(statistics: Sequence[_BucketStatistics], counts: Sequence[int]) -> tuple[_SampleSpan, ...]:
    """Only use bucket locations when all populated buckets have observed endpoints."""
    spans: list[_SampleSpan] = []
    for stats, count in zip(statistics, counts):
        if not count:
            continue
        if not stats.first.HasField("timestamp") or (count > 1 and not stats.last.HasField("timestamp")):
            return ()
        first = _SecondsNanos.from_proto(stats.first.timestamp).to_nanoseconds()
        last = (
            _SecondsNanos.from_proto(stats.last.timestamp).to_nanoseconds()
            if stats.last.HasField("timestamp")
            else first
        )
        if last < first or (spans and first < spans[-1].last):
            return ()
        spans.append(_SampleSpan(first, last, count))
    return tuple(spans)


def _bucket_estimate(
    statistics: Sequence[_BucketStatistics], counts: Sequence[int], span_ns: int, bucket_count: int, budget: int | None
) -> PointEstimate:
    """Estimate from per-bucket sample counts. The busiest bucket sets the peak rate."""
    total = sum(counts)
    rate = total * 1e9 / span_ns if span_ns else 0.0
    if len(counts) > 1 and span_ns:
        # The compute service uses a fixed time grid. The first bucket label can fall anywhere in the
        # requested range, so derive the width from the request instead of from the labels.
        width_ns = max(1, span_ns // bucket_count)
        rate = max(rate, max(counts) * 1e9 / width_ns)
    spans = _bucket_spans(statistics, counts) if budget is not None and total > budget else ()
    return PointEstimate(rate, total, spans)


def _sample_estimate(
    timestamps: Sequence[time_pb2.Timestamp], paged: bool, span_ns: int, budget: int | None
) -> PointEstimate | None:
    """Estimate from undecimated samples. The closest pair of distinct timestamps sets the peak rate.

    A paged response holds only the first samples, so its total is unknown.
    """
    if paged and not timestamps:
        return None
    nanos = [_SecondsNanos.from_proto(ts).to_nanoseconds() for ts in timestamps]
    shortest = min((b - a for a, b in pairwise(nanos) if b > a), default=0)
    rate = len(timestamps) * 1e9 / span_ns if span_ns else 0.0
    if shortest:
        rate = max(rate, 1e9 / shortest)
    spans = (
        tuple(_SampleSpan(t, t, 1) for t in nanos) if not paged and budget is not None and len(nanos) > budget else ()
    )
    return PointEstimate(rate, None if paged else len(timestamps), spans)


def _estimate_response(
    series: execution_results_pb2.ComputationResult, span_ns: int, bucket_count: int, budget: int | None = None
) -> PointEstimate | None:
    """Estimate one channel from its series summary, or return None when the summary has no usable count.

    Args:
        series: Summary of the channel over the requested range.
        span_ns: Length of the requested range in nanoseconds.
        bucket_count: Number of buckets requested, which sets the expected bucket width.
        budget: Retain the sample distribution when the full count exceeds this request budget.
    """
    if series.HasField("numeric_buckets"):
        statistics = [bucket.statistics for bucket in series.numeric_buckets.buckets]
        counted = all(stats.HasField("count") for stats in statistics)
        return (
            _bucket_estimate(statistics, [stats.count for stats in statistics], span_ns, bucket_count, budget)
            if counted
            else None
        )
    if series.HasField("categorical_buckets"):
        labels = [b.statistics for b in series.categorical_buckets.buckets]
        return _bucket_estimate(
            labels, [sum(b.count_by_category_index.values()) for b in labels], span_ns, bucket_count, budget
        )
    single: (
        execution_results_pb2.OptionalNumericSampleResult
        | execution_results_pb2.OptionalCategoricalSampleResult
        | execution_results_pb2.OptionalLogSampleResult
        | None
    )
    if series.HasField("numeric_sample"):
        single = series.numeric_sample
    elif series.HasField("categorical_sample"):
        single = series.categorical_sample
    elif series.HasField("log_sample"):
        single = series.log_sample
    else:
        single = None
    if single is not None:
        return _sample_estimate([single.sample.timestamp] if single.HasField("sample") else [], False, span_ns, budget)

    samples: (
        numeric_results_pb2.NumericSamples
        | categorical_results_pb2.CategoricalSamples
        | categorical_results_pb2.LogSamples
    )
    if series.HasField("numeric_samples"):
        samples = series.numeric_samples
    elif series.HasField("categorical_samples"):
        samples = series.categorical_samples
    elif series.HasField("log_samples"):
        samples = series.log_samples
    else:
        logger.warning("Unrecognized compute response type: %s", series.WhichOneof("kind"))
        return None
    return _sample_estimate([p.timestamp for p in samples.samples], bool(samples.next_page_token), span_ns, budget)


def _series_summaries(
    client: NominalClient,
    ranges: Sequence[tuple[Channel, Bounds]],
    tags: Mapping[str, str] | None,
) -> compute_pb2.BatchComputeWithUnitsResponse:
    """Evaluate the filtered series individually so a missing series does not mask its peers."""
    request = compute_pb2.BatchComputeWithUnitsRequest(
        inputs=[
            ch._series_summary_input(bounds.start, bounds.end, tags, buckets=_RATE_BUCKETS) for ch, bounds in ranges
        ]
    )
    with translate_grpc_errors():
        return client._clients.compute.BatchComputeWithUnits(request)


def resolve_derived_tags(
    client: NominalClient,
    candidates: Iterable[Channel],
    bounds: Bounds,
    tags: Mapping[str, str],
    point_budget: int | None,
) -> dict[tuple[str, str], PointEstimate | None]:
    """Keep possible matches for tags added by a derived definition, along with any usable sizes."""
    matches = {}
    for batch in batched(candidates, SAMPLE_BATCH_SIZE):
        response = _series_summaries(client, [(ch, bounds) for ch in batch], tags)
        for ch, result in zip(batch, response.results, strict=True):
            # One unresolved series rejects an entire compute export. Only omit confirmed misses.
            if result.outcome.failure.error_type in (
                "LogicalSeries:UnableToResolve",
                "Compute:SelectSeriesResolvedNoChannels",
            ):
                continue
            size = None
            if result.outcome.HasField("success"):
                size = _estimate_response(result.outcome.success, bounds.duration, _RATE_BUCKETS, point_budget)
            matches[ch.data_source, ch.name] = size
    return matches


def sample_sizes(
    client: NominalClient,
    ranges: Sequence[tuple[Channel, Bounds]],
    tags: Mapping[str, str] | None,
    point_budget: int | None = None,
) -> dict[tuple[str, str], PointEstimate]:
    """Sample channel rates and retain complete totals when the response includes them."""
    try:
        response = _series_summaries(client, ranges, tags)
    except Exception:
        logger.warning("Could not sample %d channels for export sizing", len(ranges), exc_info=True)
        return {}

    sizes = {}
    for (channel, bounds), result in zip(ranges, response.results):
        if not result.outcome.HasField("success"):
            logger.warning("No point count for channel %r: %s", channel.name, result.outcome.failure)
            continue
        size = _estimate_response(result.outcome.success, bounds.duration, _RATE_BUCKETS, point_budget)
        if size is not None:
            sizes[channel.data_source, channel.name] = size
    return sizes


def estimate_export_sizes(
    client: NominalClient,
    channels: Sequence[Channel],
    bounds: Bounds,
    tags: Mapping[str, str] | None,
    num_workers: int,
    point_budget: int | None,
    known_sizes: Mapping[tuple[str, str], PointEstimate | None],
) -> dict[tuple[str, str], PointEstimate]:
    """Estimate every channel's peak rate, leaving out channels confirmed to have no samples.

    A channel whose estimate failed is assumed to be as fast as the fastest known channel, which
    keeps windows conservatively small.

    Raises:
        RuntimeError: If an estimate failed and ``point_budget`` is set, or no channel has a known rate.
    """
    # The service allows 500 channel computations in flight. Two batches of 200 leave headroom.
    sample = functools.partial(sample_sizes, client, tags=tags, point_budget=point_budget)
    # A failed tag summary is still a completed lookup. Only sample channels we have not checked.
    sizes = {key: size for key, size in known_sizes.items() if size is not None}
    remaining = ((ch, bounds) for ch in channels if (ch.data_source, ch.name) not in known_sizes)
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(num_workers, 2)) as pool:
        for batch in pool.map(sample, batched(remaining, SAMPLE_BATCH_SIZE)):
            sizes.update(batch)

    positive = {key: size for key, size in sizes.items() if size.peak_rate}
    unknown = [(ch.data_source, ch.name) for ch in channels if (ch.data_source, ch.name) not in sizes]
    if unknown:
        if point_budget is not None or not positive:
            raise RuntimeError(
                f"Could not size export jobs for {len(unknown)} channels. "
                "Specify batch_duration and omit points_per_request to export without rate estimates."
            )
        fallback = PointEstimate(max(size.peak_rate for size in positive.values()), None)
        positive.update(dict.fromkeys(unknown, fallback))
    return positive


def refine_bursts(
    client: NominalClient,
    channels: Iterable[Channel],
    sizes: dict[tuple[str, str], PointEstimate],
    tags: Mapping[str, str],
    bounds: Bounds,
    window_ns: int,
    budget: int,
) -> None:
    """Refine oversized bursts in place, preserving the peak rates used for packing."""
    ranges = []
    for ch in channels:
        size = sizes.get((ch.data_source, ch.name))
        if size is None or len(size.spans) != 1 or size.peak_rate * window_ns / 1e9 <= budget:
            continue
        span = size.spans[0]
        if 0 < span.last - span.first <= bounds.duration // _RATE_BUCKETS:
            ranges.append((ch, Bounds(span.first, span.last)))
    for batch in batched(ranges, SAMPLE_BATCH_SIZE):
        for key, refined in sample_sizes(client, batch, tags, point_budget=budget).items():
            if refined.spans and refined.total == sizes[key].total:
                sizes[key] = replace(sizes[key], spans=refined.spans)
