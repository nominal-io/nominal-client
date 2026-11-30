"""Estimate how many samples channels hold, for optional export sizing.

Estimates come from compute's series summary, which returns either counted buckets or, for a
sparse series, the samples themselves. They are approximate: a burst shorter than a bucket is
averaged over that bucket.
"""

import concurrent.futures
import functools
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from itertools import pairwise

from nominal._utils.iterator_tools import batched
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core.bounds import Bounds
from nominal.core.channel import Channel
from nominal.core.client import NominalClient
from nominal.protos.compute.v1 import compute_pb2, execution_results_pb2
from nominal.protos.types.time import time_pb2
from nominal.ts import _SecondsNanos

logger = logging.getLogger(__name__)

SAMPLE_BATCH_SIZE = 200
"""Channels summarized per compute request."""

_RATE_BUCKETS = 100


@dataclass(frozen=True)
class PointEstimate:
    """Peak samples per second and the full-range count when available."""

    peak_rate: float
    total: int | None


def _bucket_estimate(counts: Sequence[int], span_ns: int, bucket_count: int) -> PointEstimate:
    """Estimate from per-bucket sample counts. The busiest bucket sets the peak rate."""
    total = sum(counts)
    rate = total * 1e9 / span_ns if span_ns else 0.0
    if len(counts) > 1 and span_ns:
        # The compute service uses a fixed time grid. The first bucket label can fall anywhere in the
        # requested range, so derive the width from the request instead of from the labels.
        width_ns = max(1, span_ns // bucket_count)
        rate = max(rate, max(counts) * 1e9 / width_ns)
    return PointEstimate(rate, total)


def _sample_estimate(timestamps: Sequence[time_pb2.Timestamp], paged: bool, span_ns: int) -> PointEstimate | None:
    """Estimate from undecimated samples. The closest pair of distinct timestamps sets the peak rate.

    A paged response holds only the first samples, so its total is unknown.
    """
    if paged and not timestamps:
        return None
    nanos = (_SecondsNanos.from_proto(ts).to_nanoseconds() for ts in timestamps)
    shortest = min((b - a for a, b in pairwise(nanos) if b > a), default=0)
    rate = len(timestamps) * 1e9 / span_ns if span_ns else 0.0
    if shortest:
        rate = max(rate, 1e9 / shortest)
    return PointEstimate(rate, None if paged else len(timestamps))


def _estimate_response(
    series: execution_results_pb2.ComputationResult, span_ns: int, bucket_count: int
) -> PointEstimate | None:
    """Estimate one channel from its series summary, or return None when the summary has no usable count.

    Args:
        series: Summary of the channel over the requested range.
        span_ns: Length of the requested range in nanoseconds.
        bucket_count: Number of buckets requested, which sets the expected bucket width.
    """
    if series.HasField("numeric_buckets"):
        statistics = [bucket.statistics for bucket in series.numeric_buckets.buckets]
        counted = all(stats.HasField("count") for stats in statistics)
        return _bucket_estimate([stats.count for stats in statistics], span_ns, bucket_count) if counted else None
    if series.HasField("categorical_buckets"):
        counts = [sum(b.statistics.count_by_category_index.values()) for b in series.categorical_buckets.buckets]
        return _bucket_estimate(counts, span_ns, bucket_count)
    if series.HasField("numeric_samples"):
        samples = series.numeric_samples
        return _sample_estimate([p.timestamp for p in samples.samples], bool(samples.next_page_token), span_ns)
    if series.HasField("categorical_samples"):
        labels = series.categorical_samples
        return _sample_estimate([p.timestamp for p in labels.samples], bool(labels.next_page_token), span_ns)
    if series.HasField("numeric_sample") or series.HasField("categorical_sample"):
        single = series.numeric_sample if series.HasField("numeric_sample") else series.categorical_sample
        return _sample_estimate([single.sample.timestamp] if single.HasField("sample") else [], False, span_ns)
    logger.warning("Unrecognized compute response type: %s", series.WhichOneof("kind"))
    return None


def sample_sizes(
    client: NominalClient,
    channels: Sequence[Channel],
    bounds: Bounds,
    tags: Mapping[str, str] | None,
    bucket_count: int,
) -> dict[tuple[str, str], PointEstimate]:
    """Sample channel rates and retain complete totals when the response includes them."""
    request = compute_pb2.BatchComputeWithUnitsRequest(
        inputs=[ch._series_summary_input(bounds.start, bounds.end, tags, buckets=bucket_count) for ch in channels]
    )
    try:
        with translate_grpc_errors():
            response = client._clients.compute.BatchComputeWithUnits(request)
    except Exception:
        logger.warning("Could not sample %d channels for export sizing", len(channels), exc_info=True)
        return {}

    sizes = {}
    for channel, result in zip(channels, response.results):
        if not result.outcome.HasField("success"):
            logger.warning("No point count for channel %r: %s", channel.name, result.outcome.failure)
            continue
        size = _estimate_response(result.outcome.success, bounds.duration, bucket_count)
        if size is not None:
            sizes[channel.data_source, channel.name] = size
    return sizes


def estimate_export_sizes(
    client: NominalClient,
    channels: Sequence[Channel],
    bounds: Bounds,
    tags: Mapping[str, str] | None,
    num_workers: int,
    require_all: bool,
) -> dict[tuple[str, str], PointEstimate]:
    """Estimate every channel's peak rate, leaving out channels confirmed to have no samples.

    A channel whose estimate failed is assumed to be as fast as the fastest known channel, which
    keeps windows conservatively small.

    Raises:
        RuntimeError: If an estimate failed and ``require_all`` is set, or no channel has a known rate.
    """
    # The service allows 500 channel computations in flight. Two batches of 200 leave headroom.
    sample = functools.partial(
        sample_sizes,
        client,
        bounds=bounds,
        tags=tags,
        bucket_count=_RATE_BUCKETS,
    )
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(num_workers, 2)) as pool:
        sizes = {
            key: size for batch in pool.map(sample, batched(channels, SAMPLE_BATCH_SIZE)) for key, size in batch.items()
        }

    positive = {key: size for key, size in sizes.items() if size.peak_rate}
    unknown = [(ch.data_source, ch.name) for ch in channels if (ch.data_source, ch.name) not in sizes]
    if unknown:
        if require_all or not positive:
            raise RuntimeError(
                f"Could not size export jobs for {len(unknown)} channels. "
                "Specify batch_duration and omit points_per_request to export without rate estimates."
            )
        fallback = PointEstimate(max(size.peak_rate for size in positive.values()), None)
        positive.update(dict.fromkeys(unknown, fallback))
    return positive
