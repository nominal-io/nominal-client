"""Round-trip points through the Python SDK's Rust writer and the export service."""

from __future__ import annotations

from collections.abc import Callable
from time import monotonic, sleep
from uuid import uuid4

import pandas as pd
import pytest
from conjure_python_client import ConjureHTTPError

from nominal.core import NominalClient
from nominal.core.dataset import Dataset
from nominal.thirdparty.pandas import channel_to_series

_EXPORT_TIMEOUT_SECONDS = 300
_NO_DATA_YET = "One or more export datasets have no ingested data yet"
_START_NS = 1_735_689_600_000_000_000
_END_NS = _START_NS + 100_000_000


@pytest.fixture
def stream_dataset(client: NominalClient, archive: Callable[[Dataset], None]) -> Dataset:
    """Give each writer an empty dataset that is archived even on timeout."""
    dataset = client.create_dataset(f"stream-e2e-{uuid4().hex}")
    archive(dataset)
    return dataset


def _assert_streamed_points(
    dataset: Dataset, expected: dict[tuple[str, str | None], list[tuple[int, float | str]]]
) -> None:
    """Wait for two complete exports of every (channel, motor) series after closing the writer."""
    deadline = monotonic() + _EXPORT_TIMEOUT_SECONDS
    delay = 2
    matched_once = False
    while True:
        # Channel metadata and exported points can become visible at different times.
        channels = {channel.name: channel for channel in dataset.search_channels()}
        actual = {}
        for name, motor in expected:
            if name not in channels or channels[name].data_type is None:
                continue
            tags = {"motor": motor} if motor is not None else None
            try:
                series = channel_to_series(channels[name], tags=tags)
            except pd.errors.EmptyDataError:
                continue
            except ConjureHTTPError as exc:
                # A new dataset can have channels before its first export is available.
                if exc.response.status_code != 400 or exc.parameters.get("message") != _NO_DATA_YET:
                    raise
                break
            timestamps = [ts.value for ts in pd.DatetimeIndex(series.index)]
            actual[name, motor] = list(zip(timestamps, series.tolist(), strict=True))

        matches = actual == expected
        if matches and matched_once:
            return
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise AssertionError(
                f"Streaming exports for {dataset.rid} did not settle within {_EXPORT_TIMEOUT_SECONDS}s. "
                f"Visible channels: {sorted(channels)}\nExpected: {expected}\nLast read: {actual}"
            )
        matched_once = matches
        sleep(min(delay, remaining))
        delay = min(delay * 2, 10)


def test_streamed_points_round_trip(stream_dataset: Dataset) -> None:
    """Scalar and batch writes preserve timestamps and values across numeric and string channels."""
    start, end = _START_NS, _END_NS
    with stream_dataset.get_write_stream(implementation="rust") as stream:
        stream.enqueue_batch("temperature", [start, end], [20.0, 21.5])
        stream.enqueue("state", start, "idle")
        stream.enqueue("state", end, "running")

    _assert_streamed_points(
        stream_dataset,
        {
            ("temperature", None): [(start, 20.0), (end, 21.5)],
            ("state", None): [(start, "idle"), (end, "running")],
        },
    )


def test_streamed_series_preserve_tags(stream_dataset: Dataset) -> None:
    """Overlapping timestamps on the same channel stay separate for each motor."""
    start, end = _START_NS, _END_NS
    with stream_dataset.get_write_stream(implementation="rust") as stream:
        stream.enqueue_batch("temperature", [start, end], [20.0, 21.0], tags={"motor": "A"})
        stream.enqueue_batch("temperature", [start, end], [40.0, 41.0], tags={"motor": "B"})

    _assert_streamed_points(
        stream_dataset,
        {
            ("temperature", "A"): [(start, 20.0), (end, 21.0)],
            ("temperature", "B"): [(start, 40.0), (end, 41.0)],
        },
    )
