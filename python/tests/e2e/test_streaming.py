"""Round-trip points through the Python SDK's Rust writer and the export service."""

from __future__ import annotations

from collections.abc import Callable
from time import monotonic, sleep
from uuid import uuid4

import pandas as pd
from conjure_python_client import ConjureHTTPError

from nominal.core import NominalClient
from nominal.core.dataset import Dataset
from nominal.thirdparty.pandas import channel_to_series

_EXPORT_TIMEOUT_SECONDS = 300
_NO_DATA_YET = "One or more export datasets have no ingested data yet"
_Points = dict[tuple[str, str | None], list[tuple[int, float | str]]]


def _read_streamed_points(dataset: Dataset, expected: _Points) -> _Points:
    """Read each (channel, motor) series that is available so far."""
    channels = {channel.name: channel for channel in dataset.search_channels()}
    actual: _Points = {}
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
    return actual


def _assert_streamed_points(dataset: Dataset, expected: _Points) -> None:
    """Wait for two consecutive complete exports after closing the writer."""
    deadline = monotonic() + _EXPORT_TIMEOUT_SECONDS
    delay = 2
    matched_once = False
    while True:
        actual = _read_streamed_points(dataset, expected)
        matches = actual == expected
        if matches and matched_once:
            return
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise AssertionError(
                f"Streaming exports for {dataset.rid} did not settle within {_EXPORT_TIMEOUT_SECONDS}s. "
                f"Expected: {expected}\nLast read: {actual}"
            )
        matched_once = matches
        sleep(min(2 if matches else delay, remaining))
        delay = min(delay * 2, 10)


def test_streamed_points_round_trip(client: NominalClient, archive: Callable[[Dataset], None]) -> None:
    """Scalar and batch writes preserve timestamps, values, and distinct motor tags after close."""
    dataset = client.create_dataset(f"stream-e2e-{uuid4().hex}")
    archive(dataset)
    start = 1_735_689_600_000_000_000
    end = start + 100_000_000
    with dataset.get_write_stream(implementation="rust") as stream:
        stream.enqueue_batch("temperature", [start, end], [20.0, 21.5])
        stream.enqueue("state", start, "idle")
        stream.enqueue("state", end, "running")
        stream.enqueue_batch("rpm", [start, end], [1000.0, 1100.0], tags={"motor": "A"})
        stream.enqueue_batch("rpm", [start, end], [2000.0, 2100.0], tags={"motor": "B"})

    _assert_streamed_points(
        dataset,
        {
            ("temperature", None): [(start, 20.0), (end, 21.5)],
            ("state", None): [(start, "idle"), (end, "running")],
            ("rpm", "A"): [(start, 1000.0), (end, 1100.0)],
            ("rpm", "B"): [(start, 2000.0), (end, 2100.0)],
        },
    )
