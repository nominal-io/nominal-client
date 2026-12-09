"""Round-trip timestamp formats through ingestion and check nanosecond bounds on the file and dataset."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from io import BytesIO

import pytest

from nominal.core import NominalClient
from nominal.core.dataset import Dataset
from nominal.core.dataset_file import DatasetFile
from nominal.ts import Custom, Relative, _AnyTimestampType, _SecondsNanos
from tests.e2e import POLL_INTERVAL, create_legacy_dataset

_READINGS = (
    (20, datetime.fromisoformat("2024-09-30T16:37:36.891349+00:00")),
    (21, datetime.fromisoformat("2024-09-30T16:37:36.990262+00:00")),
    (22, datetime.fromisoformat("2024-09-30T16:37:37.089310+00:00")),
    (19, datetime.fromisoformat("2024-09-30T16:37:37.190015+00:00")),
    (23, datetime.fromisoformat("2024-09-30T16:37:37.289585+00:00")),
    (22, datetime.fromisoformat("2024-09-30T16:37:37.388941+00:00")),
    (28, datetime.fromisoformat("2024-09-30T16:37:37.491115+00:00")),
    (24, datetime.fromisoformat("2024-09-30T16:37:37.590826+00:00")),
)
_START = _READINGS[0][1]
_END = _READINGS[-1][1]
_NS_PER_US = 1_000
_NS_PER_MS = 1_000_000


def _ns(timestamp: datetime) -> int:
    return _SecondsNanos.from_datetime(timestamp).to_nanoseconds()


def _ctime_with_micros(timestamp: datetime) -> str:
    base = timestamp.ctime()
    return f"{base[:-5]}.{timestamp.microsecond:06d}{base[-5:]}"


@dataclass(frozen=True)
class _TimestampCase:
    timestamp_type: _AnyTimestampType
    encode: Callable[[datetime], str]
    tolerance_ns: int = 0
    start: datetime = _START
    end: datetime = _END


_CASES = {
    "iso_8601": _TimestampCase("iso_8601", datetime.isoformat),
    # Float64 epoch inputs can drift by a few hundred nanoseconds at 2024 timestamps.
    "epoch_days": _TimestampCase("epoch_days", lambda t: str(t.timestamp() / 86_400), _NS_PER_US),
    "epoch_hours": _TimestampCase("epoch_hours", lambda t: str(t.timestamp() / 3_600), _NS_PER_US),
    "epoch_minutes": _TimestampCase("epoch_minutes", lambda t: str(t.timestamp() / 60), _NS_PER_US),
    "epoch_seconds": _TimestampCase("epoch_seconds", lambda t: str(t.timestamp()), _NS_PER_US),
    # Ingest truncates fractional milliseconds. Integer microseconds round-trip exactly.
    "epoch_milliseconds": _TimestampCase("epoch_milliseconds", lambda t: str(t.timestamp() * 1000), _NS_PER_MS),
    "epoch_microseconds": _TimestampCase("epoch_microseconds", lambda t: str(_ns(t) // _NS_PER_US)),
    # The server quantizes even integer nanoseconds to a float64 grid.
    "epoch_nanoseconds": _TimestampCase("epoch_nanoseconds", lambda t: str(_ns(t)), _NS_PER_US),
    "custom_ctime": _TimestampCase(Custom("EEE MMM dd HH:mm:ss.SSSSSS yyyy"), _ctime_with_micros),
    "custom_irig": _TimestampCase(
        Custom("DDD:HH:mm:ss.SSSSSS", default_year=2024), lambda t: t.strftime("%j:%H:%M:%S.%f")
    ),
    # Give the first sample a nonzero offset so ignoring the relative origin fails the test.
    "relative_microseconds": _TimestampCase(
        Relative(unit="microseconds", start=_START),
        lambda t: str(1_000_000 + (t - _START) // timedelta(microseconds=1)),
        start=_START + timedelta(seconds=1),
        end=_END + timedelta(seconds=1),
    ),
    "custom_day_of_year": _TimestampCase(
        Custom("HH:mm:ss.SSSSSS", default_year=2024, default_day_of_year=1),
        lambda t: t.strftime("%H:%M:%S.%f"),
        start=_START.replace(month=1, day=1),
        end=_END.replace(month=1, day=1),
    ),
}


@pytest.fixture(scope="module")
def timestamp_uploads(client: NominalClient, request: pytest.FixtureRequest) -> dict[str, tuple[Dataset, DatasetFile]]:
    """Start the independent ingests together so each format can be checked as a separate test."""
    uploads = {}
    # A focused run should only create datasets for the selected formats.
    for item in request.session.items:
        if not isinstance(item, pytest.Function) or item.function is not test_bounds_round_trip:
            continue
        name = item.callspec.params["name"]
        case = _CASES[name]
        dataset = create_legacy_dataset(client, f"dataset-{name}", description=f"timestamp test {name}")
        request.addfinalizer(dataset.archive)
        rows = [f"{temp},{case.encode(timestamp)}" for temp, timestamp in _READINGS]
        data = ("temperature,timestamp\n" + "\n".join(rows)).encode()
        file = dataset.add_from_io(BytesIO(data), "timestamp", case.timestamp_type)
        uploads[name] = dataset, file
    return uploads


@pytest.mark.parametrize("name", _CASES)
def test_bounds_round_trip(name: str, timestamp_uploads: dict[str, tuple[Dataset, DatasetFile]]) -> None:
    """The file and its parent dataset report the expected bounds at the format's precision."""
    case = _CASES[name]
    dataset, file = timestamp_uploads[name]
    file.poll_until_ingestion_completed(interval=POLL_INTERVAL)
    dataset.refresh()
    assert dataset.name == f"dataset-{name}"
    assert dataset.description == f"timestamp test {name}"
    for bounds in (file.bounds, dataset.bounds):
        assert bounds is not None
        assert bounds.start == pytest.approx(_ns(case.start), abs=case.tolerance_ns, rel=0)
        assert bounds.end == pytest.approx(_ns(case.end), abs=case.tolerance_ns, rel=0)
