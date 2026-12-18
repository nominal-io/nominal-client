from __future__ import annotations

import io
from unittest.mock import MagicMock

import pandas as pd
import polars as pl
import pytest

from nominal.thirdparty.pandas import channel_to_series


@pytest.fixture
def temperature_export(mock_clients, make_series_count_response, make_enriched_dataset):
    """Serve a stored temperature channel through the SQL catalog, count and Arrow queries."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([1])
    mock_clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset("ds-1")]
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"

    def serve(times, values):
        data = io.BytesIO()
        pl.DataFrame(
            {"ts": times, "channel": [0] * len(times), "value": values}, schema_overrides={"ts": pl.Datetime("ns")}
        ).write_ipc_stream(data)
        kind = "INT64" if isinstance(values[0], int) else "DOUBLE"
        mock_clients.sql.Query.side_effect = [
            [MagicMock(payload=f'{{"channel":"temperature","kinds":["{kind}"],"tag_sets":1}}'.encode())],
            [MagicMock(payload=f'{{"n":{len(times)}}}'.encode())],
            [MagicMock(payload=data.getvalue())],
        ]

    return serve


def test_channel_to_series_deprecates_explicit_gzip(make_channel, mock_clients, make_series_count_response) -> None:
    """Passing the old default explicitly warns even when no data needs downloading."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([0])
    with pytest.warns(UserWarning, match="enable_gzip.*deprecated") as caught:
        result = channel_to_series(make_channel("temperature"), enable_gzip=True)
    assert len(caught) == 1
    assert caught[0].filename == __file__
    assert result.empty


def test_channel_to_series_mixed_precision_utc_index(make_channel, temperature_export) -> None:
    """Whole and fractional second timestamps retain the correct spacing on a UTC index."""
    start = pd.Timestamp("2026-02-03T15:00:00Z").value
    temperature_export([start, start + 100_000_000, start + 1_000_000_000], [1.0, 2.0, 3.0])

    s = channel_to_series(make_channel("temperature"))

    assert s.index.name == "timestamp"
    assert isinstance(s.index, pd.DatetimeIndex)
    assert str(s.index.tz) == "UTC"
    assert list(s.index[1:] - s.index[:-1]) == [pd.Timedelta(milliseconds=100), pd.Timedelta(milliseconds=900)]


def test_channel_to_series_empty_utc_index(make_channel, mock_clients: MagicMock, make_series_count_response) -> None:
    """An empty export keeps the same UTC index as a populated series."""
    mock_clients.grpc_datasource.BatchGetSeriesCounts.return_value = make_series_count_response([0])

    result = channel_to_series(make_channel("temperature"))

    assert result.empty
    assert isinstance(result.index, pd.DatetimeIndex)
    assert str(result.index.tz) == "UTC"


def test_channel_to_series_keeps_relative_index_numeric(make_channel, temperature_export) -> None:
    """With relative_to, exported offsets stay numeric rather than being parsed as datetimes."""
    temperature_export([0, 100, 1_000_000_000], [1.0, 2.0, 3.0])

    s = channel_to_series(make_channel("temperature"), relative_to=0)

    assert s.index.name == "timestamp"
    assert list(s.index) == [0, 100, 1_000_000_000]
    assert pd.api.types.is_integer_dtype(s.index)


def test_channel_to_series_keeps_repeated_samples_and_exact_counters(make_channel, temperature_export) -> None:
    """One channel needs no pivot, so repeated timestamps and stored integers can survive together."""
    counters = [2**60 + 1, 2**60 + 3]
    temperature_export([42, 42], counters)
    result = channel_to_series(make_channel("temperature"))
    assert result.index.asi8.tolist() == [42, 42]
    assert result.tolist() == counters
