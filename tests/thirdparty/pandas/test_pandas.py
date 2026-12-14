from __future__ import annotations

import io
from unittest.mock import MagicMock

import pandas as pd

from nominal.thirdparty.pandas import channel_to_series


def test_channel_to_series_parses_mixed_precision_iso_index(make_channel, mock_clients: MagicMock) -> None:
    """ISO timestamps with varying fractional-second precision all parse into a UTC datetime index."""
    mock_clients.dataexport.export_channel_data.return_value = io.BytesIO(
        b"timestamp,temperature\n2026-02-03T15:00:00.000Z,1.0\n2026-02-03T15:00:00.1Z,2.0\n2026-02-03T15:00:01Z,3.0\n"
    )

    s = channel_to_series(make_channel("temperature"), enable_gzip=False)

    assert s.index.name == "timestamp"
    assert isinstance(s.index, pd.DatetimeIndex)
    assert str(s.index.tz) == "UTC"
    assert list(s.index[1:] - s.index[:-1]) == [pd.Timedelta(milliseconds=100), pd.Timedelta(milliseconds=900)]


def test_channel_to_series_empty_utc_index(make_channel, mock_clients: MagicMock) -> None:
    """An export with only a header keeps the same UTC index as a populated series."""
    mock_clients.dataexport.export_channel_data.return_value = io.BytesIO(b"timestamp,temperature\n")

    result = channel_to_series(make_channel("temperature"), enable_gzip=False)

    assert result.empty
    assert isinstance(result.index, pd.DatetimeIndex)
    assert str(result.index.tz) == "UTC"


def test_channel_to_series_keeps_relative_index_numeric(make_channel, mock_clients: MagicMock) -> None:
    """With relative_to, exported offsets stay numeric rather than being parsed as datetimes."""
    mock_clients.dataexport.export_channel_data.return_value = io.BytesIO(
        b"timestamp,temperature\n0,1.0\n100,2.0\n1000000000,3.0\n"
    )

    s = channel_to_series(make_channel("temperature"), relative_to=0, enable_gzip=False)

    assert s.index.name == "timestamp"
    assert list(s.index) == [0, 100, 1_000_000_000]
    assert pd.api.types.is_integer_dtype(s.index)
