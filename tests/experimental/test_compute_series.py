from __future__ import annotations

import io
from unittest.mock import MagicMock

import pandas as pd
import polars as pl
import pytest
from nominal_api import scout_compute_api

from nominal.core.channel import Channel, ChannelDataType
from nominal.experimental.compute_as_code import compute_series
from nominal.experimental.compute_as_code._series import _to_conjure_series


@pytest.fixture
def client(mock_clients: MagicMock) -> MagicMock:
    """A mock NominalClient whose ``_clients`` is the shared mock_clients fixture."""
    client = MagicMock()
    client._clients = mock_clients
    return client


def _channel(mock_clients: MagicMock, name: str, data_source: str = "ds-1") -> Channel:
    return Channel(
        name=name,
        data_source=data_source,
        data_type=ChannelDataType.DOUBLE,
        unit=None,
        description=None,
        _clients=mock_clients,
    )


def _arrow_response(timestamps: list[int], values: list[float]) -> io.BytesIO:
    """Use the direct compute stream's fixed timestamp and value fields."""
    stream = io.BytesIO()
    pl.DataFrame({"timestamp": timestamps, "value": values}).write_ipc_stream(stream)
    stream.seek(0)
    return stream


# --- bridge: nominal.compute series -> scout_compute_api.Series ---


def test_bridge_numeric_series() -> None:
    """A nominal.compute NumericSeries bridges into the numeric arm of the Series union."""
    nc = pytest.importorskip("nominal.compute")
    series = _to_conjure_series(nc.NumericSeries.Reference("a") - nc.NumericSeries.Reference("m"))
    assert isinstance(series, scout_compute_api.Series)
    assert series.numeric is not None
    assert series.enum is None
    assert series.numeric.type == "subtract"


def test_bridge_categorical_series() -> None:
    """A nominal.compute CategoricalSeries bridges into the enum arm of the Series union."""
    nc = pytest.importorskip("nominal.compute")
    series = _to_conjure_series(nc.CategoricalSeries.Reference("c"))
    assert isinstance(series, scout_compute_api.Series)
    assert series.enum is not None
    assert series.numeric is None


# --- compute_series ---


def test_compute_series_builds_request_and_parses(client: MagicMock, mock_clients: MagicMock) -> None:
    """compute_series binds references to channels and names the returned Arrow values after the expression."""
    nc = pytest.importorskip("nominal.compute")
    expr = nc.NumericSeries.Reference("a") - nc.NumericSeries.Reference("m")
    inputs = {"a": _channel(mock_clients, "chan_a"), "m": _channel(mock_clients, "chan_m", data_source="ds-2")}
    mock_clients.dataexport.export_channel_data.return_value = _arrow_response([1, 1_000_000_002], [1.5, 2.5])

    result = compute_series(client, expr, inputs, name="rmse", enable_gzip=False)

    # parsed data
    assert list(result) == [1.5, 2.5]
    assert result.name == "rmse"
    assert result.index.name == "timestamp"
    assert result.index.asi8.tolist() == [1, 1_000_000_002]

    # request wiring
    auth, request = mock_clients.dataexport.export_channel_data.call_args[0]
    assert auth == "Bearer test-token"
    td = request.channels.time_domain
    assert request.format.arrow is not None
    assert [c.column_name for c in td.channels] == ["value"]
    node = td.channels[0].compute_node
    assert isinstance(node, scout_compute_api.Series)
    assert node.numeric is not None and node.numeric.type == "subtract"

    # references bound to the right channels
    variables = request.context.variables
    assert set(variables) == {"a", "m"}
    assert variables["a"].channel.data_source.channel.literal == "chan_a"
    assert variables["a"].channel.data_source.data_source_rid.literal == "ds-1"
    assert variables["m"].channel.data_source.channel.literal == "chan_m"
    assert variables["m"].channel.data_source.data_source_rid.literal == "ds-2"


def test_compute_series_binds_tags(client: MagicMock, mock_clients: MagicMock) -> None:
    """Tags narrow a reference to a tagged series; references omitted from tags bind with no tag filter."""
    nc = pytest.importorskip("nominal.compute")
    expr = nc.NumericSeries.Reference("a") - nc.NumericSeries.Reference("m")
    inputs = {"a": _channel(mock_clients, "chan_a"), "m": _channel(mock_clients, "chan_m")}
    mock_clients.dataexport.export_channel_data.return_value = _arrow_response([0], [1.0])

    compute_series(client, expr, inputs, tags_by_reference={"a": {"vehicle": "1", "run": "7"}}, enable_gzip=False)

    variables = mock_clients.dataexport.export_channel_data.call_args[0][1].context.variables
    tagged = variables["a"].channel.data_source.tags
    assert {k: v.literal for k, v in tagged.items()} == {"vehicle": "1", "run": "7"}
    assert variables["m"].channel.data_source.tags == {}


def test_compute_series_defaults_full_range(client: MagicMock, mock_clients: MagicMock) -> None:
    """With no start/end, compute_series requests the full supported time range."""
    nc = pytest.importorskip("nominal.compute")
    mock_clients.dataexport.export_channel_data.return_value = _arrow_response([0], [1.0])

    compute_series(client, nc.NumericSeries.Reference("a"), {"a": _channel(mock_clients, "chan_a")}, enable_gzip=False)

    _, request = mock_clients.dataexport.export_channel_data.call_args[0]
    assert request.start_time.seconds == 0
    assert request.end_time.seconds == 9223372036


def test_compute_series_mixed_precision_utc_index(client: MagicMock, mock_clients: MagicMock) -> None:
    """Whole and fractional seconds retain their original spacing on the UTC clock."""
    nc = pytest.importorskip("nominal.compute")
    mock_clients.dataexport.export_channel_data.return_value = _arrow_response(
        [0, 100_000_000, 1_000_000_000], [1.0, 2.0, 3.0]
    )

    result = compute_series(
        client, nc.NumericSeries.Reference("a"), {"a": _channel(mock_clients, "chan_a")}, enable_gzip=False
    )

    assert isinstance(result.index, pd.DatetimeIndex)
    assert str(result.index.tz) == "UTC"
    assert list(result.index[1:] - result.index[:-1]) == [
        pd.Timedelta(milliseconds=100),
        pd.Timedelta(milliseconds=900),
    ]


def test_compute_series_empty_utc_index(client: MagicMock, mock_clients: MagicMock) -> None:
    """A computed series with no samples still has a UTC index."""
    nc = pytest.importorskip("nominal.compute")
    mock_clients.dataexport.export_channel_data.return_value = io.BytesIO()

    result = compute_series(
        client, nc.NumericSeries.Reference("a"), {"a": _channel(mock_clients, "chan_a")}, enable_gzip=False
    )

    assert result.empty
    assert isinstance(result.index, pd.DatetimeIndex)
    assert str(result.index.tz) == "UTC"
