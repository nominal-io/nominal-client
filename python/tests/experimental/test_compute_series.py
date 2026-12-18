from __future__ import annotations

import io
from collections.abc import Sequence
from unittest.mock import MagicMock

import pandas as pd
import polars as pl
import pytest
import requests
from conjure_python_client import ConjureHTTPError
from nominal_api import api

from nominal.core import NominalClient
from nominal.core.channel import ChannelDataType

nc = pytest.importorskip("nominal.compute")

from nominal.experimental.compute_as_code import compute_series  # noqa: E402


@pytest.fixture
def client(mock_clients: MagicMock) -> NominalClient:
    """Use the real client with a mocked export service."""
    return NominalClient(mock_clients)


@pytest.fixture
def export(mock_clients: MagicMock) -> MagicMock:
    """The only service call used by compute_series."""
    return mock_clients.dataexport.export_channel_data


def _arrow_response(timestamps: list[int], values: Sequence[float] | Sequence[str]) -> io.BytesIO:
    """Use the direct compute stream's fixed timestamp and value fields."""
    stream = pl.DataFrame({"timestamp": timestamps, "value": values}).write_ipc_stream(None)
    stream.seek(0)
    return stream


def _invalid_argument(message: str | None) -> ConjureHTTPError:
    """The service uses the same error name for unsupported Arrow and unrelated bad requests."""
    response = MagicMock(status_code=400)
    if message is None:
        response.json.side_effect = ValueError("Not JSON")
        response.text = "Bad Request"
    else:
        response.json.return_value = {"errorName": "Default:InvalidArgument", "parameters": {"message": message}}
    return ConjureHTTPError(requests.HTTPError(response=response))


def test_compute_series_retries_unsupported_expression_as_csv(client, export, make_channel) -> None:
    """A stability filter uses general compute with the original bindings and nanosecond clock."""
    a = nc.NumericSeries.Reference("a")
    expr = a.filter_within(a.stability_ranges_absolute(5.0, nc.Duration.Milliseconds(10)))
    export.side_effect = [
        _invalid_argument("Exporting Arrow is not supported for this query"),
        io.BytesIO(b"timestamp,value\n1700000000000000001,1.25\n"),
    ]

    result = compute_series(
        client, expr, {"a": make_channel("speed")}, start=0, tags_by_reference={"a": {"unit": "A"}}, name="stable"
    )

    arrow, csv = [call.args[1] for call in export.call_args_list]
    assert arrow.format.arrow is not None and csv.format.csv is not None
    assert (csv.start_time, csv.end_time) == (arrow.start_time, arrow.end_time)
    assert csv.context == arrow.context
    assert csv.channels == arrow.channels
    assert csv.channels.time_domain.output_timestamp_format.relative.time_unit == api.TimeUnit.NANOSECONDS
    assert result.name == "stable"
    assert result.index.asi8.tolist() == [1700000000000000001]
    assert result.tolist() == [1.25]


@pytest.mark.parametrize("message", ["Invalid time range", None], ids=["unrelated", "non-json"])
def test_compute_series_does_not_retry_other_invalid_requests(client, export, make_channel, message) -> None:
    """An invalid request must surface its original error without a second export."""
    error = _invalid_argument(message)
    export.side_effect = error

    with pytest.raises(ConjureHTTPError) as caught:
        compute_series(client, nc.NumericSeries.Reference("a"), {"a": make_channel("speed")})
    assert caught.value is error
    export.assert_called_once()


def test_compute_series_deprecates_explicit_gzip(client, export, make_channel) -> None:
    """The ignored gzip flag warns at the caller and still requests an Arrow stream."""
    export.return_value = io.BytesIO()
    inputs = {"a": make_channel("chan_a")}
    with pytest.warns(UserWarning, match="enable_gzip.*deprecated") as caught:
        result = compute_series(client, nc.NumericSeries.Reference("a"), inputs, enable_gzip=False)
    assert len(caught) == 1
    assert caught[0].filename == __file__
    assert result.empty
    assert export.call_args.args[1].format.arrow is not None


def test_numeric_series(client, export, make_channel) -> None:
    """Subtraction binds both references, preserves nanoseconds and returns a writable Series."""
    expr = nc.NumericSeries.Reference("a") - nc.NumericSeries.Reference("m")
    inputs = {"a": make_channel("chan_a"), "m": make_channel("chan_m", data_source="ds-2")}
    export.return_value = _arrow_response([1, 1_000_000_002], [1.5, 2.5])

    result = compute_series(client, expr, inputs, name="error", tags_by_reference={"a": {"vehicle": "1", "run": "7"}})

    expected = pd.Series(
        [1.5, 2.5],
        name="error",
        index=pd.DatetimeIndex([1, 1_000_000_002], dtype="datetime64[ns, UTC]", name="timestamp"),
    )
    pd.testing.assert_series_equal(result, expected)
    # A Series backed by a read-only Arrow buffer rejects edits on pandas 2.
    result.iloc[0] = 0.0
    assert result.iloc[0] == 0.0

    export.assert_called_once()
    auth, request = export.call_args.args
    assert auth == "Bearer test-token"
    assert request.format.arrow is not None
    (column,) = request.channels.time_domain.channels
    assert column.column_name == "value"
    assert column.compute_node.numeric.type == "subtract"
    a = request.context.variables["a"].channel.data_source
    m = request.context.variables["m"].channel.data_source
    assert (a.channel.literal, a.data_source_rid.literal) == ("chan_a", "ds-1")
    assert (m.channel.literal, m.data_source_rid.literal) == ("chan_m", "ds-2")
    assert {key: value.literal for key, value in a.tags.items()} == {"vehicle": "1", "run": "7"}
    assert m.tags == {}


def test_integer_series_preserves_adjacent_counters(client, export, make_channel) -> None:
    """Two adjacent integers above the exact range of float64 remain distinct."""
    values = [2**53, 2**53 + 1]
    export.return_value = _arrow_response([0, 1], values)
    result = compute_series(client, nc.NumericSeries.Reference("a"), {"a": make_channel("counter")})
    assert result.dtype == "int64"
    assert result.tolist() == values


@pytest.mark.parametrize("fallback", [False, True], ids=["arrow", "csv"])
def test_categorical_series_preserves_labels(client, export, make_channel, fallback) -> None:
    """Both formats preserve labels that look numeric, missing or empty."""
    labels = ["001", "NA", ""]
    if fallback:
        export.side_effect = [
            _invalid_argument("Only Nominal series can be exported in Arrow format"),
            io.BytesIO(b'timestamp,value\n0,001\n100000000,NA\n1000000000,""\n'),
        ]
    else:
        export.return_value = _arrow_response([0, 100_000_000, 1_000_000_000], labels)

    channel = make_channel("mode", ChannelDataType.STRING)
    result = compute_series(client, nc.CategoricalSeries.Reference("a"), {"a": channel})

    assert export.call_args.args[1].channels.time_domain.channels[0].compute_node.enum is not None
    assert result.tolist() == labels
    assert result.index.asi8.tolist() == [0, 100_000_000, 1_000_000_000]


def test_empty_series_full_range(client, export, make_channel) -> None:
    """The default range spans all supported times and an empty response keeps the named UTC index."""
    export.return_value = io.BytesIO()
    result = compute_series(client, nc.NumericSeries.Reference("a"), {"a": make_channel("speed")})
    request = export.call_args.args[1]
    assert request.start_time.seconds == 0
    assert request.end_time.seconds == 9223372036
    assert result.name == "value"
    pd.testing.assert_index_equal(result.index, pd.DatetimeIndex([], dtype="datetime64[ns, UTC]", name="timestamp"))
