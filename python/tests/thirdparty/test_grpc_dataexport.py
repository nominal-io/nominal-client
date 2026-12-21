import gzip
from unittest.mock import MagicMock

import grpc
import pandas as pd
import polars as pl
import pytest

from nominal.core._utils.dataexport import MAX_EXPORT_COLUMNS
from nominal.core.channel import ChannelDataType
from nominal.core.dataset import Dataset
from nominal.exceptions import NominalPermissionDeniedError
from nominal.protos.dataexports.v1 import data_exports_pb2 as export_pb
from nominal.protos.datasets.v1 import datasets_pb2
from nominal.protos.types.time import time_pb2
from nominal.thirdparty.matlab import export_channels_to_matlab
from nominal.thirdparty.pandas import channel_to_series, datasource_to_dataframe
from nominal.ts import _MAX_TIMESTAMP, Relative

ONE_SECOND_NS = 1_000_000_000


@pytest.fixture
def channel(make_channel):
    return make_channel("value", data_source="dataset")


def _response(data: bytes) -> MagicMock:
    call = MagicMock()
    call.__next__.side_effect = [export_pb.StreamExportResponse(data=data), StopIteration]
    return call


def test_channel_series_preserves_arrow_integers_and_nanosecond_bounds(channel, mock_clients):
    """A tagged series preserves a counter larger than a double can represent and an exact UTC index."""
    export = mock_clients.grpc_dataexport.StreamExport
    counter = 2**60 + 1
    data = pl.DataFrame({"timestamp": [-1], "value": [counter]}).write_ipc_stream(None)
    export.return_value = _response(data.getvalue())

    result = channel_to_series(channel, start=-1, end=1, tags={"vehicle": "a"})

    assert result.name == channel.name
    assert result.tolist() == [counter]
    assert result.index.equals(pd.DatetimeIndex([pd.Timestamp(-1, unit="ns", tz="UTC")]))
    assert result.index.name == "timestamp"
    definition = export.call_args.args[0].definition
    assert definition.start_time.ToNanoseconds() == -1
    assert definition.end_time.ToNanoseconds() == 1
    selection = definition.time_domain.columns[0].series.numeric.channel_selection.data_source
    assert selection.data_source.literal == "dataset"
    assert selection.tags.exact_values.values["vehicle"].literal == "a"
    assert definition.format.HasField("arrow")


def test_channel_series_empty_stream(channel, mock_clients):
    """A range without samples has no Arrow header and still returns a named empty series."""
    mock_clients.grpc_dataexport.StreamExport.return_value = _response(b"")
    result = channel_to_series(channel)
    assert result.empty and result.name == channel.name
    assert result.index.name == "timestamp"


def test_channel_series_relative_offsets(channel, mock_clients):
    """Relative reads keep the server's fractional offsets even when the origin is the Unix epoch."""
    export = mock_clients.grpc_dataexport.StreamExport
    export.return_value = _response(b"timestamp,value\n0.125,1.5\n")

    result = channel_to_series(channel, relative_to=0, relative_resolution="milliseconds", enable_gzip=False)

    assert result.index.tolist() == [0.125]
    definition = export.call_args.args[0].definition
    assert definition.format.HasField("csv")
    assert definition.time_domain.timestamp_format.relative.unit == time_pb2.TimeUnit.MILLISECONDS


def test_channel_series_unsupported_arrow_query(channel, mock_clients, fake_rpc_error):
    """Queries unsupported by Arrow can still return a compressed CSV series."""
    export = mock_clients.grpc_dataexport.StreamExport
    export.side_effect = [
        fake_rpc_error(grpc.StatusCode.INVALID_ARGUMENT),
        _response(gzip.compress(b"timestamp,value\n1970-01-01T00:00:00Z,1.5\n")),
    ]
    result = channel_to_series(channel)
    assert result.tolist() == [1.5]
    first, second = [call.args[0].definition for call in export.call_args_list]
    assert first.format.HasField("arrow")
    assert second.format.HasField("csv") and second.compression == export_pb.EXPORT_COMPRESSION_GZIP


def test_channel_series_late_error(channel, mock_clients, fake_rpc_error):
    """A failed RPC after an Arrow batch must not return a partial series."""
    data = pl.DataFrame({"timestamp": [0], "value": [1.5]}).write_ipc_stream(None)
    call = mock_clients.grpc_dataexport.StreamExport.return_value
    call.__next__.side_effect = [
        export_pb.StreamExportResponse(data=data.getvalue()),
        fake_rpc_error(grpc.StatusCode.PERMISSION_DENIED),
    ]
    with pytest.raises(NominalPermissionDeniedError):
        channel_to_series(channel)
    call.cancel.assert_called_once()


@pytest.mark.parametrize(("end", "expected"), [(0, 0), (None, _MAX_TIMESTAMP.to_nanoseconds())])
def test_dataframe_distinguishes_epoch_end_from_omitted_end(end, expected, channel, mock_clients):
    """Only an omitted end extends the export to the maximum timestamp."""
    dataset = Dataset._from_proto(mock_clients, datasets_pb2.Dataset(rid="dataset"))
    export = mock_clients.grpc_dataexport.StreamExport
    export.return_value = _response(b"timestamp,value\n1969-12-31T23:59:59.5Z,1.5\n")

    datasource_to_dataframe(dataset, channels=[channel], start=-ONE_SECOND_NS, end=end, enable_gzip=False)

    definition = export.call_args.args[0].definition
    assert definition.HasField("end_time")
    assert definition.end_time.ToNanoseconds() == expected


def test_dataframe_splits_wide_exports_without_losing_columns(make_channel, mock_clients):
    """Pandas joins the final categorical column to the full first batch by timestamp."""
    dataset = Dataset._from_proto(mock_clients, datasets_pb2.Dataset(rid="dataset"))
    channels = [make_channel(f"ch{i}", data_source="dataset") for i in range(MAX_EXPORT_COLUMNS)]
    names = [ch.name for ch in channels]
    header = ",".join(names)
    channels.append(make_channel("state", ChannelDataType.STRING, data_source="dataset"))
    export = mock_clients.grpc_dataexport.StreamExport
    export.side_effect = [
        _response((f"timestamp,{header}\n2026-01-01T00:00:00Z" + ",1" * len(names) + "\n").encode()),
        _response(b"timestamp,state\n2026-01-01T00:00:00Z,on\n"),
    ]

    result = datasource_to_dataframe(
        dataset, channels=channels, channel_batch_size=len(channels), enable_gzip=False, num_workers=1
    )

    first, last = [call.args[0].definition for call in export.call_args_list]
    assert first.compression == export_pb.EXPORT_COMPRESSION_UNSPECIFIED
    assert [col.name for col in first.time_domain.columns] == names
    assert not first.time_domain.columns[0].series.numeric.channel_selection.data_source.HasField("tags")
    (state,) = last.time_domain.columns
    assert state.name == "state" and state.series.HasField("categorical")
    assert result.shape == (1, len(channels))
    assert result.index.name == "timestamp"
    assert result["state"].tolist() == ["on"]


@pytest.mark.parametrize(
    "tags",
    [
        pytest.param({"": "v"}, id="empty-key"),
        pytest.param({"k" * (1_000 + 1): "v"}, id="over-key-length-limit"),
        pytest.param({str(i): str(i) for i in range(256 + 1)}, id="over-tag-count-limit"),
    ],
)
def test_export_preserves_tags_outside_exact_map_limits(tags, channel):
    """An export with unusual keys or many tags still requires every key/value match."""
    constraints = channel._to_proto_compute_series(tags=tags).numeric.channel_selection.data_source.tags

    def required_tags(predicate):
        ((field, term),) = predicate.ListFields()
        if field.name == "and":
            yield from required_tags(term.left)
            yield from required_tags(term.right)
        else:
            assert field.name == "in"
            (value,) = term.values.literal.values
            yield term.key.literal, value.literal

    assert dict(required_tags(constraints.predicate)) == tags


@pytest.mark.parametrize("lookback", [None, 0, ONE_SECOND_NS + 1])
def test_matlab_export_writes_decompressed_file_and_preserves_fill(tmp_path, lookback, channel, mock_clients):
    """MAT output is decompressed on disk and only a positive lookback fills missing samples."""
    export = mock_clients.grpc_dataexport.StreamExport
    export.return_value = _response(gzip.compress(b"MAT contents"))
    path = tmp_path / "exports" / "result.mat"
    export_channels_to_matlab(
        MagicMock(_clients=mock_clients),
        path,
        [channel],
        end_time=0,
        forward_fill_lookback=lookback,
        export_timestamp_type=Relative("milliseconds", start=-1),
        num_buckets=3,
    )
    assert path.read_bytes() == b"MAT contents"
    definition = export.call_args.args[0].definition
    assert definition.format.HasField("matfile")
    assert definition.HasField("end_time") and definition.end_time.ToNanoseconds() == 0
    relative = definition.time_domain.timestamp_format.relative
    assert relative.unit == time_pb2.MILLISECONDS
    assert relative.relative_to.ToNanoseconds() == -1
    assert definition.resolution.bucket_count == 3
    fill = definition.time_domain.gap_fill
    if lookback:
        assert (fill.forward_fill.max_fill_duration.seconds, fill.forward_fill.max_fill_duration.nanos) == (1, 1)
    else:
        assert fill.HasField("leave_empty")


def test_negative_matlab_lookback_is_rejected(tmp_path, channel):
    """A negative lookback cannot silently change the values at observed timestamps."""
    with pytest.raises(ValueError, match="lookback must be nonnegative"):
        export_channels_to_matlab(MagicMock(), tmp_path / "result.mat", [channel], forward_fill_lookback=-1)


def test_truncated_matlab_export_preserves_previous_file(tmp_path, channel, mock_clients):
    """A stream that ends mid-file cannot replace a previously exported MAT file."""
    call = _response(gzip.compress(b"MAT contents")[:-1])
    mock_clients.grpc_dataexport.StreamExport.return_value = call
    path = tmp_path / "result.mat"
    path.write_bytes(b"previous export")
    with pytest.raises(EOFError):
        export_channels_to_matlab(MagicMock(_clients=mock_clients), path, [channel])
    assert path.read_bytes() == b"previous export"
    call.cancel.assert_called_once()
