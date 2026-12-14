import gzip
from datetime import timedelta
from unittest.mock import MagicMock

import pytest

from nominal.core._utils.dataexport import export_timestamp_format
from nominal.core.channel import ChannelDataType
from nominal.core.dataset import Dataset
from nominal.protos.dataexports.v1 import data_exports_pb2 as export_pb
from nominal.protos.datasets.v1 import datasets_pb2
from nominal.protos.types.time import time_pb2
from nominal.thirdparty.matlab import export_channels_to_matlab
from nominal.thirdparty.pandas._pandas import channel_to_series, datasource_to_dataframe
from nominal.thirdparty.polars.polars_export_handler import PolarsExportHandler, _export_job, _ExportJob, _TimeRange
from nominal.ts import Epoch, Relative


@pytest.fixture
def channel(make_channel):
    return make_channel("value", data_source="dataset")


@pytest.fixture
def dataset(mock_clients):
    return Dataset._from_proto(mock_clients, datasets_pb2.Dataset(rid="dataset"))


def _serve_bytes(mock_clients, data):
    call = mock_clients.grpc_dataexport.StreamExport.return_value
    call.__next__.side_effect = [
        export_pb.StreamExportResponse(data=data[:7]),
        export_pb.StreamExportResponse(data=data[7:]),
        StopIteration,
    ]
    return call


@pytest.mark.parametrize("compressed", [False, True])
def test_channel_csv_preserves_gzip_tags_and_nanosecond_bounds(compressed, channel, mock_clients):
    """Channel CSV consumers parse chunked exports and retain compression, tags, and exact bounds."""
    csv = b"timestamp,value\n2026-01-01T00:00:00Z,1.5\n"
    call = _serve_bytes(mock_clients, gzip.compress(csv) if compressed else csv)
    result = channel_to_series(
        channel, start=-1, end=1_700_000_000_123_456_789, tags={"vehicle": "a"}, enable_gzip=compressed
    )
    assert result.tolist() == [1.5]
    request = mock_clients.grpc_dataexport.StreamExport.call_args.args[0].definition
    assert request.start_time.ToNanoseconds() == -1
    assert request.end_time.ToNanoseconds() == 1_700_000_000_123_456_789
    selection = request.time_domain.columns[0].series.numeric.channel_selection.data_source
    assert selection.data_source.literal == "dataset"
    assert selection.tags.exact_values.values["vehicle"].literal == "a"
    assert request.compression == (
        export_pb.EXPORT_COMPRESSION_GZIP if compressed else export_pb.EXPORT_COMPRESSION_UNSPECIFIED
    )
    call.cancel.assert_called_once()


def test_polars_stream_retains_schema_and_epoch_timestamp_units(channel, mock_clients):
    """Polars reads chunked gzip CSV and keeps typed values and numeric epoch timestamps."""
    client = MagicMock(_clients=mock_clients)
    client.get_dataset.return_value.get_channels.return_value = [channel]
    call = _serve_bytes(mock_clients, gzip.compress(b"timestamp,value\n0,1.5\n1,2.5\n"))
    job = _ExportJob(
        datasource_rid="dataset",
        channel_names=["value"],
        channel_types={"value": ChannelDataType.DOUBLE},
        time_slice=_TimeRange(0, 10),
        tags={},
    )
    result = _export_job(job, client)
    assert result["value"].to_list() == [1.5, 2.5]
    definition = mock_clients.grpc_dataexport.StreamExport.call_args.args[0].definition
    assert definition.time_domain.timestamp_format.relative.unit == time_pb2.SECONDS
    assert definition.end_time.ToNanoseconds() == 10
    call.cancel.assert_called_once()


def test_dataframe_batches_numeric_and_categorical_columns(dataset, channel, make_channel, mock_clients):
    """Dataframe batch exports retain typed channel expressions and parse the shared timestamp index."""
    categorical = make_channel("state", ChannelDataType.STRING, data_source="dataset")
    call = _serve_bytes(mock_clients, b"timestamp,value,state\n2026-01-01T00:00:00Z,1.5,on\n")
    result = datasource_to_dataframe(dataset, channels=[channel, categorical], enable_gzip=False, num_workers=1)
    assert result["value"].tolist() == [1.5]
    assert result["state"].tolist() == ["on"]
    assert result.index.name == "timestamp"
    columns = mock_clients.grpc_dataexport.StreamExport.call_args.args[0].definition.time_domain.columns
    assert [column.name for column in columns] == ["value", "state"]
    assert columns[0].series.HasField("numeric")
    assert columns[1].series.HasField("categorical")
    assert not columns[0].series.numeric.channel_selection.data_source.HasField("tags")
    call.cancel.assert_called_once()


def test_csv_parser_failure_cancels_export(channel, mock_clients):
    """Consumer parse failures close the file-like stream and cancel the RPC."""
    call = _serve_bytes(mock_clients, b"invalid gzip")
    with pytest.raises(gzip.BadGzipFile):
        channel_to_series(channel)
    call.cancel.assert_called_once()


@pytest.mark.parametrize("timestamp_type", [Epoch("milliseconds"), Relative("milliseconds", start=-1)])
def test_numeric_timestamp_format_preserves_units_and_epoch_presence(timestamp_type):
    """Epoch and relative timestamp formats preserve unit selection and explicit zero offsets."""
    result = export_timestamp_format(timestamp_type)
    assert result.relative.unit == time_pb2.MILLISECONDS
    assert result.relative.HasField("relative_to")
    assert result.relative.relative_to.ToNanoseconds() == (-1 if isinstance(timestamp_type, Relative) else 0)


@pytest.mark.parametrize("tags", [{"": "v"}, {"k" * 1001: "v"}, {str(i): str(i) for i in range(257)}])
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


@pytest.mark.parametrize("lookback", [None, 0, 1_000_000_001])
def test_matlab_export_writes_decompressed_file_and_preserves_fill(tmp_path, lookback, channel, mock_clients):
    """MAT output is decompressed on disk and only a positive lookback fills missing samples."""
    call = _serve_bytes(mock_clients, gzip.compress(b"MAT contents"))
    path = tmp_path / "exports" / "result.mat"
    export_channels_to_matlab(
        MagicMock(_clients=mock_clients),
        path,
        [channel],
        forward_fill_lookback=lookback,
        start_time=-1,
        end_time=0,
        export_timestamp_type=Epoch("nanoseconds"),
        num_buckets=3,
    )
    assert path.read_bytes() == b"MAT contents"
    definition = mock_clients.grpc_dataexport.StreamExport.call_args.args[0].definition
    assert definition.format.HasField("matfile")
    assert definition.start_time.ToNanoseconds() == -1
    assert definition.end_time.ToNanoseconds() == 0
    assert definition.resolution.bucket_count == 3
    fill = definition.time_domain.gap_fill
    if lookback:
        assert (fill.forward_fill.max_fill_duration.seconds, fill.forward_fill.max_fill_duration.nanos) == (1, 1)
    else:
        assert fill.HasField("leave_empty")
    call.cancel.assert_called_once()


def test_negative_matlab_lookback_is_rejected(tmp_path, channel):
    """A negative lookback cannot silently change the values at observed timestamps."""
    with pytest.raises(ValueError, match="lookback must be nonnegative"):
        export_channels_to_matlab(MagicMock(), tmp_path / "result.mat", [channel], forward_fill_lookback=-1)


def test_truncated_matlab_export_preserves_previous_file(tmp_path, channel, mock_clients):
    """A stream that ends mid-file cannot replace a previously exported MAT file."""
    call = _serve_bytes(mock_clients, gzip.compress(b"MAT contents")[:-4])
    path = tmp_path / "result.mat"
    path.write_bytes(b"previous export")
    with pytest.raises(EOFError):
        export_channels_to_matlab(MagicMock(_clients=mock_clients), path, [channel])
    assert path.read_bytes() == b"previous export"
    assert list(tmp_path.iterdir()) == [path]
    call.cancel.assert_called_once()


def test_dataframe_caps_request_size_without_losing_columns(dataset, make_channel, mock_clients):
    """A requested batch over the protobuf limit is split while preserving all dataframe columns."""
    channels = [make_channel(f"channel{i}", data_source="dataset") for i in range(10_001)]

    def respond(request):
        names = [column.name for column in request.definition.time_domain.columns]
        data = (
            "timestamp," + ",".join(names) + "\n2026-01-01T00:00:00Z," + ",".join("1" for _ in names) + "\n"
        ).encode()
        call = MagicMock()
        call.__next__.side_effect = [export_pb.StreamExportResponse(data=data), StopIteration]
        return call

    mock_clients.grpc_dataexport.StreamExport.side_effect = respond
    result = datasource_to_dataframe(
        dataset, channels=channels, channel_batch_size=20_000, enable_gzip=False, num_workers=1
    )
    assert set(result.columns) == {channel.name for channel in channels}
    assert result.shape == (1, 10_001)
    assert [
        len(call.args[0].definition.time_domain.columns)
        for call in mock_clients.grpc_dataexport.StreamExport.call_args_list
    ] == [10_000, 1]
