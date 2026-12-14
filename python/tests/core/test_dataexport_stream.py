import io
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import grpc
import pytest
from conjure_python_client import ServiceConfiguration

from nominal.core._clientsbunch import ClientsBunch
from nominal.core._utils.dataexport import stream_channel_export
from nominal.exceptions import NominalPermissionDeniedError
from nominal.protos.dataexports.v1 import data_exports_pb2 as export_pb
from nominal.protos.dataexports.v1 import data_exports_pb2_grpc
from nominal.ts import _MAX_TIMESTAMP, _MIN_TIMESTAMP


def test_stream_reads_incrementally_and_cancels_on_close(mock_clients, make_channel):
    """Small reads skip empty chunks and consume only as much of the RPC as necessary."""
    call = mock_clients.grpc_dataexport.StreamExport.return_value
    chunk = b"a" * (io.DEFAULT_BUFFER_SIZE + 1)
    call.__next__.side_effect = [
        export_pb.StreamExportResponse(),
        export_pb.StreamExportResponse(data=chunk),
        export_pb.StreamExportResponse(data=b"b"),
        StopIteration,
    ]
    with stream_channel_export(mock_clients, [make_channel("x")], _MIN_TIMESTAMP, _MAX_TIMESTAMP) as stream:
        assert stream.read(1) == b"a"
        assert call.__next__.call_count == 2
        assert stream.read() == chunk[1:] + b"b"
    call.cancel.assert_called_once()


def test_stream_iteration_error_is_translated_and_closed(mock_clients, make_channel, fake_rpc_error):
    """Translate errors received after the first chunk and release the RPC."""
    call = mock_clients.grpc_dataexport.StreamExport.return_value
    call.__next__.side_effect = [
        export_pb.StreamExportResponse(data=b"a"),
        fake_rpc_error(grpc.StatusCode.PERMISSION_DENIED),
    ]
    with pytest.raises(NominalPermissionDeniedError):
        with stream_channel_export(mock_clients, [make_channel("x")], _MIN_TIMESTAMP, _MAX_TIMESTAMP) as stream:
            stream.read()
    call.cancel.assert_called_once()


@pytest.mark.parametrize(
    ("configured", "expected"),
    [(timedelta(minutes=5), timedelta(hours=1)), (timedelta(hours=2), timedelta(hours=2))],
)
def test_export_deadline_allows_long_streams(configured, expected, make_channel):
    """The actual export RPC gets at least an hour and honors longer client timeouts."""

    class Export(data_exports_pb2_grpc.DataExportServiceServicer):
        def StreamExport(self, request, context):
            yield export_pb.StreamExportResponse(data=str(context.time_remaining()).encode())

    with ThreadPoolExecutor(max_workers=1) as executor:
        server = grpc.server(executor)
        data_exports_pb2_grpc.add_DataExportServiceServicer_to_server(Export(), server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            url = f"http://127.0.0.1:{port}/api"
            config = ServiceConfiguration(uris=[url], read_timeout=configured.total_seconds())
            clients = ClientsBunch.from_config(config, url, "test", "local-test", workspace_rid=None)
            with stream_channel_export(clients, [make_channel("x")], _MIN_TIMESTAMP, _MAX_TIMESTAMP) as stream:
                # The server sees the remaining deadline after connection setup and gRPC rounding.
                assert float(stream.read()) == pytest.approx(expected.total_seconds(), abs=10)
        finally:
            server.stop(0).wait()
