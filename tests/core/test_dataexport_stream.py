import gzip
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock

import grpc
import pytest
from conjure_python_client import ServiceConfiguration

from nominal.core._clientsbunch import ClientsBunch
from nominal.core._utils.dataexport import stream_export
from nominal.exceptions import NominalPermissionDeniedError
from nominal.protos.dataexports.v1 import data_exports_pb2 as export_pb
from nominal.protos.dataexports.v1 import data_exports_pb2_grpc
from tests.conftest import _FakeRpcError


def test_stream_reads_incrementally_and_cancels_on_close():
    """Small reads consume only bounded chunks and closing releases the underlying RPC."""
    service = MagicMock()
    call = service.StreamExport.return_value
    call.__next__.side_effect = [
        export_pb.StreamExportResponse(data=b"a" * 10000),
        export_pb.StreamExportResponse(data=b"b"),
        StopIteration,
    ]
    with stream_export(service, export_pb.ExportDefinition()) as stream:
        assert stream.read(1) == b"a"
        assert call.__next__.call_count == 1
        assert stream.read() == b"a" * 9999 + b"b"
    call.cancel.assert_called_once()


def test_stream_handles_empty_chunks_and_gzip_boundaries():
    """Empty chunks do not signal EOF, and compressed bytes can span arbitrary RPC boundaries."""
    payload = gzip.compress(b"timestamp,value\n0,1\n")
    service = MagicMock()
    service.StreamExport.return_value.__next__.side_effect = [
        export_pb.StreamExportResponse(),
        *(export_pb.StreamExportResponse(data=bytes([byte])) for byte in payload),
        StopIteration,
    ]
    with stream_export(service, export_pb.ExportDefinition()) as stream:
        with gzip.GzipFile(fileobj=stream) as decoded:
            assert decoded.read() == b"timestamp,value\n0,1\n"


def test_stream_iteration_error_is_translated_and_closed():
    """Errors raised after the RPC starts are translated and closing cancels unfinished work."""
    service = MagicMock()
    call = service.StreamExport.return_value
    call.__next__.side_effect = _FakeRpcError(grpc.StatusCode.PERMISSION_DENIED)
    with pytest.raises(NominalPermissionDeniedError):
        with stream_export(service, export_pb.ExportDefinition()) as stream:
            stream.read()
    call.cancel.assert_called_once()


def test_productive_stream_outlives_default_deadline():
    """A long export may continue receiving chunks after the ordinary RPC deadline."""

    class SlowExport(data_exports_pb2_grpc.DataExportServiceServicer):
        def StreamExport(self, request, context):
            for chunk in (b"a", b"b", b"c", b"d"):
                time.sleep(0.02)
                yield export_pb.StreamExportResponse(data=chunk)

    with ThreadPoolExecutor(max_workers=1) as executor:
        server = grpc.server(executor)
        data_exports_pb2_grpc.add_DataExportServiceServicer_to_server(SlowExport(), server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            url = f"http://127.0.0.1:{port}/api"
            config = ServiceConfiguration(uris=[url], read_timeout=0.05)
            clients = ClientsBunch.from_config(config, url, "test", "local-test", workspace_rid=None)
            with stream_export(clients.grpc_dataexport, export_pb.ExportDefinition()) as stream:
                assert stream.read() == b"abcd"
        finally:
            server.stop(0).wait()
