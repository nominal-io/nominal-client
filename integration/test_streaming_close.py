"""Check that closing a Rust-backed SDK stream drains its final batch to the receiver."""

from __future__ import annotations

import json
import sys
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from importlib.metadata import distribution
from pathlib import Path
from threading import Thread

import zstandard

from nominal.core import Dataset, NominalClient
from nominal.core.retention import KeepForever
from nominal.protos.write.nominal_write_pb2 import WriteRequestNominal


def check_streaming_close(wheel: Path) -> None:
    origin = json.loads(distribution("nominal-streaming").read_text("direct_url.json") or "{}")
    assert origin["url"] == wheel.as_uri(), origin

    rid = "ri.catalog.ws.dataset.stream-test"
    received: list[tuple[str, bytes]] = []

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            received.append((self.path, self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(204)
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Receiver) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            client = NominalClient.from_token("local-token", base_url=f"http://127.0.0.1:{server.server_port}/api")
            dataset = Dataset(
                rid=rid,
                name="close test",
                description=None,
                bounds=None,
                properties={},
                labels=[],
                is_archived=False,
                retention_policy=KeepForever(),
                _clients=client._clients,
            )
            with dataset.get_write_stream(
                implementation="rust", batch_size=100, max_wait=timedelta(minutes=5)
            ) as stream:
                stream.enqueue("temperature", 1, 20.0)
                stream.enqueue("temperature", 2, 21.5)
            # Close has returned. Everything asserted below must already have reached this server.
            assert len(received) == 1, f"Expected one final batch before close returned, received {len(received)}"
            [(path, body)] = received
        finally:
            server.shutdown()
            worker.join()

    assert path == f"/api/storage/writer/v1/nominal/{rid}", path
    request = WriteRequestNominal.FromString(zstandard.ZstdDecompressor().decompress(body))
    [series] = request.series
    assert series.channel.name == "temperature"
    assert [(point.timestamp.ToNanoseconds(), point.value) for point in series.points.double_points.points] == [
        (1, 20.0),
        (2, 21.5),
    ]


if __name__ == "__main__":
    check_streaming_close(Path(sys.argv[1]))
