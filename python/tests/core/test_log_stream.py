from __future__ import annotations

import logging
import sys
import weakref
from datetime import timedelta
from unittest.mock import MagicMock, call

import pytest

from nominal.core.dataset import Dataset
from nominal.core.log import LogPoint
from nominal.core.retention import KeepForever
from nominal.experimental.logging.nominal_log_handler import NominalLogHandler


@pytest.fixture
def clients(mock_clients):
    mock_clients.header_provider = None
    mock_clients.trust_store_path = None
    mock_clients.api_base_url = "https://example.com/api"
    return mock_clients


@pytest.fixture
def mock_dataset(clients):
    return Dataset(
        rid="ri.catalog.main.dataset.00000000-0000-0000-0000-000000000001",
        name="logs",
        description=None,
        bounds=None,
        properties={},
        labels=[],
        is_archived=False,
        retention_policy=KeepForever(),
        _clients=clients,
    )


@pytest.mark.parametrize("implementation", [None, "rust"])
def test_native_log_stream(monkeypatch, mock_dataset, clients, implementation):
    """Both automatic and explicit Rust selection open a stream ready for individual and batch enqueues."""
    wheel = pytest.importorskip("nominal_streaming")
    builder = MagicMock()
    monkeypatch.setattr(wheel.NominalLogStream, "create", builder)
    stream = mock_dataset.get_log_stream(3, timedelta(seconds=2), implementation=implementation)
    native = builder.return_value.with_core_consumer.return_value.open.return_value
    builder.assert_called_once_with(
        clients.auth_header.removeprefix("Bearer "),
        clients.api_base_url,
        max_points_per_batch=3,
        max_request_delay_secs=2,
        num_upload_workers=1,
    )
    builder.return_value.with_core_consumer.assert_called_once_with(mock_dataset.rid)
    stream.enqueue("first", -1, "before")
    with stream:
        stream.enqueue_batch("second", [1, 2], ["one", "two"], {"level": "info"})
        stream.flush(wait=True)
    native.flush.assert_called_once_with()
    assert native.enqueue.call_args_list == [
        call("first", -1, "before", args=None),
        call("second", 1, "one", args={"level": "info"}),
        call("second", 2, "two", args={"level": "info"}),
    ]
    native.close.assert_called_once_with(wait=True)


def test_missing_wheel_uses_python_unless_rust_is_requested(monkeypatch, mock_dataset, clients):
    """Automatic selection retains the Python transport when the Rust wheel cannot be imported."""
    monkeypatch.setitem(sys.modules, "nominal.core._stream.rust_log_stream", None)
    with mock_dataset.get_log_stream() as stream:
        stream.enqueue("python", -1, "message", {"source": "test"})
    _, _, request = clients.storage_writer.write_logs.call_args.args
    assert request.channel == "python"
    assert request.logs[0].timestamp.seconds == -1
    assert request.logs[0].timestamp.nanos == 999_999_999
    assert request.logs[0].value.args == {"source": "test"}
    with pytest.raises(ImportError, match="requires nominal-streaming"):
        mock_dataset.get_log_stream(implementation="rust")


@pytest.mark.parametrize("setting", ["header_provider", "trust_store_path"])
def test_configured_transport_is_preserved(mock_dataset, clients, setting):
    """Clients with custom authentication or TLS settings keep their configured transport."""
    setattr(clients, setting, "configured")
    with mock_dataset.get_log_stream() as stream:
        stream.enqueue("logs", 0, "test")
    clients.storage_writer.write_logs.assert_called_once()
    with pytest.raises(ValueError, match="implementation='python'"):
        mock_dataset.get_log_stream(implementation="rust")


@pytest.mark.parametrize("implementation", ["rust", "python"])
def test_deprecated_writer_waits_for_each_batch(monkeypatch, mock_dataset, clients, implementation):
    """A rejected synchronous upload stops the generator before it yields any of the next batch."""
    consumed = []
    if implementation == "rust":
        wheel = pytest.importorskip("nominal_streaming")
        native = MagicMock()
        monkeypatch.setattr(wheel.NominalLogStream, "open", lambda self: native)
        endpoint = native.flush
    else:
        clients.header_provider = MagicMock()
        endpoint = clients.storage_writer.write_logs
    endpoint.side_effect = [None, RuntimeError("rejected")]

    def logs():
        for i in range(5):
            consumed.append(i)
            yield LogPoint(i, str(i), {"index": str(i)})

    with (
        pytest.warns(DeprecationWarning, match="get_log_stream") as warnings,
        pytest.raises(RuntimeError, match="rejected"),
    ):
        mock_dataset.write_logs(logs(), "engine", 2)
    assert len(warnings) == 1
    assert warnings[0].filename == __file__
    assert consumed == [0, 1, 2, 3]
    assert endpoint.call_count == 2
    if implementation == "rust":
        assert native.enqueue.call_args_list == [call("engine", i, str(i), args={"index": str(i)}) for i in consumed]
    else:
        assert [r.args[2].channel for r in endpoint.call_args_list] == ["engine", "engine"]


def test_python_writer_drains_final_partial_batch(mock_dataset, clients, monkeypatch):
    """A final partial batch of generator values is delivered before the deprecated call returns."""
    monkeypatch.setitem(sys.modules, "nominal.core._stream.rust_log_stream", None)
    with pytest.warns(DeprecationWarning):
        mock_dataset.write_logs((LogPoint(i, str(i), {}) for i in range(3)), batch_size=2)
    assert [[p.value.message for p in c.args[2].logs] for c in clients.storage_writer.write_logs.call_args_list] == [
        ["0", "1"],
        ["2"],
    ]


def test_explicit_python_writer_uses_the_sdk_client(mock_dataset, clients):
    """The Python background writer groups messages by channel without reordering entries within a channel."""
    with mock_dataset.get_log_stream(implementation="python") as stream:
        stream.enqueue("engine", 1, "one", {"phase": "first"})
        stream.enqueue("avionics", 2, "two")
        stream.enqueue("engine", 3, "three", {"phase": "last"})
    requests = [call.args[2] for call in clients.storage_writer.write_logs.call_args_list]
    assert [request.channel for request in requests] == ["avionics", "engine"]
    assert [(p.value.message, p.value.args) for p in requests[1].logs] == [
        ("one", {"phase": "first"}),
        ("three", {"phase": "last"}),
    ]


def test_empty_and_invalid_batch_sizes_do_not_open_a_stream(monkeypatch, mock_dataset):
    """Empty input opens no resources and an invalid batch size still raises on empty input."""
    factory = MagicMock()
    monkeypatch.setattr(Dataset, "get_log_stream", factory)
    with pytest.warns(DeprecationWarning):
        mock_dataset.write_logs([])
    with pytest.warns(DeprecationWarning), pytest.raises(ValueError):
        mock_dataset.write_logs([], batch_size=0)
    factory.assert_not_called()


def test_logging_shutdown_drains_python_fallback(mock_dataset, clients, caplog):
    """A rejected log upload cannot interrupt interpreter-wide logging shutdown."""
    clients.header_provider = MagicMock()
    clients.storage_writer.write_logs.side_effect = RuntimeError("rejected")
    handler = NominalLogHandler(mock_dataset)
    other = MagicMock(spec=logging.Handler)
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        root.warning("during shutdown")
        logging.shutdown([weakref.ref(other), weakref.ref(handler)])
    finally:
        root.removeHandler(handler)
    clients.storage_writer.write_logs.assert_called_once()
    other.close.assert_called_once_with()
    assert any(record.exc_info and str(record.exc_info[1]) == "rejected" for record in caplog.records)


@pytest.mark.parametrize("report_errors", [True, False])
def test_logging_shutdown_handles_native_delivery_failure(mock_dataset, monkeypatch, capsys, report_errors):
    """Native delivery failures follow logging's diagnostics policy and allow other handlers to close."""
    wheel = pytest.importorskip("nominal_streaming")
    native = MagicMock()
    native.close.side_effect = RuntimeError("delivery rejected")
    monkeypatch.setattr(wheel.NominalLogStream, "open", lambda self: native)
    monkeypatch.setattr(logging, "raiseExceptions", report_errors)
    handler = NominalLogHandler(mock_dataset)
    other = MagicMock(spec=logging.Handler)
    logger = logging.Logger("engine")
    logger.addHandler(handler)
    logger.info("send this")
    logging.shutdown([weakref.ref(other), weakref.ref(handler)])
    handler.close()

    native.enqueue.assert_called_once()
    native.close.assert_called_once_with(wait=True)
    other.close.assert_called_once_with()
    stderr = capsys.readouterr().err
    assert ("delivery rejected" in stderr) is report_errors


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Public handler lookup requires Python 3.12")
def test_repeated_close_preserves_replacement_handler(mock_dataset, clients):
    """Closing a retired handler again leaves its named replacement registered."""
    clients.header_provider = MagicMock()
    handler = NominalLogHandler(mock_dataset)
    handler.name = "nominal-test-replacement"
    handler.close()
    replacement = logging.NullHandler()
    replacement.name = handler.name
    try:
        handler.close()
        assert logging.getHandlerByName(replacement.name) is replacement
    finally:
        replacement.close()
