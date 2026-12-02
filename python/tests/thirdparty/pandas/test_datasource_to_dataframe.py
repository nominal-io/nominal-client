from __future__ import annotations

import concurrent.futures
import io
import logging
import threading
from unittest.mock import MagicMock

import pytest
from nominal_api import datasource_api, scout_dataexport_api

from nominal.core.dataset import Dataset
from nominal.core.retention import KeepForever
from nominal.protos.channelmetadata.v1 import channel_metadata_pb2 as pb
from nominal.protos.types.series import series_pb2
from nominal.thirdparty.pandas import datasource_to_dataframe


def _dataset(clients: MagicMock, *, channels: list[str]) -> Dataset:
    """A dataset whose channel metadata lookup returns only the requested names among ``channels``."""
    clients.channel_metadata.BatchGetChannelMetadata.side_effect = lambda request: pb.BatchGetChannelMetadataResponse(
        channel_metadata=[
            pb.ChannelMetadata(channel_identifier=identifier, data_type=series_pb2.DOUBLE)
            for identifier in request.channel_identifiers
            if identifier.channel_name in channels
        ]
    )
    return Dataset(
        rid="ri.datasource.test",
        _clients=clients,
        name="test",
        description=None,
        properties={},
        labels=[],
        bounds=None,
        is_archived=False,
        retention_policy=KeepForever(),
    )


def _exported_names(request: scout_dataexport_api.ExportDataRequest) -> list[str]:
    return [channel.column_name for channel in request.channels.time_domain.channels]


def test_channel_names_selects_each_named_channel(mock_clients: MagicMock) -> None:
    """Each full name selects its own channel, where ``channel_exact_match`` would require one name to hold both."""
    dataset = _dataset(mock_clients, channels=["speed", "temperature", "pressure"])
    mock_clients.dataexport.export_channel_data.return_value = io.BytesIO(
        b"timestamp,speed,temperature\n2026-02-03T15:00:00Z,1.0,20.0\n"
    )

    df = datasource_to_dataframe(dataset, channel_names=["speed", "temperature"], enable_gzip=False)

    assert _exported_names(mock_clients.dataexport.export_channel_data.call_args.args[1]) == ["speed", "temperature"]
    assert list(df.columns) == ["speed", "temperature"]
    mock_clients.datasource.search_channels.assert_not_called()


def test_channel_names_raises_on_a_name_the_datasource_lacks(mock_clients: MagicMock) -> None:
    """An unknown name raises before exporting instead of silently dropping that column."""
    dataset = _dataset(mock_clients, channels=["speed"])

    with pytest.raises(ValueError, match=r"No channels named \['temprature'\]"):
        datasource_to_dataframe(dataset, channel_names=["speed", "temprature"])

    mock_clients.dataexport.export_channel_data.assert_not_called()


def test_channel_names_and_channels_are_exclusive(mock_clients: MagicMock, make_channel) -> None:
    """Two explicit channel selections are ambiguous, so they raise rather than one silently winning."""
    dataset = _dataset(mock_clients, channels=["speed"])

    with pytest.raises(ValueError, match="not both"):
        datasource_to_dataframe(dataset, channels=[make_channel("speed")], channel_names=["speed"])


def test_unmatched_exact_match_terms_log_a_hint_toward_channel_names(
    mock_clients: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    """Several full names in ``channel_exact_match`` match nothing, and the warning says why and what to use."""
    dataset = _dataset(mock_clients, channels=["speed", "temperature"])
    mock_clients.datasource.search_channels.return_value = datasource_api.SearchChannelsResponse(results=[])

    with caplog.at_level(logging.WARNING, logger="nominal.thirdparty.pandas._pandas"):
        df = datasource_to_dataframe(dataset, ["speed", "temperature"])

    assert df.empty and list(df.columns) == []
    assert "pass 'channel_names' instead" in caplog.text
    mock_clients.dataexport.export_channel_data.assert_not_called()


def test_columns_follow_requested_order_when_a_later_batch_finishes_first(
    mock_clients: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With several workers, columns keep the requested order rather than the order batches finish in."""
    dataset = _dataset(mock_clients, channels=["speed", "pressure"])
    pressure_done = threading.Event()

    class PressureFirstExecutor(concurrent.futures.ThreadPoolExecutor):
        """Signals once the ``pressure`` batch has fully finished, so ``speed`` can be held until then."""

        def submit(self, fn, /, *args, **kwargs):  # type: ignore[no-untyped-def]
            future = super().submit(fn, *args, **kwargs)
            if [channel.name for channel in args[0]] == ["pressure"]:
                future.add_done_callback(lambda _: pressure_done.set())
            return future

    def export(_auth: str, request: scout_dataexport_api.ExportDataRequest) -> io.BytesIO:
        (name,) = _exported_names(request)
        if name == "speed":
            assert pressure_done.wait(timeout=5)
        return io.BytesIO(f"timestamp,{name}\n2026-02-03T15:00:00Z,1.0\n".encode())

    mock_clients.dataexport.export_channel_data.side_effect = export
    monkeypatch.setattr(concurrent.futures, "ThreadPoolExecutor", PressureFirstExecutor)

    df = datasource_to_dataframe(
        dataset, channel_names=["speed", "pressure"], channel_batch_size=1, num_workers=2, enable_gzip=False
    )

    assert list(df.columns) == ["speed", "pressure"]


def test_timestamp_channel_in_its_own_batch_keeps_every_batch(mock_clients: MagicMock) -> None:
    """Only a batch holding a channel named ``timestamp`` gets a renamed time header, and no batch is dropped."""
    dataset = _dataset(mock_clients, channels=["timestamp", "speed"])
    exports = {
        "timestamp": b"timestamp.1,timestamp\n2026-02-03T15:00:00Z,5.0\n",
        "speed": b"timestamp,speed\n2026-02-03T15:00:00Z,1.0\n",
    }
    mock_clients.dataexport.export_channel_data.side_effect = lambda _auth, request: io.BytesIO(
        exports[_exported_names(request)[0]]
    )

    df = datasource_to_dataframe(dataset, channel_names=["timestamp", "speed"], channel_batch_size=1, enable_gzip=False)

    assert df.index.name == "timestamp"
    assert list(df.columns) == ["timestamp", "speed"]
    assert df.iloc[0].tolist() == [5.0, 1.0]


@pytest.mark.parametrize(
    "export",
    [
        pytest.param(lambda _auth, _request: io.BytesIO(b"timestamp.1,timestamp\n"), id="no rows"),
        pytest.param(MagicMock(side_effect=RuntimeError("export failed")), id="failed export"),
    ],
)
def test_empty_export_keeps_a_channel_named_timestamp(mock_clients: MagicMock, export: object) -> None:
    """An export with no data still returns the selected ``timestamp`` channel as a column, not as the index."""
    dataset = _dataset(mock_clients, channels=["timestamp"])
    mock_clients.dataexport.export_channel_data.side_effect = export

    df = datasource_to_dataframe(dataset, channel_names=["timestamp"], enable_gzip=False)

    assert df.empty
    assert df.index.name == "timestamp"
    assert list(df.columns) == ["timestamp"]
