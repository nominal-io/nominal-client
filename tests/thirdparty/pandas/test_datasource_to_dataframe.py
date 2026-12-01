from __future__ import annotations

import io
import logging
from unittest.mock import MagicMock

import pytest
from nominal_api import datasource_api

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


def test_channel_names_selects_each_named_channel(mock_clients: MagicMock) -> None:
    """Each full name selects its own channel, where ``channel_exact_match`` would require one name to hold both."""
    dataset = _dataset(mock_clients, channels=["speed", "temperature", "pressure"])
    mock_clients.dataexport.export_channel_data.return_value = io.BytesIO(
        b"timestamp,speed,temperature\n2026-02-03T15:00:00Z,1.0,20.0\n"
    )

    df = datasource_to_dataframe(dataset, channel_names=["speed", "temperature"], enable_gzip=False)

    export_request = mock_clients.dataexport.export_channel_data.call_args.args[1]
    exported = [channel.column_name for channel in export_request.channels.time_domain.channels]
    assert exported == ["speed", "temperature"]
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
