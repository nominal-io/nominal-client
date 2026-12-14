import gzip
from contextlib import contextmanager
from io import BytesIO
from unittest.mock import MagicMock

import pandas as pd
import polars as pl
import pytest

from nominal.core.channel import ChannelDataType
from nominal.core.dataset import Dataset
from nominal.protos.datasets.v1 import datasets_pb2
from nominal.protos.exportjobs.v1 import export_jobs_pb2 as jobs
from nominal.thirdparty.pandas import datasource_to_dataframe


@pytest.fixture
def dataset(mock_clients):
    return Dataset._from_proto(mock_clients, datasets_pb2.Dataset(rid="ds-1"))


def test_dataframe_log_selection_uses_each_csv_batch_clock(dataset, mock_clients, make_channel):
    """A channel named timestamp changes the CSV time column only in its own request."""
    channels = [make_channel("timestamp"), make_channel("event", ChannelDataType.LOG)]
    mock_clients.dataexport.export_channel_data.side_effect = [
        BytesIO(b"timestamp.1,timestamp\n2026-01-01T00:00:00Z,12.5\n"),
        BytesIO(b"timestamp,event\n2026-01-01T00:00:00Z,start\n"),
    ]
    result = datasource_to_dataframe(dataset, channels=channels, channel_batch_size=1, enable_gzip=False)
    assert result.index.name == "timestamp"
    assert result.index.tolist() == [pd.Timestamp("2026-01-01T00:00:00Z")]
    assert result["timestamp"].tolist() == [12.5]
    assert result["event"].tolist() == ["start"]
    mock_clients.export_jobs.CreateExportJob.assert_not_called()


def test_dataframe_same_name_across_datasets_preserves_selection_order(dataset, mock_clients, make_channel):
    """Channels with the same name can still be read as separate CSV columns."""
    channels = [
        make_channel("rpm", data_source="engine"),
        make_channel("speed"),
        make_channel("rpm", data_source="pump"),
    ]
    mock_clients.dataexport.export_channel_data.side_effect = [
        BytesIO(b"timestamp,speed,rpm\n2026-01-01T00:00:00Z,5,100\n"),
        BytesIO(b"timestamp,rpm\n2026-01-01T00:00:00Z,200\n"),
    ]
    result = datasource_to_dataframe(dataset, channels=channels, enable_gzip=False)
    requests = mock_clients.dataexport.export_channel_data.call_args_list
    assert [[ch.column_name for ch in call.args[1].channels.time_domain.channels] for call in requests] == [
        ["rpm", "speed"],
        ["rpm"],
    ]
    assert result.columns.tolist() == ["rpm", "speed", "rpm"]
    assert result.iloc[0].tolist() == [100, 5, 200]
    mock_clients.export_jobs.CreateExportJob.assert_not_called()


def test_dataframe_does_not_shift_same_name_columns_after_failure(dataset, mock_clients, make_channel):
    """A missing first column would make the pump look like the engine."""
    channels = [make_channel("rpm", data_source=rid) for rid in ("engine", "pump")]
    mock_clients.dataexport.export_channel_data.side_effect = [
        RuntimeError("engine failed"),
        BytesIO(b"timestamp,rpm\n2026-01-01T00:00:00Z,200\n"),
    ]
    with pytest.raises(RuntimeError, match="engine failed"):
        datasource_to_dataframe(dataset, channels=channels, enable_gzip=False)


def test_dataframe_rejects_ambiguous_csv_columns_with_repeated_names(dataset, mock_clients, make_channel):
    """An expanded CSV column must not shift the position of the second dataset's rpm."""
    channels = [make_channel("rpm", data_source=rid) for rid in ("engine", "pump")]
    mock_clients.dataexport.export_channel_data.side_effect = [
        BytesIO(b"timestamp,rpm_left,rpm_right\n2026-01-01T00:00:00Z,100,101\n"),
        BytesIO(b"timestamp,rpm\n2026-01-01T00:00:00Z,200\n"),
    ]
    with pytest.raises(ValueError, match="single tag set"):
        datasource_to_dataframe(dataset, channels=channels, enable_gzip=False)


def test_tag_expansion_cannot_impersonate_an_empty_channel(
    dataset, mock_clients, make_channel, make_series_count_response, monkeypatch
):
    """An omitted channel still reserves its name against other channels' tag suffixes."""
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([None, 0])
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"

    @contextmanager
    def download(_, request, _stop):
        yield BytesIO(gzip.compress(b"timestamp,0_region_eu\n1,3.5\n"))

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    with pytest.raises(ValueError, match="speed_region_eu"):
        datasource_to_dataframe(dataset, channels=[make_channel("speed"), make_channel("speed_region_eu")])


@pytest.mark.parametrize(
    ("ns", "unit", "expected", "dtype"),
    [
        (1_767_225_600_000_016_000, "microseconds", 1_767_225_600_000_016, "float64"),
        (86_400_000_000_001, "picoseconds", 86_400_000_000_001_000, "object"),
        (1_767_225_600_000_000_001, "picoseconds", 1_767_225_600_000_000_001_000, "object"),
        (1_000_000_000, "seconds", 1.0, "float64"),
        (-1, "seconds", -1e-9, "float64"),
    ],
)
def test_dataframe_converts_large_relative_offsets_exactly(
    dataset, mock_clients, make_channel, make_series_count_response, monkeypatch, ns, unit, expected, dtype
):
    """Scale offsets before floating-point conversion, including picoseconds beyond int64."""
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([None, None])
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"

    @contextmanager
    def download(_, request, _stop):
        yield BytesIO(gzip.compress(f"timestamp,0,1\n{ns},1,2\n".encode()))

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    result = datasource_to_dataframe(
        dataset,
        channels=[make_channel("a"), make_channel("b")],
        start=ns,
        end=ns,
        relative_to=0,
        relative_resolution=unit,
    )
    pd.testing.assert_index_equal(
        result.index, pd.Index([expected], dtype=dtype, name="timestamp"), exact=True, check_exact=True
    )


@pytest.mark.parametrize("relative_to", [None, 2**60])
def test_dataframe_direct_sql_preserves_sparse_counters(
    relative_to, dataset, mock_clients, make_channel, make_series_count_response, make_enriched_dataset
):
    """Direct SQL keeps exact counters even with gaps, chunked Arrow bytes and a timestamp name clash."""
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([1, 1])
    mock_clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset(dataset.rid)]
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"
    catalog = [
        MagicMock(
            payload=b'{"channel":"timestamp","kinds":["INT64"],"tag_sets":1}\n'
            b'{"channel":"count","kinds":["INT64"],"tag_sets":1}'
        )
    ]
    counter = 2**60 + 1
    payload = BytesIO()
    pl.DataFrame({"ts": [-1, 0], "channel": [0, 1], "value": [counter, counter + 1]}).with_columns(
        pl.col("ts").cast(pl.Datetime("ns"))
    ).write_ipc_stream(payload)
    data = payload.getvalue()
    mock_clients.sql.Query.side_effect = [
        catalog,
        [MagicMock(payload=b'{"n":2}')],
        [MagicMock(payload=data[:13]), MagicMock(payload=data[13:])],
    ]
    result = datasource_to_dataframe(
        dataset,
        channels=[make_channel("timestamp"), make_channel("count")],
        start=-1,
        end=0,
        relative_to=relative_to,
        tags={"flight": "a"},
    )

    mock_clients.export_jobs.CreateExportJob.assert_not_called()
    _, count, read = mock_clients.sql.Query.call_args_list
    assert "LIMIT 6000001" in count.args[0].query
    for call in (count, read):
        query = call.args[0].query
        assert "FROM points_int" in query and "tags['flight'] = 'a'" in query
        assert "ts <= TIMESTAMP '1970-01-01 00:00:00" in query
    assert "LIMIT" not in read.args[0].query
    expected = pd.DataFrame(
        {"timestamp": pd.array([counter, None], dtype="Int64"), "count": pd.array([None, counter + 1], dtype="Int64")},
        index=pd.DatetimeIndex([-1, 0], dtype="datetime64[ns, UTC]", name="timestamp"),
    )
    if relative_to is not None:
        expected.index = pd.Index([-relative_to - 1, -relative_to], name="timestamp")
    pd.testing.assert_frame_equal(result, expected)


@pytest.mark.parametrize(
    ("origin", "unit", "dtype"),
    [
        (None, "nanoseconds", "datetime64[ns, UTC]"),
        (0, "nanoseconds", "int64"),
        (0, "picoseconds", "object"),
        (0, "seconds", "float64"),
    ],
)
def test_dataframe_no_matching_series(
    dataset, mock_clients, make_channel, make_series_count_response, origin, unit, dtype
):
    """An empty selection keeps its columns and requested clock without starting a job."""
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([0, 0])
    result = datasource_to_dataframe(
        dataset, channels=[make_channel("timestamp"), make_channel("b")], relative_to=origin, relative_resolution=unit
    )
    assert result.empty and result.columns.tolist() == ["timestamp", "b"]
    pd.testing.assert_index_equal(result.index, pd.Index([], dtype=dtype, name="timestamp"))
    mock_clients.export_jobs.CreateExportJob.assert_not_called()
    mock_clients.dataexport.export_channel_data.assert_not_called()


def test_dataframe_compute_keeps_string_values_and_column_order(
    dataset, mock_clients, make_channel, make_series_count_response, monkeypatch
):
    """Compute preserves literal strings, fractional offsets and an unsampled column in selection order."""
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([None, 0, None])
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"

    @contextmanager
    def download(_, request, _stop):
        assert request.HasField("compute")
        yield BytesIO(gzip.compress(b"timestamp,0,1\n0,NA,2.5\n1500000,001,3.5\n"))

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    channels = [make_channel("code", ChannelDataType.STRING), make_channel("missing"), make_channel("speed")]
    result = datasource_to_dataframe(dataset, channels=channels, relative_to=0, relative_resolution="milliseconds")
    assert result.columns.tolist() == ["code", "missing", "speed"]
    assert result["code"].tolist() == ["NA", "001"]
    assert result["missing"].isna().all()
    assert result["speed"].tolist() == [2.5, 3.5]
    pd.testing.assert_index_equal(result.index, pd.Index([0.0, 1.5], name="timestamp"))


def test_dataframe_propagates_compute_job_failure(dataset, mock_clients, make_channel, make_series_count_response):
    """Unresolved channels need compute, and a failed job cannot masquerade as an empty DataFrame."""
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([None, None])
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"
    service = mock_clients.export_jobs
    service.CreateExportJob.return_value.export_job.export_id = "compute"
    service.GetExportJob.return_value.export_job = jobs.ExportJob(
        export_id="compute", status=jobs.EXPORT_JOB_STATUS_FAILED
    )

    with pytest.raises(RuntimeError, match="EXPORT_JOB_STATUS_FAILED"):
        datasource_to_dataframe(dataset, channels=[make_channel("a"), make_channel("b")])

    assert service.CreateExportJob.call_args.args[0].HasField("compute")
    mock_clients.sql.Query.assert_not_called()
