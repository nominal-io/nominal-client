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
from nominal.thirdparty.pandas import channel_to_series, datasource_to_dataframe


@pytest.fixture
def dataset(mock_clients):
    return Dataset._from_proto(mock_clients, datasets_pb2.Dataset(rid="ds-1"))


def test_dataframe_log_messages_use_parquet(
    dataset, mock_clients, make_channel, make_series_count_response, make_enriched_dataset, monkeypatch
):
    """Stored logs preserve literal messages and a channel named timestamp."""
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([1])
    mock_clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset(dataset.rid)]
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"
    mock_clients.sql.Query.return_value = [MagicMock(payload=b'{"channel":"timestamp","kinds":["LOG"],"tag_sets":1}')]

    @contextmanager
    def download(_, request, _stop):
        assert 'message AS "value" FROM logs' in request.sql.query
        assert request.settings.file_format == jobs.EXPORT_FILE_FORMAT_PARQUET
        file = BytesIO()
        pl.DataFrame(
            {"ts": [1, 2], "channel": ["timestamp"] * 2, "value": ["NA", "001"]},
            schema_overrides={"ts": pl.Datetime("ns")},
        ).write_parquet(file)
        file.seek(0)
        yield file

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    result = datasource_to_dataframe(
        dataset, channels=[make_channel("timestamp", ChannelDataType.LOG)], enable_gzip=False
    )
    assert result.index.name == "timestamp"
    assert result.index.asi8.tolist() == [1, 2]
    assert result["timestamp"].tolist() == ["NA", "001"]


def test_overlapping_tagged_series_keep_compute_grouping(
    dataset, mock_clients, make_channel, make_series_count_response, make_enriched_dataset, monkeypatch
):
    """Both pandas APIs keep the single column returned by compute for overlapping tag sets."""
    channel = make_channel("temp")
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([2])
    mock_clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset(dataset.rid)]
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"
    mock_clients.sql.Query.return_value = [MagicMock(payload=b'{"channel":"temp","kinds":["DOUBLE"],"tag_sets":2}')]

    @contextmanager
    def download(_, request, _stop):
        assert request.compute.definition.format.HasField("arrow")
        yield pl.DataFrame({"timestamp": [1, 2, 3], "0": [2.5, 3.5, 4.5]}).write_ipc(None)

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    result = datasource_to_dataframe(dataset, channels=[channel], relative_to=0)
    assert result.index.tolist() == [1, 2, 3]
    assert result.columns.tolist() == ["temp"]
    assert result["temp"].tolist() == [2.5, 3.5, 4.5]
    pd.testing.assert_series_equal(result["temp"], channel_to_series(channel, relative_to=0))


def test_dataframe_same_name_across_datasets_preserves_selection_order(
    dataset, mock_clients, make_channel, make_series_count_response, monkeypatch
):
    """An empty middle channel and gaps in different clocks keep both counters exact and in order."""
    channels = [
        make_channel("rpm", ChannelDataType.INT, "engine"),
        make_channel("speed"),
        make_channel("rpm", ChannelDataType.INT, "pump"),
    ]
    mock_clients.datasource.batch_get_series_count.side_effect = [
        make_series_count_response([None, 0]),
        make_series_count_response([None]),
    ]
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"
    counter = 2**60 + 1

    @contextmanager
    def download(_, request, _stop):
        col = request.compute.definition.time_domain.columns[0]
        rid = col.series.numeric.channel_selection.data_source.data_source.literal
        offset = {"engine": 1, "pump": 2}[rid]
        yield pl.DataFrame({"timestamp": [offset], "0": [counter + offset]}).write_ipc(None)

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    result = datasource_to_dataframe(dataset, channels=channels, relative_to=0)
    assert result.columns.tolist() == ["rpm", "speed", "rpm"]
    assert result.index.tolist() == [1, 2]
    assert result.iloc[:, 0].dropna().tolist() == [counter + 1]
    assert result.iloc[:, 1].isna().all()
    assert result.iloc[:, 2].dropna().tolist() == [counter + 2]


def test_dataframe_does_not_shift_same_name_columns_after_failure(
    dataset, mock_clients, make_channel, make_series_count_response
):
    """A failed first group must not shift another dataset's column into its position."""
    channels = [make_channel("rpm", data_source=rid) for rid in ("engine", "pump")]
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([None])
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"
    mock_clients.export_jobs.CreateExportJob.side_effect = RuntimeError("engine failed")
    with pytest.raises(RuntimeError, match="engine failed"):
        datasource_to_dataframe(dataset, channels=channels, enable_gzip=False)


def test_dataframe_rejects_ambiguous_expansion_with_repeated_names(
    dataset, mock_clients, make_channel, make_series_count_response, monkeypatch
):
    """An expanded column must not shift the position of the second dataset's rpm."""
    channels = [make_channel("rpm", data_source=rid) for rid in ("engine", "pump")]
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([None])
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"

    @contextmanager
    def download(_, request, _stop):
        yield pl.DataFrame({"timestamp": [1], "0_left": [100], "0_right": [101]}).write_ipc(None)

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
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
        yield pl.DataFrame({"timestamp": [1], "0_region_eu": [3.5]}).write_ipc(None)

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
        yield pl.DataFrame({"timestamp": [ns], "0": [1], "1": [2]}).write_ipc(None)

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
        yield pl.DataFrame({"timestamp": [0, 1500000], "0": ["NA", "001"], "1": [2.5, 3.5]}).write_ipc(None)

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
