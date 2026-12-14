from contextlib import contextmanager
from io import BytesIO
from unittest.mock import MagicMock

import pandas as pd
import polars as pl
import pytest

from nominal.core.dataset import Dataset
from nominal.protos.datasets.v1 import datasets_pb2
from nominal.protos.exportjobs.v1 import export_jobs_pb2 as jobs
from nominal.thirdparty.pandas import datasource_to_dataframe


@pytest.fixture
def dataset(mock_clients):
    return Dataset._from_proto(mock_clients, datasets_pb2.Dataset(rid="ds-1"))


@pytest.mark.parametrize("relative_to", [None, 2**60])
def test_dataframe_parquet_preserves_sparse_counters(
    relative_to, dataset, mock_clients, make_channel, make_series_count_response, make_enriched_dataset, monkeypatch
):
    """Two stored channels share a Parquet job and keep exact counters even with gaps and a timestamp name clash."""
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([1, 1])
    mock_clients.catalog.get_enriched_datasets.return_value = [make_enriched_dataset(dataset.rid)]
    mock_clients.resolve_default_workspace_rid.return_value = "workspace"
    mock_clients.sql.Query.return_value = [
        MagicMock(
            payload=b'{"channel":"timestamp","kinds":["INT64"],"tag_sets":1}\n'
            b'{"channel":"count","kinds":["INT64"],"tag_sets":1}'
        )
    ]
    counter = 2**60 + 1
    payload = BytesIO()
    pl.DataFrame({"ts": [-1, 0], "channel": ["timestamp", "count"], "value": [counter, counter + 1]}).with_columns(
        pl.col("ts").cast(pl.Datetime("ns"))
    ).write_parquet(payload)

    requests = []

    @contextmanager
    def download(_, request, _stop):
        requests.append(request)
        payload.seek(0)
        yield payload

    monkeypatch.setattr("nominal.thirdparty.polars.polars_export_handler.download_export", download)
    result = datasource_to_dataframe(
        dataset,
        channels=[make_channel("timestamp"), make_channel("count")],
        start=-1,
        end=0,
        relative_to=relative_to,
        tags={"flight": "a"},
    )

    (request,) = requests
    assert request.settings.file_format == jobs.EXPORT_FILE_FORMAT_PARQUET
    assert "FROM points_int" in request.sql.query and "tags['flight'] = 'a'" in request.sql.query
    assert "ts <= TIMESTAMP '1970-01-01 00:00:00" in request.sql.query
    expected = pd.DataFrame(
        {"timestamp": pd.array([counter, None], dtype="Int64"), "count": pd.array([None, counter + 1], dtype="Int64")},
        index=pd.DatetimeIndex([-1, 0], dtype="datetime64[ns, UTC]", name="timestamp"),
    )
    if relative_to is not None:
        expected.index = pd.Index([-relative_to - 1, -relative_to], name="timestamp")
    pd.testing.assert_frame_equal(result, expected)


def test_dataframe_no_matching_series(dataset, mock_clients, make_channel, make_series_count_response):
    """A multi-channel selection with no matching data keeps its columns and creates no jobs."""
    mock_clients.datasource.batch_get_series_count.return_value = make_series_count_response([0, 0])
    result = datasource_to_dataframe(dataset, channels=[make_channel("a"), make_channel("b")])
    assert result.empty and result.columns.tolist() == ["a", "b"]
    assert result.index.name == "timestamp"
    mock_clients.export_jobs.CreateExportJob.assert_not_called()
    mock_clients.dataexport.export_channel_data.assert_not_called()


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
