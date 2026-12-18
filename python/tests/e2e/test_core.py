"""End-to-end tests for mutation operations and data retrieval on datasets, runs, and attachments.

Covers:
  - Updating metadata (name, description, properties, labels) on datasets, runs, and attachments
  - Updating a run's time window (start/end)
  - Uploading multiple CSV files to a single dataset
  - Linking datasources and attachments to runs/assets, then reading them back
  - Reading channel data via the pandas integration (single-channel and full-dataset retrieval)
  - Downloading a dataset file to disk via MultipartFileDownloader and verifying byte-identical content
  - Creating channels on a datasource via add_channel and batch_add_channels
  - Upserting channels on a datasource via batch_update_or_create_channels
  - Setting dataset retention policies and managing retention exemptions, including those created by locking a run

The `ingested_dataset` fixture is session-scoped (defined in conftest.py): one shared dataset is
created at the start of the session and reused by all read-only channel/pandas tests, avoiding
redundant ingest round-trips for each test.
"""

from __future__ import annotations

from datetime import timedelta
from io import BytesIO
from pathlib import Path
from time import monotonic, sleep
from typing import Callable
from uuid import uuid4

import pandas as pd
import pytest

from nominal.core import NominalClient
from nominal.core.channel import ChannelDataType, CreateChannelRequest
from nominal.core.dataset import Dataset
from nominal.core.retention import KeepForever, KeepUntilExpiry
from nominal.exceptions import NominalFailedPreconditionError, NominalPermissionDeniedError
from nominal.thirdparty.pandas import channel_to_series, datasource_to_dataframe
from nominal.ts import _SecondsNanos
from tests.e2e import DefaultBackedDatasets, _create_random_start_end

ArchiveFn = Callable[[object], None]

# Microsecond-aligned: the server stores exemption bounds at microsecond precision, so finer values come back rounded.
EXEMPTION_START_NANOS = 1_700_000_000_123_456_000
EXEMPTION_END_NANOS = 1_700_000_100_987_654_000

DATASET_REF = "dataset-ref"
VIDEO_REF = "video-ref"


def test_update_dataset(client: NominalClient, archive: ArchiveFn):
    """Calling `dataset.update()` mutates name, description, properties, and labels in-place."""
    name = f"dataset-{uuid4()}"
    desc = f"core test to update a dataset {uuid4()}"

    ds = client.create_dataset(name, description=desc)
    archive(ds)

    new_name = name + "-updated"
    new_desc = desc + "-updated"
    new_props = {"key": "value"}
    new_labels = ["label"]
    ds.update(name=new_name, description=new_desc, properties=new_props, labels=new_labels)

    assert ds.name == new_name
    assert ds.description == new_desc
    assert ds.properties == new_props
    assert ds.labels == tuple(new_labels)


def test_update_run(client: NominalClient, archive: ArchiveFn):
    """Calling `run.update()` mutates all mutable fields, including the start/end time window."""
    title = f"run-{uuid4()}"
    desc = f"core test to update a run {uuid4()}"
    start, end = _create_random_start_end()
    run = client.create_run(title, start, end, description=desc)
    archive(run)

    # Verify initial state before updating
    assert run.name == title
    assert run.description == desc
    assert len(run.properties) == 0
    assert len(run.labels) == 0
    assert run.start == _SecondsNanos.from_datetime(start).to_nanoseconds()
    assert run.end == _SecondsNanos.from_datetime(end).to_nanoseconds()

    new_name = title + "-updated"
    new_desc = desc + "-updated"
    new_props = {"key": "value", "mass_kg": 12.5}
    new_labels = ["label"]
    # Shrink the time window by 1 second on each side to confirm timestamps are updated
    new_start = start + timedelta(seconds=1)
    new_end = end - timedelta(seconds=1)

    run.update(
        name=new_name,
        description=new_desc,
        properties=new_props,
        labels=new_labels,
        start=new_start,
        end=new_end,
    )

    assert run.name == new_name
    assert run.description == new_desc
    assert run.properties == new_props
    assert run.labels == tuple(new_labels)
    assert run.start == _SecondsNanos.from_datetime(new_start).to_nanoseconds()
    assert run.end == _SecondsNanos.from_datetime(new_end).to_nanoseconds()


def test_add_dataset_to_run_and_list_datasets(client: NominalClient, archive: ArchiveFn):
    """Linking a dataset to a run with a custom ref-name is reflected in `run.list_datasets()`."""
    ds = client.create_dataset(f"dataset-{uuid4()}")
    archive(ds)

    run = client.create_run(f"run-{uuid4()}", *_create_random_start_end())
    archive(run)

    ref_name = f"ref-name-{uuid4()}"
    run.add_dataset(ref_name, ds)

    ds_list = run.list_datasets()
    assert len(ds_list) == 1
    ref_name2, ds2 = ds_list[0]
    assert ref_name2 == ref_name
    assert ds2.rid == ds.rid


def test_add_dataset_to_run_and_get_by_ref_name(client: NominalClient, archive: ArchiveFn) -> None:
    """Link a dataset to a run and retrieve it by ref name.

    Args:
        client: Authenticated Nominal client used to create e2e resources.
        archive: Cleanup helper that archives created resources after the test.

    Returns:
        None.
    """
    tag = uuid4().hex
    dataset = client.create_dataset(f"dataset-{tag}")
    archive(dataset)

    run = client.create_run(f"run-{tag}", *_create_random_start_end())
    archive(run)

    run.add_dataset(DATASET_REF, dataset)

    assert run.get_dataset(DATASET_REF).rid == dataset.rid


def test_add_video_to_run_and_get_by_ref_name(client: NominalClient, archive: ArchiveFn) -> None:
    """Link a video to a run and retrieve it by ref name.

    Args:
        client: Authenticated Nominal client used to create e2e resources.
        archive: Cleanup helper that archives created resources after the test.

    Returns:
        None.
    """
    tag = uuid4().hex
    video = client.create_video(f"video-{tag}")
    archive(video)

    run = client.create_run(f"run-{tag}", *_create_random_start_end())
    archive(run)

    run.add_video(VIDEO_REF, video)

    assert run.get_video(VIDEO_REF).rid == video.rid


def test_add_csv_to_dataset(default_backed_datasets: DefaultBackedDatasets):
    """Uploading two separate CSV files to the same dataset both ingest successfully."""
    assert len(list(default_backed_datasets.two_files.list_files())) == 2


def test_update_attachment(client: NominalClient, csv_data, archive: ArchiveFn):
    """Calling `attachment.update()` mutates name, description, properties, and labels in-place."""
    at_name = f"attachment-{uuid4()}"
    at_desc = f"core test to update an attachment {uuid4()}"

    at = client.create_attachment_from_io(BytesIO(csv_data), at_name, description=at_desc)
    archive(at)

    new_name = at_name + "-updated"
    new_desc = at_desc + "-updated"
    new_props = {"key": "value"}
    new_labels = ["label"]
    at.update(name=new_name, description=new_desc, properties=new_props, labels=new_labels)

    assert at.name == new_name
    assert at.description == new_desc
    assert at.properties == new_props
    assert at.labels == tuple(new_labels)


def test_add_attachment_to_run_and_list_attachments(client: NominalClient, csv_data, archive: ArchiveFn):
    """Attaching a file to a run is reflected in `run.list_attachments()`; byte contents are preserved."""
    at = client.create_attachment_from_io(BytesIO(csv_data), f"attachment-{uuid4()}")
    archive(at)

    run = client.create_run(f"run-{uuid4()}", *_create_random_start_end())
    archive(run)

    run.add_attachments([at])

    at_list = run.list_attachments()
    assert len(at_list) == 1
    at2 = at_list[0]
    assert at2.rid == at.rid != ""
    assert at2.name == at.name
    assert at2.properties == at.properties == {}
    assert at2.labels == at.labels == ()
    assert at2.get_contents().read() == at.get_contents().read() == csv_data


def test_get_channel(ingested_dataset: Dataset):
    """Fetching a channel by name returns correct metadata: data type, unit, and description."""
    c = ingested_dataset.get_channel("temperature")
    assert c.name == "temperature"
    assert c.data_source == ingested_dataset.rid
    assert c.data_type == ChannelDataType.DOUBLE
    assert c.unit is None
    assert c.description is None


@pytest.fixture(scope="module")
def exportable_dataset(ingested_dataset: Dataset) -> Dataset:
    """Wait once for the export service to see the ingested CSV before testing pandas conversions."""
    deadline = monotonic() + 90
    while datasource_to_dataframe(ingested_dataset).empty:
        if monotonic() >= deadline:
            pytest.fail(f"Dataset {ingested_dataset.rid} still exported zero rows 90 seconds after ingestion")
        sleep(1)
    return ingested_dataset


def test_compute_series_stability_filter(client: NominalClient, exportable_dataset: Dataset, csv_data: bytes):
    """A filter that requires general compute preserves every reading in a stable interval."""
    nc = pytest.importorskip("nominal.compute")
    from nominal.experimental.compute_as_code import compute_series

    temperature = nc.NumericSeries.Reference("temperature")
    stable = temperature.stability_ranges_absolute(5.0, nc.Duration.Seconds(120))
    result = compute_series(
        client, temperature.filter_within(stable), {"temperature": exportable_dataset.get_channel("temperature")}
    )

    expected = pd.read_csv(BytesIO(csv_data), index_col="timestamp", parse_dates=["timestamp"])["temperature"]
    assert result.index.equals(expected.index)
    assert result.tolist() == expected.tolist()


def test_get_channel_pandas(exportable_dataset: Dataset, csv_data):
    """Converting a channel to a pandas Series produces values identical to the original CSV."""
    c = exportable_dataset.get_channel("temperature")
    s = channel_to_series(c)
    assert s.name == c.name == "temperature"
    assert s.index.name == "timestamp"
    assert s.dtype == "float64"

    # Parse the reference CSV with matching dtype and index for a direct comparison
    df = pd.read_csv(
        BytesIO(csv_data), parse_dates=["timestamp"], index_col="timestamp", dtype={"temperature": "float64"}
    )
    assert s.equals(df["temperature"])


def test_get_dataset_pandas(exportable_dataset: Dataset, csv_data):
    """Converting a full dataset to a DataFrame matches the original CSV; channel_exact_match filters columns."""
    expected_data = pd.read_csv(BytesIO(csv_data), index_col="timestamp", parse_dates=["timestamp"])
    for col in expected_data.columns:
        expected_data[col] = expected_data[col].astype(float)

    df = datasource_to_dataframe(exportable_dataset)
    df_sorted = df.reindex(expected_data.columns, axis=1)
    pd.testing.assert_frame_equal(df_sorted, expected_data)

    # channel_exact_match filters to channels whose names contain ALL listed substrings;
    # "relative" AND "minutes" matches only "relative_minutes"
    df2 = datasource_to_dataframe(exportable_dataset, channel_exact_match=["relative", "minutes"])
    pd.testing.assert_frame_equal(df2, expected_data[["relative_minutes"]])


def test_get_or_create_dataset_creates_and_returns_idempotently(client: NominalClient, archive: Callable[..., None]):
    """get_or_create_dataset creates a dataset on first call and returns the same one on subsequent calls."""
    asset = client.create_asset(f"asset-{uuid4()}")
    archive(asset)

    scope_name = "primary"
    ds1 = asset.get_or_create_dataset(scope_name, name=f"dataset-{uuid4()}")
    archive(ds1)

    ds2 = asset.get_or_create_dataset(scope_name)
    assert ds1.rid == ds2.rid


def test_get_or_create_dataset_with_series_tags_creates_and_returns_idempotently(
    client: NominalClient,
    archive: Callable[..., None],
):
    """get_or_create_dataset with series_tags creates a scoped dataset and returns it on repeated calls
    with matching tags.
    """
    asset = client.create_asset(f"asset-{uuid4()}")
    archive(asset)

    scope_name = "tagged-scope"
    tags = {"vehicle": "test-car", "run_type": "nominal"}

    ds1 = asset.get_or_create_dataset(scope_name, name=f"dataset-{uuid4()}", series_tags=tags)
    archive(ds1)

    ds2 = asset.get_or_create_dataset(scope_name, series_tags=tags)
    assert ds1.rid == ds2.rid


def test_get_or_create_dataset_raises_on_tag_mismatch(client: NominalClient, archive: Callable[..., None]):
    """get_or_create_dataset raises ValueError if the existing datascope has different series_tags."""
    asset = client.create_asset(f"asset-{uuid4()}")
    archive(asset)

    scope_name = "tagged-scope"
    ds = asset.get_or_create_dataset(scope_name, name=f"dataset-{uuid4()}", series_tags={"env": "prod"})
    archive(ds)

    with pytest.raises(ValueError, match="datascope already exists"):
        asset.get_or_create_dataset(scope_name, series_tags={"env": "staging"})


def test_add_dataset_to_asset_and_get_by_scope_name(client: NominalClient, archive: ArchiveFn) -> None:
    """Link a dataset to an asset and retrieve it by data-scope name.

    Args:
        client: Authenticated Nominal client used to create e2e resources.
        archive: Cleanup helper that archives created resources after the test.

    Returns:
        None.
    """
    tag = uuid4().hex
    asset = client.create_asset(f"asset-{tag}")
    archive(asset)
    dataset = client.create_dataset(f"dataset-{tag}")
    archive(dataset)

    asset.add_dataset(DATASET_REF, dataset)

    assert asset.get_dataset(DATASET_REF).rid == dataset.rid


def test_add_video_to_asset_and_get_by_scope_name(client: NominalClient, archive: ArchiveFn) -> None:
    """Link a video to an asset and retrieve it by data-scope name.

    Args:
        client: Authenticated Nominal client used to create e2e resources.
        archive: Cleanup helper that archives created resources after the test.

    Returns:
        None.
    """
    tag = uuid4().hex
    asset = client.create_asset(f"asset-{tag}")
    archive(asset)
    video = client.create_video(f"video-{tag}")
    archive(video)

    asset.add_video(VIDEO_REF, video)

    assert asset.get_video(VIDEO_REF).rid == video.rid


def test_download_dataset_file_roundtrips_to_disk(ingested_dataset: Dataset, csv_data: bytes, tmp_path: Path) -> None:
    """Downloading the shared ingested CSV produces byte-identical content on disk."""
    (dataset_file,) = ingested_dataset.list_files()
    output_path = dataset_file.download(tmp_path)

    assert output_path.exists()
    assert output_path.read_bytes() == csv_data


def test_add_channel(client: NominalClient, archive: ArchiveFn) -> None:
    """add_channel creates a channel on the datasource that is retrievable by name."""
    ds = client.create_dataset(f"dataset-{uuid4()}")
    archive(ds)

    channel = ds.add_channel(name="velocity", data_type=ChannelDataType.DOUBLE, description="speed", unit="m/s")

    assert channel.name == "velocity"
    assert channel.data_type == ChannelDataType.DOUBLE
    assert channel.description == "speed"
    assert channel.unit == "m/s"


def test_batch_add_channels(client: NominalClient, archive: ArchiveFn) -> None:
    """batch_add_channels creates all channels and returns them with no missing entries."""
    ds = client.create_dataset(f"dataset-{uuid4()}")
    archive(ds)

    requests = [
        CreateChannelRequest(name="velocity", data_type=ChannelDataType.DOUBLE, unit="m/s"),
        CreateChannelRequest(name="temperature", data_type=ChannelDataType.DOUBLE, unit="degC"),
        CreateChannelRequest(name="status", data_type=ChannelDataType.STRING, description="system status"),
    ]
    result = ds.batch_add_channels(requests)

    assert result.missing == []
    channels = {ch.name: ch for ch in result.channels}
    assert set(channels) == {"velocity", "temperature", "status"}
    assert channels["velocity"].unit == "m/s"
    assert channels["temperature"].unit == "degC"
    assert channels["status"].description == "system status"


def test_batch_update_or_create_channels(client: NominalClient, archive: ArchiveFn) -> None:
    """batch_update_or_create_channels updates existing channels in place, preserves unsupplied fields,
    and creates new channels in the same call.
    """
    ds = client.create_dataset(f"dataset-{uuid4()}")
    archive(ds)

    seed = ds.batch_add_channels(
        [
            CreateChannelRequest(name="velocity", data_type=ChannelDataType.UINT, unit="m/s"),
            CreateChannelRequest(name="gyro", data_type=ChannelDataType.DOUBLE_ARRAY, description="gyro xyz"),
        ]
    )
    assert seed.missing == []

    result = ds.batch_update_or_create_channels(
        [
            # Existing channel: unit changed in place
            CreateChannelRequest(name="velocity", data_type=ChannelDataType.UINT, unit="km/h"),
            # Existing channel: description not supplied, so the existing value is preserved
            CreateChannelRequest(name="gyro", data_type=ChannelDataType.DOUBLE_ARRAY),
            # New channel: created fresh
            CreateChannelRequest(name="temperature", data_type=ChannelDataType.DOUBLE, unit="degC"),
        ]
    )

    assert result.missing == []
    channels = {ch.name: ch for ch in result.channels}
    assert set(channels) == {"velocity", "gyro", "temperature"}
    assert channels["velocity"].unit == "km/h"
    assert channels["gyro"].description == "gyro xyz"
    assert channels["gyro"].data_type == ChannelDataType.DOUBLE_ARRAY
    assert channels["temperature"].unit == "degC"


def _create_retention_dataset(client: NominalClient, archive: ArchiveFn) -> Dataset:
    """Create a dataset, skipping the test unless the client may change dataset retention.

    Retention changes need organization admin access and dataset retention to be enabled for the organization.
    """
    ds = client.create_dataset(f"dataset-retention-{uuid4()}")
    archive(ds)
    try:
        ds.upsert_retention_exemption("e2e-probe", EXEMPTION_START_NANOS, EXEMPTION_END_NANOS)
    except (NominalPermissionDeniedError, NominalFailedPreconditionError) as error:
        pytest.skip(f"Retention changes are not allowed for this client: {error}")
    ds.delete_retention_exemption("e2e-probe")
    return ds


def test_dataset_retention_policy_roundtrip(client: NominalClient, archive: ArchiveFn):
    """A dataset's retention policy can be set to an expiry and cleared back to keeping data forever."""
    ds = _create_retention_dataset(client, archive)
    assert ds.retention_policy == KeepForever()

    ds.set_retention_policy(KeepUntilExpiry(expiry_days=3650))
    ds.refresh()
    assert ds.retention_policy == KeepUntilExpiry(expiry_days=3650)

    ds.set_retention_policy(None)
    ds.refresh()
    assert ds.retention_policy == KeepForever()


def test_dataset_retention_exemption_roundtrip(client: NominalClient, archive: ArchiveFn):
    """An exemption is stored with its bounds, replaced by upserting its source ID, and deleted by it."""
    ds = _create_retention_dataset(client, archive)

    stored = ds.upsert_retention_exemption(
        "e2e-manual", EXEMPTION_START_NANOS, EXEMPTION_END_NANOS, description="manual exemption"
    )
    assert (stored.source_id, stored.start, stored.end) == ("e2e-manual", EXEMPTION_START_NANOS, EXEMPTION_END_NANOS)
    assert ds.list_retention_exemptions(EXEMPTION_START_NANOS, EXEMPTION_END_NANOS) == [stored]
    assert stored.description == "manual exemption"

    ds.upsert_retention_exemption("e2e-manual", EXEMPTION_START_NANOS, EXEMPTION_END_NANOS - 1_000_000_000)
    (replaced,) = ds.list_retention_exemptions(EXEMPTION_START_NANOS, EXEMPTION_END_NANOS)
    assert replaced.end == EXEMPTION_END_NANOS - 1_000_000_000

    ds.delete_retention_exemption("e2e-manual")
    assert ds.list_retention_exemptions(EXEMPTION_START_NANOS, EXEMPTION_END_NANOS) == []


def test_lock_run_creates_and_unlock_removes_dataset_exemptions(client: NominalClient, archive: ArchiveFn):
    """Locking a run exempts its asset's datasets over the run's time range, with the run's RID as the source ID."""
    ds = _create_retention_dataset(client, archive)
    asset = client.create_asset(f"asset-retention-{uuid4()}")
    archive(asset)
    asset.add_dataset("primary", ds)
    start, end = _create_random_start_end()
    run = client.create_run(f"run-retention-{uuid4()}", start, end, assets=[asset])
    archive(run)
    assert not run.is_locked
    # The window is widened by a second so the assertions don't depend on bound-inclusive overlap rules.
    window_start = _SecondsNanos.from_datetime(start - timedelta(seconds=1)).to_nanoseconds()
    window_end = _SecondsNanos.from_datetime(end + timedelta(seconds=1)).to_nanoseconds()

    run.lock()
    run.refresh()
    assert run.is_locked
    (exemption,) = ds.list_retention_exemptions(window_start, window_end)
    assert exemption.source_id == run.rid
    assert exemption.start == _SecondsNanos.from_datetime(start).to_nanoseconds()
    assert exemption.end == _SecondsNanos.from_datetime(end).to_nanoseconds()

    run.unlock()
    run.refresh()
    assert not run.is_locked
    assert ds.list_retention_exemptions(window_start, window_end) == []
