from __future__ import annotations

import concurrent.futures
import logging
from datetime import datetime, timedelta
from threading import Thread
from typing import Any, BinaryIO, Iterator, Mapping, Sequence, cast

import polars as pl
from nominal_api import api, scout_compute_api, scout_dataexport_api

import pandas as pd
from nominal import ts
from nominal._utils import batched, reader_writer
from nominal.core._clientsbunch import ClientsBunch
from nominal.core._utils.api_types import NominalProperties
from nominal.core.channel import Channel
from nominal.core.client import NominalClient
from nominal.core.dataset import Dataset
from nominal.core.dataset_file import DatasetFile
from nominal.core.filetype import FileTypes
from nominal.protos.types.time import time_pb2
from nominal.thirdparty.polars._frames import NANOSECONDS_PER_UNIT, POLARS_TYPES
from nominal.thirdparty.polars.polars_export_handler import PolarsExportHandler, _get_exported_timestamp_channel
from nominal.ts import _AnyExportableTimestampType, _to_export_timestamp_format

logger = logging.getLogger(__name__)


def upload_dataframe_to_dataset(
    dataset: Dataset,
    df: pd.DataFrame,
    timestamp_column: str,
    timestamp_type: ts._AnyTimestampType,
    *,
    wait_until_complete: bool = True,
    file_name: str | None = None,
    tag_columns: Mapping[str, str] | None = None,
    tags: Mapping[str, str] | None = None,
) -> DatasetFile:
    """Upload a pandas dataframe to an existing dataset as if it were a gzipped-CSV file

    Args:
        dataset: Dataset to upload the dataframe to
        df: Dataframe to upload to the dataset
        timestamp_column: Column containing timestamps to use for their respective rows
        timestamp_type: Type of timestamp, e.g., epoch_seconds, iso8601, etc.
        wait_until_complete: If true, block until data has been ingested
        file_name: Upload filename for the generated CSV. An existing extension is preserved;
            otherwise .csv.gz is appended.
            If not provided, defaults to using the dataset's name
        tag_columns: Mapping of column names => tag keys to use for their respective rows.
        tags: Mapping of key-value pairs to apply uniformly as tags to all data within the dataframe.
    """

    # TODO (drake): convert to parquet if/when parquet added as library dependency
    def write_and_close(df: pd.DataFrame, w: BinaryIO) -> None:
        df.to_csv(w, compression="gzip")
        w.close()

    with reader_writer() as (reader, writer):
        # Write the dataframe to .csv.gz and upload in background thread
        t = Thread(target=write_and_close, args=(df, writer))
        t.start()

        dataset_file = dataset.add_from_io(
            reader,
            timestamp_column=timestamp_column,
            timestamp_type=timestamp_type,
            file_type=FileTypes.CSV_GZ,
            file_name=file_name,
            tag_columns=tag_columns,
            tags=tags,
        )

        # Await data upload to complete
        t.join()

        if wait_until_complete:
            dataset_file.poll_until_ingestion_completed()

        return dataset_file


def upload_dataframe(
    client: NominalClient,
    df: pd.DataFrame,
    name: str,
    timestamp_column: str,
    timestamp_type: ts._AnyTimestampType,
    description: str | None = None,
    channel_name_delimiter: str | None = None,
    *,
    wait_until_complete: bool = True,
    labels: Sequence[str] = (),
    properties: NominalProperties | None = None,
    tag_columns: Mapping[str, str] | None = None,
    tags: Mapping[str, str] | None = None,
) -> Dataset:
    """Create a dataset in the Nominal platform from a pandas.DataFrame.

    Args:
        client: Client instance to use for creating the dataset
        df: Dataframe to create a dataset from
        name: Name of the dataset to create, as well as filename for the uploaded "file".
        timestamp_column: Name of the column containing timestamp information for the dataframe
        timestamp_type: Type of the timestamp column, e.g. epoch_seconds, iso8601, etc.
        description: Description of the dataset to create
        channel_name_delimiter: Delimiter to use for folding channel view to a tree view.
        wait_until_complete: If true, wait until all data has been ingested successfully before returning
        labels: String labels to apply to the created dataset
        properties: String or numeric properties for the created dataset.
            Integers are stored as floats.
        tag_columns: Mapping of column name => tag key to apply to the respective rows of data
        tags: Mapping of key-value pairs to apply uniformly as tags to all data within the dataframe.

    Returns:
        Created dataset

    Raises:
        TypeError: If a property value is a boolean or is not a string, integer, or float.
    """
    dataset = client.create_dataset(
        name=name,
        description=description,
        labels=labels,
        properties=properties,
        prefix_tree_delimiter=channel_name_delimiter,
    )

    upload_dataframe_to_dataset(
        dataset,
        df,
        timestamp_column=timestamp_column,
        timestamp_type=timestamp_type,
        wait_until_complete=wait_until_complete,
        file_name=name,
        tag_columns=tag_columns,
        tags=tags,
    )

    return dataset


def channel_to_series(
    channel: Channel,
    start: datetime | ts.IntegralNanosecondsUTC | None = None,
    end: datetime | ts.IntegralNanosecondsUTC | None = None,
    relative_to: datetime | ts.IntegralNanosecondsUTC | None = None,
    relative_resolution: ts._LiteralTimeUnit = "nanoseconds",
    *,
    enable_gzip: bool = True,
    tags: Mapping[str, str] | None = None,
) -> pd.Series[Any]:
    """Read the channel as a pandas Series named after the channel.

    The ``timestamp`` index uses UTC even when the series is empty. Pass ``relative_to`` to
    get numeric offsets from that time in the units specified by ``relative_resolution``.

    Example:
        ```python
        s = channel_to_series(channel)
        print(s.name, "mean:", s.mean())
        ```
    """
    start_time = ts._MIN_TIMESTAMP.to_api() if start is None else ts._SecondsNanos.from_flexible(start).to_api()
    end_time = ts._MAX_TIMESTAMP.to_api() if end is None else ts._SecondsNanos.from_flexible(end).to_api()
    body = channel._get_series_values_csv(
        start_time,
        end_time,
        relative_to=relative_to,
        relative_resolution=relative_resolution,
        enable_gzip=enable_gzip,
        tags=tags,
    )
    df = pd.read_csv(body, index_col="timestamp", compression="gzip" if enable_gzip else "infer")
    if relative_to is None:
        # Exported ISO timestamps vary in fractional-second precision, so a single inferred format can't parse them.
        df.index = pd.to_datetime(df.index, format="ISO8601", utc=True)
    return df[channel.name]


def channel_to_dataframe_decimated(
    channel: Channel,
    start: str | datetime | ts.IntegralNanosecondsUTC,
    end: str | datetime | ts.IntegralNanosecondsUTC,
    *,
    buckets: int | None = None,
    resolution: int | None = None,
    tags: Mapping[str, str] | None = None,
) -> pd.DataFrame:
    """Retrieve the channel summary as a pandas.DataFrame, decimated to the given buckets or resolution.

    Specify either 1 to 10,000 buckets or a resolution. For exact tag filters, see :ref:`compute-filter-limits`.
    Resolution in picoseconds for picosecond-granularity dataset, nanoseconds otherwise.

    Only DOUBLE and INT channels are supported. Any other data type raises, either because the
    type cannot back a compute series or because the decimated response is not numeric.

    Raises:
        ValueError: If both `buckets` and `resolution` are given, or if the channel's data type
            is not DOUBLE or INT.
    """
    if buckets is not None and resolution is not None:
        raise ValueError("Either buckets or resolution should be provided")

    result = channel._decimate_request(start, end, tags=tags, buckets=buckets, resolution=resolution)

    # when there are less than 1000 points, the result is numeric
    # TODO(alkasm): why should this return differently shaped dataframes?
    if result.HasField("numeric_samples"):
        df = pd.DataFrame(
            [point.value for point in result.numeric_samples.samples],
            columns=["value"],
            index=[_to_pandas_timestamp(point.timestamp) for point in result.numeric_samples.samples],
        )
        df.index.name = "timestamp"
        return df

    if not result.HasField("numeric_buckets"):
        raise ValueError("Unexpected response from compute service, bucketed_numeric should not be None")
    df = pd.DataFrame(
        [
            (
                bucket.statistics.min if bucket.statistics.HasField("min") else None,
                bucket.statistics.max if bucket.statistics.HasField("max") else None,
                bucket.statistics.mean if bucket.statistics.HasField("mean") else None,
                bucket.statistics.count if bucket.statistics.HasField("count") else None,
                bucket.statistics.variance if bucket.statistics.HasField("variance") else None,
            )
            for bucket in result.numeric_buckets.buckets
        ],
        columns=["min", "max", "mean", "count", "variance"],
        index=[_to_pandas_timestamp(bucket.end) for bucket in result.numeric_buckets.buckets],
    )
    df.index.name = "timestamp"
    return df


def _to_pandas_timestamp(timestamp: time_pb2.Timestamp) -> pd.Timestamp:
    return pd.Timestamp(timestamp.seconds, unit="s", tz="UTC") + pd.Timedelta(timestamp.nanos, unit="ns")


def _export_index(clock: pd.DatetimeIndex, timestamp_type: _AnyExportableTimestampType) -> pd.Index:
    """Use the same index dtype for each unit, including empty exports."""
    if not isinstance(timestamp_type, ts.Relative):
        return clock

    # The Polars relative format uses floats, which round large nanosecond offsets.
    origin = ts._SecondsNanos.from_flexible(timestamp_type.start).to_nanoseconds()
    offsets = (clock - pd.Timestamp(origin, unit="ns", tz="UTC")).to_numpy(dtype="int64")
    if timestamp_type.unit == "picoseconds":
        # An offset of just 107 days exceeds int64 in picoseconds.
        return pd.Index(offsets.astype(object) * 1000, dtype=object, name="timestamp")
    if timestamp_type.unit == "nanoseconds":
        return pd.Index(offsets, name="timestamp")

    # Dividing nanoseconds as floats can turn an exact microsecond into a fraction.
    scale = int(NANOSECONDS_PER_UNIT[timestamp_type.unit])
    whole, rest = divmod(abs(offsets), scale)
    scaled = whole + rest / scale
    scaled[offsets < 0] *= -1
    return pd.Index(scaled, name="timestamp")


def _empty_dataframe(names: list[str], timestamp_type: _AnyExportableTimestampType) -> pd.DataFrame:
    """Keep the requested time axis and channel names even when there are no rows."""
    clock = pd.DatetimeIndex([], dtype="datetime64[ns, UTC]", name="timestamp")
    return pd.DataFrame(columns=names, index=_export_index(clock, timestamp_type))


def _joined_dataframe(
    frame: pl.DataFrame, names: list[str], timestamp_type: _AnyExportableTimestampType
) -> pd.DataFrame:
    """Convert one joined export without requiring PyArrow or rounding nullable integers."""
    time_column, *columns = frame.columns
    # Convert the physical clock first. Polars 1.0 can crash on timezone-aware to_numpy().
    clock = pd.to_datetime(frame[time_column].cast(pl.Int64).to_numpy(), unit="ns", utc=True).rename("timestamp")
    index = _export_index(clock, timestamp_type)

    data: dict[str, object] = {}
    for name in columns:
        values = frame[name]
        if values.dtype == pl.Int64 and values.null_count():
            # NumPy represents an integer column with gaps as floats, losing precision above 2**53.
            # Use expressions because Polars 1.34's Series.fill_null and is_null return None on Python 3.15.
            column = pl.lit(values)
            integers, missing = pl.select(
                column.fill_null(0).alias("values"), column.is_null().alias("mask")
            ).get_columns()
            data[name] = pd.arrays.IntegerArray(integers.to_numpy(), missing.to_numpy())
        else:
            data[name] = values.to_numpy()
    # The planner skips channels without data and compute can expand a name into several tagged columns.
    return pd.DataFrame(data, index=index, columns=list(dict.fromkeys([*names, *data])))


def _csv_batches(channels: Sequence[Channel], size: int) -> Iterator[tuple[Channel, ...]]:
    """Keep identically named channels in separate requests without reordering them."""
    for group in batched(channels, size):
        batch: dict[str, Channel] = {}
        for channel in group:
            if channel.name in batch:
                yield tuple(batch.values())
                batch.clear()
            batch[channel.name] = channel
        yield tuple(batch.values())


def datasource_to_dataframe(
    datasource: Dataset,
    channel_exact_match: Sequence[str] | None = None,
    channel_fuzzy_search_text: str | None = None,
    start: str | datetime | ts.IntegralNanosecondsUTC | None = None,
    end: str | datetime | ts.IntegralNanosecondsUTC | None = None,
    tags: Mapping[str, str] | None = None,
    enable_gzip: bool = True,
    *,
    channels: Sequence[Channel] | None = None,
    num_workers: int = 1,
    channel_batch_size: int = 20,
    relative_to: datetime | ts.IntegralNanosecondsUTC | None = None,
    relative_resolution: ts._LiteralTimeUnit = "nanoseconds",
) -> pd.DataFrame:
    """Read selected channels into one pandas DataFrame indexed by timestamp.

    Two or more uniquely named numeric or string channels use the Polars exporter in the
    selected workspace. It reads small stored numeric batches directly through SQL.
    Larger reads, strings and compute operations use export jobs that require object storage.
    Integer columns with gaps use pandas' nullable ``Int64`` dtype. If the SQL result exceeds
    the service size limit, the exporter retries the batch as a Parquet job. Other failures
    raise instead of returning a partial DataFrame.

    Single-channel requests and selections that include logs or repeated names use CSV.
    Channels with the same name use separate batches in request order. If a batch fails
    or returns unexpected columns, the call raises to preserve that order. Other CSV
    requests log and omit failed batches, so the result can be partial or empty.

    Args:
        datasource: The datasource to download data from
        channel_exact_match: Filter the returned channels to those whose names match all provided strings
            (case insensitive).
            For example, a channel named 'engine_turbine_rpm' would match against ['engine', 'turbine', 'rpm'],
            whereas a channel named 'engine_turbine_flowrate' would not!
        channel_fuzzy_search_text: Filters the returned channels to those whose names fuzzily match the provided
            string.
        channels: Channels to read. Overrides both name filters when supplied.
        tags: Exact tag values to match.
        start: First timestamp to include. Integers are nanoseconds since the Unix epoch.
        end: Last timestamp to include. Pass ``0`` for the Unix epoch or ``None`` for the maximum timestamp.
        enable_gzip: Compress direct CSV exports with gzip.
        num_workers: Maximum number of concurrent export requests.
        channel_batch_size: Maximum number of channels per request.
        relative_to: Return numeric offsets from this timestamp instead of UTC timestamps.
        relative_resolution: Units for the offsets. Defaults to nanoseconds.

    Returns:
        A DataFrame with a UTC timestamp index or numeric offsets when ``relative_to`` is set.
        The Polars exporter uses ``int64`` for nanoseconds, Python integers in an ``object`` index for
        picoseconds, and ``float64`` for coarser units.
        Empty results retain the requested index type and channel names.

    Raises:
        ValueError: If a joined export cannot represent the selected samples without loss,
            including when a tag-expanded name matches another requested channel or a
            repeated-name selection cannot be matched to its CSV columns.
        NominalError: If a SQL query fails or the client cannot create a job or read its status.
        TimeoutError: If a job is still pending after an hour. It can continue on the server.
        RuntimeError: If a job fails, its result cannot be downloaded, or CSV batches cannot be joined.

    Example:
        ```python
        rid = "..." # Taken from the UI or via the SDK
        dataset = client.get_dataset(rid)
        df = datasource_to_dataframe(dataset)
        print(df.head())  # Show first few rows of data
        ```
    """
    start_time = ts._MIN_TIMESTAMP if start is None else ts._SecondsNanos.from_flexible(start)
    end_time = ts._MAX_TIMESTAMP if end is None else ts._SecondsNanos.from_flexible(end)

    # Get all channels from the datasource
    if channels is None:
        channels = list(
            datasource.search_channels(
                exact_match=channel_exact_match or (),
                fuzzy_search_text=channel_fuzzy_search_text or "",
            )
        )
    elif channel_exact_match is not None or channel_fuzzy_search_text is not None:
        logger.warning(
            "'channel_exact_match' and 'channel_fuzzy_search_text' are ignored when a list of channels "
            "are provided to 'datasource_to_dataframe'."
        )

    names = [channel.name for channel in channels]
    timestamp_type = ts._to_export_timestamp_type(relative_to, relative_resolution)
    if not channels:
        logger.warning("Requested data for no columns: returning empty dataframe")
        return _empty_dataframe(names, timestamp_type)

    repeated_names = len(set(names)) != len(names)
    if not repeated_names and len(channels) > 1 and all(ch.data_type in POLARS_TYPES for ch in channels):
        # Dataset exposes only its resource protocol, but carries the originating client's full bundle.
        client = NominalClient(cast(ClientsBunch, datasource._clients))
        handler = PolarsExportHandler(client, num_workers=num_workers, channels_per_request=channel_batch_size)
        # Pandas returns one joined frame. Avoid rate sampling and empty windows over open-ended ranges.
        frames = list(
            handler.export(
                channels,
                start=start_time.to_nanoseconds(),
                end=end_time.to_nanoseconds(),
                tags=tags,
                timestamp_type="iso_8601",
                batch_duration=timedelta.max,
            )
        )
        if not frames:
            return _empty_dataframe(names, timestamp_type)
        (frame,) = frames
        return _joined_dataframe(frame, names, timestamp_type)

    def _export_channel_batch(channel_batch: tuple[Channel, ...]) -> pd.DataFrame:
        export_request = _construct_export_request(
            channel_batch,
            start_time.to_api(),
            end_time.to_api(),
            tags=tags,
            enable_gzip=enable_gzip,
            timestamp_type=timestamp_type,
        )
        export_response = cast(
            BinaryIO,
            datasource._clients.dataexport.export_channel_data(datasource._clients.auth_header, export_request),
        )
        channel_names = [ch.name for ch in channel_batch]
        batch_df = pd.read_csv(export_response, compression="gzip" if enable_gzip else "infer")
        if batch_df.empty:
            logger.warning(
                "No data found for export for channels %s from datasource %s",
                channel_names,
                datasource.rid,
            )
            return _empty_dataframe(channel_names, timestamp_type)

        time_col = _get_exported_timestamp_channel(channel_names)
        if relative_to is None:
            batch_df[time_col] = pd.to_datetime(batch_df[time_col], format="ISO8601", utc=True)
        batch_df = batch_df.set_index(time_col).rename_axis("timestamp")
        if repeated_names:
            if set(batch_df.columns) != set(channel_names):
                raise ValueError("Cannot match CSV columns to repeated channel names. Select a single tag set.")
            return batch_df[channel_names]
        return batch_df

    with concurrent.futures.ThreadPoolExecutor(max_workers=num_workers) as pool:
        df_futures = {
            pool.submit(_export_channel_batch, channel_batch): channel_batch
            for channel_batch in _csv_batches(channels, channel_batch_size)
        }

        all_dataframes = []
        for df_future, channel_batch in df_futures.items():
            ex = df_future.exception()
            if ex is not None:
                if repeated_names:
                    # Dropping a column could silently identify the next one as the wrong dataset.
                    raise ex
                logger.error(
                    "Failed exporting data for channels %s from datasource %s",
                    [ch.name for ch in channel_batch],
                    datasource.rid,
                    exc_info=ex,
                )
                continue
            else:
                all_dataframes.append(df_future.result())

    if not all_dataframes:
        logger.warning("No data found for export from datasource %s", datasource.rid)
        return _empty_dataframe(names, timestamp_type)

    try:
        return pd.concat(all_dataframes, axis=1, join="outer", sort=True)
    except Exception as ex:
        raise RuntimeError(
            "Failed to join dataframe chunks-- ensure you have properly specified the tags for your datascope"
        ) from ex


def _construct_export_request(
    channels: Sequence[Channel],
    start: api.Timestamp,
    end: api.Timestamp,
    tags: Mapping[str, str] | None,
    enable_gzip: bool,
    timestamp_type: _AnyExportableTimestampType = "iso_8601",
) -> scout_dataexport_api.ExportDataRequest:
    export_channels = [channel._to_time_domain_channel(tags=tags) for channel in channels]
    request = scout_dataexport_api.ExportDataRequest(
        channels=scout_dataexport_api.ExportChannels(
            time_domain=scout_dataexport_api.ExportTimeDomainChannels(
                channels=export_channels,
                merge_timestamp_strategy=scout_dataexport_api.MergeTimestampStrategy(
                    # only one series will be returned, so no need to merge
                    none=scout_dataexport_api.NoneStrategy(),
                ),
                output_timestamp_format=_to_export_timestamp_format(timestamp_type),
            )
        ),
        start_time=start,
        end_time=end,
        context=scout_compute_api.Context(
            dataset_references={},
            variables={},
            function_variables={},
        ),
        format=scout_dataexport_api.ExportFormat(csv=scout_dataexport_api.Csv()),
        resolution=scout_dataexport_api.ResolutionOption(
            undecimated=scout_dataexport_api.UndecimatedResolution(),
        ),
        compression=scout_dataexport_api.CompressionFormat.GZIP if enable_gzip else None,
    )
    return request
