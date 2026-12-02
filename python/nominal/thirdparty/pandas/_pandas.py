from __future__ import annotations

import concurrent.futures
import logging
from datetime import datetime
from threading import Thread
from typing import Any, BinaryIO, Mapping, Sequence, cast

from nominal_api import api, scout_compute_api, scout_dataexport_api

import pandas as pd
from nominal import ts
from nominal._utils import batched, reader_writer
from nominal.core._utils.api_types import NominalProperties
from nominal.core.channel import Channel
from nominal.core.client import NominalClient
from nominal.core.dataset import Dataset
from nominal.core.dataset_file import DatasetFile
from nominal.core.filetype import FileTypes
from nominal.protos.types.time import time_pb2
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


_EXPORTED_TIMESTAMP_COL_NAME = "timestamp"


def _get_renamed_timestamp_column(channels: list[Channel]) -> str:
    filtered_channel_names = set([ch.name for ch in channels])

    # Handle channel names that will be renamed during export
    renamed_timestamp_col = _EXPORTED_TIMESTAMP_COL_NAME
    if _EXPORTED_TIMESTAMP_COL_NAME in filtered_channel_names:
        idx = 1
        while True:
            other_col_name = f"timestamp.{idx}"
            if other_col_name not in filtered_channel_names:
                renamed_timestamp_col = other_col_name
                break
            else:
                idx += 1

    return renamed_timestamp_col


def _channels_named(datasource: Dataset, names: Sequence[str]) -> list[Channel]:
    """The datasource's channels with exactly these names, in the given order.

    Raises:
        ValueError: If a name is not a channel of the datasource.
    """
    unique_names = list(dict.fromkeys(names))
    if not unique_names:
        # get_channels treats no names as every channel.
        return []
    found = {channel.name: channel for channel in datasource.get_channels(names=unique_names)}
    missing = [name for name in unique_names if name not in found]
    if missing:
        raise ValueError(f"No channels named {missing} in datasource {datasource.rid!r}")
    return [found[name] for name in unique_names]


def _empty_export_frame(channel_names: Sequence[str]) -> pd.DataFrame:
    """An export result with no rows: one column per channel, indexed by an empty ``timestamp`` index.

    The index is built separately rather than from a column, so a channel named ``timestamp`` keeps its column.
    """
    return pd.DataFrame({name: [] for name in channel_names}, index=pd.Index([], name=_EXPORTED_TIMESTAMP_COL_NAME))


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
    channel_names: Sequence[str] | None = None,
    num_workers: int = 1,
    channel_batch_size: int = 20,
    relative_to: datetime | ts.IntegralNanosecondsUTC | None = None,
    relative_resolution: ts._LiteralTimeUnit = "nanoseconds",
) -> pd.DataFrame:
    """Download a dataset to a pandas dataframe, optionally filtering for only specific channels of the dataset.

    Args:
        datasource: The datasource to download data from
        channel_exact_match: Filter the returned channels to those whose names match all provided strings
            (case insensitive).
            For example, a channel named 'engine_turbine_rpm' would match against ['engine', 'turbine', 'rpm'],
            whereas a channel named 'engine_turbine_flowrate' would not!
            To select several channels by their full names, use ``channel_names``.
        channel_fuzzy_search_text: Filters the returned channels to those whose names fuzzily match the provided
            string.
        channels: List of channels to fetch data for. If provided, supercedes search parameters of
            `channel_exact_match` and `channel_fuzzy_search_text`.
        channel_names: Exact names of the channels to fetch data for, as an alternative to ``channels``.
            Also supercedes the search parameters. Unlike ``channel_exact_match``, each name selects one channel.
        tags: Dictionary of tags to filter channels by
        start: The minimum data updated time to filter channels by
        end: The maximum data start time to filter channels by
        enable_gzip: If true, use gzip when exporting data from Nominal. This will almost always make export
            faster and use less bandwidth.
        num_workers: Use this many parallel processes for performing export requests against the backend. This should
            roughly be corresponding to the strength of your network connection, with 4-8 workers being more than
            sufficient to completely saturate most connections.
        channel_batch_size: Number of channels to request at a time per worker thread. Reducing this number may allow
            fetching a larger time duration (i.e., `end` - `start`), depending on how synchronized the timing is amongst
            the requested channels. This is a result of a limit of 10_000_000 unique timestamps returned per request,
            so reducing the number of channels will allow for a larger time window if channels come in at different
            times (e.g. channel A has timestamps 100, 200, 300... and channel B has timestamps 101, 201, 301, ...).
            This is particularly useful when combined with num_workers when attempting to maximally utilize a machine.
        relative_to: If provided, return timestamps relative to the given epoch time
        relative_resolution: If providing timestamps in relative time, the resolution to use

    Returns:
        A pandas dataframe whose index is the timestamp of the data, and column names match those of the selected
            channels. If no channel matches the search parameters, the dataframe has no columns and a warning is
            logged.

    Raises:
        ValueError: If both ``channels`` and ``channel_names`` are given, or a name in ``channel_names`` is not a
            channel of the datasource.

    Example:
        ```python
        rid = "..." # Taken from the UI or via the SDK
        dataset = client.get_dataset(rid)
        df = datasource_to_dataframe(dataset)
        print(df.head())  # Show first few rows of data

        df = datasource_to_dataframe(dataset, channel_names=["engine_rpm", "engine_temp"])
        ```
    """
    start_time = ts._SecondsNanos.from_flexible(start).to_api() if start else ts._MIN_TIMESTAMP.to_api()
    end_time = ts._SecondsNanos.from_flexible(end).to_api() if end else ts._MAX_TIMESTAMP.to_api()

    if channel_names is not None:
        if channels is not None:
            raise ValueError("Pass either 'channels' or 'channel_names' to 'datasource_to_dataframe', not both.")
        channels = _channels_named(datasource, channel_names)

    # Get all channels from the datasource
    if channels is None:
        channels = list(
            datasource.search_channels(
                exact_match=channel_exact_match or (),
                fuzzy_search_text=channel_fuzzy_search_text or "",
            )
        )
        if not channels and channel_exact_match and len(channel_exact_match) > 1:
            logger.warning(
                "No channel name in datasource %s contains all of %s. 'channel_exact_match' requires every string "
                "to match one channel name; to select several channels by name, pass 'channel_names' instead.",
                datasource.rid,
                list(channel_exact_match),
            )
    elif channel_exact_match is not None or channel_fuzzy_search_text is not None:
        logger.warning(
            "'channel_exact_match' and 'channel_fuzzy_search_text' are ignored when 'channels' or 'channel_names' "
            "are provided to 'datasource_to_dataframe'."
        )

    if not channels:
        logger.warning("Requested data for no columns: returning empty dataframe")
        return _empty_export_frame([])

    def _export_channel_batch(channel_batch: tuple[Channel, ...]) -> pd.DataFrame:
        export_request = _construct_export_request(
            channel_batch,
            start_time,
            end_time,
            tags=tags,
            enable_gzip=enable_gzip,
            timestamp_type=ts._to_export_timestamp_type(relative_to, relative_resolution),
        )
        export_response = cast(
            BinaryIO,
            datasource._clients.dataexport.export_channel_data(datasource._clients.auth_header, export_request),
        )
        batch_df = pd.DataFrame(pd.read_csv(export_response, compression="gzip" if enable_gzip else "infer"))
        batch_names = [ch.name for ch in channel_batch]
        if batch_df.empty:
            logger.warning(
                "No data found for export for channels %s from datasource %s",
                batch_names,
                datasource.rid,
            )
            return _empty_export_frame(batch_names)

        # The export renames its time column only when this batch has a channel named "timestamp".
        time_col = _get_renamed_timestamp_column(list(channel_batch))
        if relative_to is None:
            batch_df[time_col] = pd.to_datetime(batch_df[time_col], format="ISO8601")
        return batch_df.set_index(time_col).rename_axis(_EXPORTED_TIMESTAMP_COL_NAME)

    with concurrent.futures.ThreadPoolExecutor(max_workers=num_workers) as pool:
        df_futures = [
            (pool.submit(_export_channel_batch, channel_batch), channel_batch)
            for channel_batch in batched(channels, channel_batch_size)
        ]

        # Collect in submission order so columns follow the requested channel order.
        all_dataframes = []
        for df_future, channel_batch in df_futures:
            ex = df_future.exception()
            if ex is not None:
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
        logger.warning(f"No data found for export from datasource {datasource.rid}")
        return _empty_export_frame([ch.name for ch in channels])

    try:
        result_df = pd.concat(all_dataframes, axis=1, join="outer", sort=True)
    except Exception as ex:
        raise RuntimeError(
            "Failed to join dataframe chunks-- ensure you have properly specified the tags for your datascope"
        ) from ex

    return result_df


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
