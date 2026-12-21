"""Decode export files and assemble caller-visible Polars frames.

Every frame built here keeps time as integer nanoseconds since the Unix epoch in a column named
by the caller. Joining and concatenation happen on those integers so nearby samples never merge.
`format_time_col` converts the column to the requested representation as the last step.
"""

import itertools
import logging
from collections.abc import Mapping, Sequence
from typing import BinaryIO

import polars as pl
from nominal.core.channel import Channel, ChannelDataType
from nominal.ts import Epoch, Iso8601, Relative, _AnyExportableTimestampType, _SecondsNanos, _to_typed_timestamp_type

logger = logging.getLogger(__name__)

POLARS_TYPES = {
    ChannelDataType.INT: pl.Int64,
    ChannelDataType.DOUBLE: pl.Float64,
    ChannelDataType.STRING: pl.String,
    ChannelDataType.LOG: pl.String,
}
"""Column type for each exportable channel type. Channels of any other type are not exported."""


def format_time_col(df: pl.DataFrame, time_col: str, timestamp_type: _AnyExportableTimestampType) -> pl.DataFrame:
    """Convert integer nanoseconds to the requested type: UTC datetimes for ISO 8601, otherwise ``Float64``."""
    timestamp = _to_typed_timestamp_type(timestamp_type)
    nanos = pl.col(time_col)
    if isinstance(timestamp, Iso8601):
        value = nanos.cast(pl.Datetime("ns", "UTC"))
    elif isinstance(timestamp, (Epoch, Relative)):
        if isinstance(timestamp, Relative):
            nanos = nanos - _SecondsNanos.from_flexible(timestamp.start).to_nanoseconds()
        ns_per_unit = {
            "picoseconds": 0.001,
            "nanoseconds": 1,
            "microseconds": 1_000,
            "milliseconds": 1_000_000,
            "seconds": 1e9,
            "minutes": 60e9,
            "hours": 3600e9,
            "days": 86400e9,
        }
        value = nanos.cast(pl.Float64) / ns_per_unit[timestamp.unit]
    else:
        raise ValueError(f"Unsupported export timestamp type: {timestamp_type!r}")
    return df.with_columns(value.alias(time_col))


def _native_clock_frames(points: pl.DataFrame, names: Sequence[str], time_col: str) -> list[pl.DataFrame]:
    """Group raw columns with identical nanosecond timestamps within this job and window."""
    if len(names) == 1:
        return [points.select(pl.col("ts").dt.epoch("ns").alias(time_col), pl.col("value").alias(names[0]))]
    # SQL orders samples by time. Grouping on the entire timestamp list also
    # distinguishes clocks with the same rate and endpoints but different interior samples.
    channels = points.group_by("channel").agg(pl.col("ts").dt.epoch("ns"), "value")
    clocks = channels.group_by("ts").agg("channel", "value")
    frames = []
    for i in range(clocks.height):
        samples = clocks["value"][i]
        values = {name: samples[j].alias(name) for j, name in enumerate(clocks["channel"][i])}
        columns = [values[name] for name in names if name in values]
        frames.append(pl.DataFrame([clocks["ts"][i].alias(time_col), *columns]))
    return frames


def _cast_values(values: pl.Series, dtype: type[pl.DataType], channel: str) -> pl.Series:
    """Warn on rounding or truncation, but never replace an unconvertible sample with a null."""
    if values.dtype == dtype:
        return values
    if not (values.dtype.is_numeric() and dtype.is_numeric()):
        return values.cast(dtype)

    converted = values.cast(dtype, strict=False)
    if converted.null_count() > values.null_count():
        raise ValueError(f"Channel {channel!r} contains values that cannot be converted to {dtype}")
    if not converted.cast(values.dtype, strict=False).equals(values):
        logger.warning("Channel %r lost precision converting from %s to %s", channel, values.dtype, dtype)
    return converted


def _restore_numeric_values(points: pl.DataFrame, channel: str) -> pl.DataFrame:
    """Keep integer-only samples as Int64 and use Float64 for a mix of integers and floats."""
    integers = points["integer_value"]
    if points["value"].null_count() == points.height:
        return points.drop("value").rename({"integer_value": "value"})
    if integers.null_count() != points.height:
        points = points.with_columns(pl.coalesce("value", _cast_values(integers, pl.Float64, channel)).alias("value"))
    return points.drop("integer_value")


def _wide_frame(df: pl.DataFrame, time_col: str, schema: Mapping[str, type[pl.DataType] | pl.DataType]) -> pl.DataFrame:
    """Retain requested columns without samples, followed by any tag-expanded compute columns."""
    present = set(df.columns)
    missing = [pl.lit(None, dtype=dtype).alias(name) for name, dtype in schema.items() if name not in present]
    extra = [col for col in df.columns if col != time_col and col not in schema]
    # Index by literal names. select() interprets "*" and "^...$" as selectors.
    return df.with_columns(missing)[[time_col, *schema, *extra]].sort(time_col)


def read_raw_frames(
    file: BinaryIO, channels: Sequence[Channel], time_col: str, joined: bool, mixed_numeric: bool
) -> list[pl.DataFrame]:
    """Turn one raw SQL result into frames with one column per channel.

    Args:
        file: Parquet file of long-format samples, as selected by `raw_export_query`.
        channels: Channels the job requested, all from one dataset.
        time_col: Name for the integer nanosecond timestamp column.
        joined: If True, return one frame holding every requested channel, with nulls where a
            channel has no sample. If False, return one frame per distinct set of sample times,
            holding only channels that have samples.
        mixed_numeric: Whether the file carries the extra ``integer_value`` column of a channel
            stored as both integers and floats.

    Raises:
        ValueError: If a joined result has two samples for the same channel and timestamp.
    """
    names = [ch.name for ch in channels]
    columns = None
    if not joined and len(names) == 1:
        columns = ["ts", "value", "integer_value"] if mixed_numeric else ["ts", "value"]
    points = pl.read_parquet(file, columns=columns)
    if points.is_empty():
        if not joined:
            return []
        dtype = (
            POLARS_TYPES[channels[0].data_type]
            if mixed_numeric and channels[0].data_type is not None
            else points.schema["value"]
        )
        return [pl.DataFrame(schema={time_col: pl.Int64, **dict.fromkeys(names, dtype)})]
    if mixed_numeric:
        points = _restore_numeric_values(points, names[0])
    if not joined:
        return _native_clock_frames(points, names, time_col)
    # Use the caller-safe timestamp name before pivoting a channel named "ts".
    long = points.with_columns(pl.col("ts").dt.epoch("ns").alias(time_col))
    try:
        wide = long.pivot(on="channel", index=time_col, values="value")
    except pl.exceptions.ComputeError as error:
        # A wide frame has one cell per channel and timestamp, so Polars rejects repeated samples.
        raise ValueError(
            "A channel has several samples at the same timestamp, which a joined frame cannot hold. "
            "Use join_batches=False."
        ) from error
    return [_wide_frame(wide, time_col, dict.fromkeys(names, points.schema["value"]))]


def read_compute_frames(
    file: BinaryIO,
    channels: Mapping[str, Channel],
    time_col: str,
    joined: bool,
    reserved_names: frozenset[str] = frozenset(),
) -> list[pl.DataFrame]:
    """Turn one compute result into a single typed frame, or no frame for an empty unjoined result.

    Args:
        file: Arrow IPC file whose columns are named by the keys of ``channels``. A channel that
            matched several series has one column per series, named ``<key>_<tag values>``.
        channels: Requested channels keyed by their column name in the file.
        time_col: Name for the integer nanosecond timestamp column.
        joined: Whether an empty result should still yield a frame with the requested columns.
        reserved_names: Names a tag expansion cannot use, even if they are absent from this job.

    Raises:
        ValueError: If a per-series column would take the name of another requested channel
            or a numeric value cannot be converted to the reported type.
    """
    schema = {ch.name: POLARS_TYPES[ch.data_type] for ch in channels.values() if ch.data_type is not None}
    frame = pl.read_ipc(file, memory_map=False)
    if frame.is_empty():
        return [pl.DataFrame(schema={time_col: pl.Int64, **schema})] if joined else []
    columns = [frame["timestamp"].alias(time_col)]
    for column in frame.columns:
        if column == "timestamp":
            continue
        # Compute appends tag values to the wire ID, including for channel names that contain underscores.
        wire_name, separator, tags = column.partition("_")
        name = channels[wire_name].name
        output_name = name + separator + tags
        if separator and (output_name in schema or output_name in reserved_names):
            raise ValueError(f"Tag-expanded column {output_name!r} matches a requested channel name")
        columns.append(_cast_values(frame[column], schema[name], output_name).alias(output_name))
    return [_wide_frame(pl.DataFrame(columns), time_col, schema)]


def join_window(results: Sequence[tuple[str | None, list[pl.DataFrame]]], time_col: str) -> pl.DataFrame:
    """Combine every job result of one output window into a single frame sorted by time.

    Args:
        results: Job results in submission order. Each pairs the job's frames with its channel
            name when the job exported exactly one channel, or None otherwise. Consecutive results
            for the same channel are time slices of it and are stacked. All other frames are
            outer-joined on the timestamp.
        time_col: Name of the integer nanosecond timestamp column shared by every frame.

    Raises:
        ValueError: If two jobs return the same column.
    """
    groups = []
    # The planner submits each channel's time slices consecutively. Multi-channel jobs
    # can return both SQL and compute frames, which must be joined on time.
    for name, jobs in itertools.groupby(results, key=lambda item: item[0]):
        frames = [frame for _, batch in jobs for frame in batch]
        if name is None or len(frames) == 1:
            groups.extend(frames)
            continue
        if {f.schema[name] for f in frames} == {pl.Int64, pl.Float64}:
            # An empty or all-null float slice must not force a loss of integer precision.
            has_float = any(f[name].dtype == pl.Float64 and f[name].count() for f in frames)
            dtype = pl.Float64 if has_float else pl.Int64
            for i, frame in enumerate(frames):
                values = frame[name]
                if values.dtype != dtype:
                    frames[i] = frame.with_columns(_cast_values(values, dtype, name))
        groups.append(pl.concat(frames, how="diagonal"))
    if len(groups) == 1:
        return groups[0]

    names = [name for group in groups for name in group.columns if name != time_col]
    if len(names) != len(set(names)):
        raise ValueError("Export jobs returned overlapping column names. Use join_batches=False.")
    # Polars uses a temporary right-hand clock even with coalesce=True.
    suffix = "_right"
    while time_col + suffix in names:
        suffix += "_right"
    merged = groups[0].lazy()
    for group in groups[1:]:
        merged = merged.join(group.lazy(), on=time_col, how="full", coalesce=True, suffix=suffix)
    return merged.sort(time_col).collect()
