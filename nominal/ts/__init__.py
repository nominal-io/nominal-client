"""The `nominal.ts` module provides timestamp format specifications and utilities.

When you *upload* a dataset to nominal, the dataset may have timestamps in a variety of formats. For example:

- ISO 8601 strings like '2021-01-31T19:00:00Z'
- Epoch timestamps in floating-point seconds since epoch like 1612137600.123
- Epoch timestamps in integer nanoseconds since epoch like 1612137600123000000
- Relative timestamps like 12.123 for 12 seconds and 123 milliseconds after some start time
- Various other string timestamp formats, e.g. 'Sun Jan 31 19:00:00 2021'

All of these may also have different interpretations of the units, epoch, time zone, etc.

To simplify common usages while allowing for the full flexibility of the Nominal platform,
the client library allows you to specify timestamp formats with simple strings and more complex typeful representations.

Wherever you can specify a timestamp format (typically the `timestamp_type` parameter), these are all examples of
valid formats:

```python
"iso_8601"
"epoch_nanoseconds"
"epoch_microseconds"
"epoch_milliseconds"
"epoch_seconds"
"epoch_minutes"
"epoch_hours"
nominal.ts.Iso8601()
nominal.ts.Epoch("microseconds")
nominal.ts.Epoch("seconds")
nominal.ts.Epoch("hours")
nominal.ts.Relative("nanoseconds", start=datetime.fromisoformat("2021-01-31T19:00:00Z"))
nominal.ts.Relative("milliseconds", start=datetime.fromisoformat("2021-01-31T19:00:00Z"))
nominal.ts.Relative("seconds", start=datetime.fromisoformat("2021-01-31T19:00:00Z"))
nominal.ts.Relative("minutes", start=datetime.fromisoformat("2021-01-31T19:00:00Z"))
nominal.ts.Custom(r"yyyy-MM-dd[T]hh:mm:ss")
nominal.ts.Custom(r"DDD:HH:mm:ss.SSSSSS", default_year=2024)
```

The strings `"iso_8601"` and `"epoch_{unit}"` are equivalent to using the types `nominal.ts.Iso8601()` and
`nominal.ts.Epoch("{unit}")`.

Relative and custom formats require additional parameters, so they can't be specified with a string.
Relative timestamps require a start time that they are relative to, e.g.
`nominal.ts.Relative("{unit}", start=start_time)`. Custom timestamp formats require a format string compatible with the
`DateTimeFormatter` class in Java: see java
`docs <https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/time/format/DateTimeFormatter.html#patterns>`.

.. _examples:

Timestamp examples
------------------

All of the examples use the same data (timestamp and value) expressed with different timestamp formats,
and showcase how to upload them to Nominal.

ISO 8601
~~~~~~~~

Nominal requires ISO 8601 timestamps to include the time zone, e.g. `'2021-01-31T19:00:00Z'` or
`'2021-01-31T19:00:00.123+00:00'`. For example:

```text
temperature,timestamp
20,2024-09-30T16:37:36.891349Z
21,2024-09-30T16:37:36.990262Z
22,2024-09-30T16:37:37.089310Z
19,2024-09-30T16:37:37.190015Z
23,2024-09-30T16:37:37.289585Z
22,2024-09-30T16:37:37.388941Z
28,2024-09-30T16:37:37.491115Z
24,2024-09-30T16:37:37.590826Z
```

```python
dataset.add_tabular_data(
    "temperature.csv",
    timestamp_column="timestamp",
    timestamp_type="iso_8601", # or nominal.ts.Iso8601()
)
```

Epoch timestamps
~~~~~~~~~~~~~~~~

Nominal supports epoch timestamps in different units:
hours, minutes, seconds, milliseconds, microseconds, and nanoseconds.
The values can be integers or floating-point numbers.

Floating-point seconds since epoch
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

```text
temperature,timestamp
20,1727728656.891349
21,1727728656.990262
22,1727728657.08931
19,1727728657.190015
23,1727728657.289585
22,1727728657.388941
28,1727728657.491115
24,1727728657.590826
```

```python
dataset.add_tabular_data(
    "temperature.csv",
    timestamp_column="timestamp",
    timestamp_type="epoch_seconds", # or nominal.ts.Epoch("seconds")
)
```

Integer nanoseconds since epoch
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

```text
temperature,timestamp
20,1727728656891349000
21,1727728656990262000
22,1727728657089310000
19,1727728657190015000
23,1727728657289585000
22,1727728657388941000
28,1727728657491115000
24,1727728657590826000
```

```python
dataset.add_tabular_data(
    "temperature.csv",
    timestamp_column="timestamp",
    timestamp_type="epoch_nanoseconds", # or nominal.ts.Epoch("nanoseconds")
)
```

Relative timestamps
~~~~~~~~~~~~~~~~~~~

Similar to epoch timestamps, Nominal supports relative timestamps in the same units:
hours, minutes, seconds, milliseconds, microseconds, and nanoseconds, and can be integer or floating-point values.
Relative timestamps are *relative to* a specified start time.

```text
temperature,timestamp
20,0
21,98913
22,197961
19,298666
23,398236
22,497592
28,599766
24,699477
```

```python
dataset.add_tabular_data(
    "temperature.csv",
    timestamp_column="timestamp",
    timestamp_type=nominal.ts.Relative(
        "microseconds",
        start=datetime.fromisoformat("2024-09-30T16:37:36.891349+00:00")
    ),
)
```

Custom Format
~~~~~~~~~~~~~

Nominal supports custom timestamp formats. The format string should be in the format of the `DateTimeFormatter`
class in Java: see java
`docs <https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/time/format/DateTimeFormatter.html#patterns>`__.

Customized ctime
^^^^^^^^^^^^^^^^

This time format is similar to the string format from `ctime()`, except with microsecond precision added.

```text
temperature,timestamp
20,Mon Sep 30 16:37:36.891349 2024
21,Mon Sep 30 16:37:36.990262 2024
22,Mon Sep 30 16:37:37.089310 2024
19,Mon Sep 30 16:37:37.190015 2024
23,Mon Sep 30 16:37:37.289585 2024
22,Mon Sep 30 16:37:37.388941 2024
28,Mon Sep 30 16:37:37.491115 2024
24,Mon Sep 30 16:37:37.590826 2024
```

```python
dataset.add_tabular_data(
    "temperature.csv",
    timestamp_column="timestamp",
    timestamp_type=nominal.ts.Custom("EEE MMM dd HH:mm:ss.SSSSSS yyyy"),
)
```

IRIG time code
^^^^^^^^^^^^^^

IRIG time codes come in a variety of formats. A common IRIG format specifies a relative timestamp from the
beginning of the year, expressed in `days:hours:minutes:seconds.ms`.

```text
temperature,timestamp
20,274:16:37:36.891349
21,274:16:37:36.990262
22,274:16:37:37.089310
19,274:16:37:37.190015
23,274:16:37:37.289585
22,274:16:37:37.388941
28,274:16:37:37.491115
24,274:16:37:37.590826
```

```python
dataset.add_tabular_data(
    "temperature.csv",
    timestamp_column="timestamp",
    timestamp_type=nominal.ts.Custom(r"DDD:HH:mm:ss.SSSSSS", default_year=2024),
)
```

"""

from __future__ import annotations

import abc
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Callable, Literal, Mapping, NamedTuple, Self, TypeAlias, TypeVar, assert_never, cast, get_args

import dateutil.parser
from google.protobuf import timestamp_pb2
from nominal_api import api, ingest_api, scout_catalog, scout_dataexport_api, scout_run_api

from nominal.protos.run.v1 import run_pb2
from nominal.protos.types import common_pb2
from nominal.protos.types.time import time_pb2, timestamp_parsers_pb2

logger = logging.getLogger(__name__)

_DurationT = TypeVar("_DurationT")

__all__ = [
    "Iso8601",
    "Epoch",
    "Relative",
    "Custom",
    "ISO_8601",
    "EPOCH_PICOSECONDS",
    "EPOCH_NANOSECONDS",
    "EPOCH_MICROSECONDS",
    "EPOCH_MILLISECONDS",
    "EPOCH_SECONDS",
    "EPOCH_MINUTES",
    "EPOCH_HOURS",
    "EPOCH_DAYS",
    "TypedTimestampType",
    "IntegralNanosecondsUTC",
    "IntegralNanosecondsDuration",
    "LogTimestampType",
]

IntegralNanosecondsUTC: TypeAlias = int
"""Alias for an `int` used in the code for documentation purposes.
This value is a timestamp in nanoseconds since the Unix epoch, UTC."""

IntegralNanosecondsDuration: TypeAlias = int
"""Alias for an `int` used in the code for documentation purposes.
This value is a duration measured in nanoseconds."""

LogTimestampType: TypeAlias = Literal["absolute", "relative"]
"""Whether log timestamps are absolute or relative."""


class _ConjureTimestampType(abc.ABC):
    @abc.abstractmethod
    def _to_conjure_ingest_api(self) -> ingest_api.TimestampType:
        pass

    @abc.abstractmethod
    def _to_conjure_ingest_avro_api(self) -> ingest_api.AvroNumericTimestampType:
        pass

    @abc.abstractmethod
    def _to_proto(self) -> timestamp_parsers_pb2.TimestampType:
        """Convert to the proto nominal.types.time.TimestampType.

        The proto's `time_unit` fields are strings aliased server-side to the conjure `api.TimeUnit`
        enum, so implementations encode units via `_time_unit_to_conjure(...).value`.
        """

    @classmethod
    def _from_conjure(cls, conjure_type: ingest_api.TimestampType) -> TypedTimestampType:
        if conjure_type.absolute is not None:
            abs_timestamp_type = conjure_type.absolute
            if abs_timestamp_type.iso8601 is not None:
                return Iso8601()
            elif abs_timestamp_type.epoch_of_time_unit is not None:
                time_unit = abs_timestamp_type.epoch_of_time_unit
                return Epoch._from_time_unit(time_unit.time_unit)
            elif abs_timestamp_type.custom_format is not None:
                custom_format = abs_timestamp_type.custom_format
                return Custom(
                    format=custom_format.format,
                    default_year=custom_format.default_year,
                    default_day_of_year=custom_format.default_day_of_year,
                )
            else:
                raise ValueError(f"Unknown absolute timestamp type: {abs_timestamp_type.type}")
        elif conjure_type.relative is not None:
            rel_timestamp_type = conjure_type.relative
            epoch = Epoch._from_time_unit(rel_timestamp_type.time_unit)

            return Relative(
                unit=epoch.unit,
                start=datetime.fromisoformat(rel_timestamp_type.offset) if rel_timestamp_type.offset else 0,
            )
        else:
            raise ValueError(f"Unknown timestamp type: {conjure_type.type}")


def _str_to_literal_time_unit(value: str) -> _LiteralTimeUnit:
    lowered = value.lower()
    if lowered in get_args(_LiteralTimeUnit):
        return cast(_LiteralTimeUnit, lowered)
    raise ValueError(f"Unknown time unit: {value!r}")


def _api_time_unit_to_literal_time_unit(time_unit: api.TimeUnit) -> _LiteralTimeUnit:
    return _str_to_literal_time_unit(time_unit.value)


@dataclass(frozen=True)
class Iso8601(_ConjureTimestampType):
    """ISO 8601 timestamp format, e.g. '2021-01-31T19:00:00Z' or '2021-01-31T19:00:00.123+00:00'.
    The time zone must be specified.
    """

    def _to_conjure_ingest_api(self) -> ingest_api.TimestampType:
        return ingest_api.TimestampType(absolute=ingest_api.AbsoluteTimestamp(iso8601=ingest_api.Iso8601Timestamp()))

    def _to_conjure_ingest_avro_api(self) -> ingest_api.AvroNumericTimestampType:
        raise ValueError("ISO 8601 timestamps are not supported with .avro files")

    def _to_proto(self) -> timestamp_parsers_pb2.TimestampType:
        return timestamp_parsers_pb2.TimestampType(
            absolute=timestamp_parsers_pb2.AbsoluteTimestamp(iso8601=timestamp_parsers_pb2.Iso8601Timestamp())
        )


@dataclass(frozen=True)
class Epoch(_ConjureTimestampType):
    """An absolute timestamp in numeric format representing time since some epoch.
    The timestamp can be integral or floating point, e.g. 1612137600.123 for 2021-02-01T00:00:00.123Z.
    """

    unit: _LiteralTimeUnit

    def _to_conjure_epoch_timestamp(self) -> ingest_api.EpochTimestamp:
        return ingest_api.EpochTimestamp(time_unit=_time_unit_to_conjure(self.unit))

    def _to_conjure_ingest_api(self) -> ingest_api.TimestampType:
        return ingest_api.TimestampType(
            absolute=ingest_api.AbsoluteTimestamp(epoch_of_time_unit=self._to_conjure_epoch_timestamp())
        )

    def _to_conjure_ingest_avro_api(self) -> ingest_api.AvroNumericTimestampType:
        return ingest_api.AvroNumericTimestampType(epoch=self._to_conjure_epoch_timestamp())

    def _to_proto(self) -> timestamp_parsers_pb2.TimestampType:
        epoch = timestamp_parsers_pb2.EpochTimestamp(time_unit=_time_unit_to_conjure(self.unit).value)
        return timestamp_parsers_pb2.TimestampType(
            absolute=timestamp_parsers_pb2.AbsoluteTimestamp(epoch_of_time_unit=epoch)
        )

    @classmethod
    def _from_time_unit(cls, time_unit: api.TimeUnit) -> Self:
        return cls(_api_time_unit_to_literal_time_unit(time_unit))


@dataclass(frozen=True)
class Relative(_ConjureTimestampType):
    """A relative timestamp in numeric format representing time since some start time.
    The relative timestamp can be integral or floating point, e.g. 12.123 for 12 seconds and 123 ms after start.
    The start time is absolute timestamp format representing time since some epoch.
    """

    unit: _LiteralTimeUnit
    start: datetime | IntegralNanosecondsUTC
    """The starting time to which all relatives times are relative to."""

    def _to_conjure_relative_timestamp(self) -> ingest_api.RelativeTimestamp:
        return ingest_api.RelativeTimestamp(
            time_unit=_time_unit_to_conjure(self.unit), offset=_SecondsNanos.from_flexible(self.start).to_iso8601()
        )

    def _to_conjure_ingest_api(self) -> ingest_api.TimestampType:
        """Convert the relative timestamp type to its Conjure ingest representation.

        Note:
            The offset is a conjure datetime. They are serialized as ISO-8601 strings, with up-to nanosecond prec.
            The Python type for the field is just a str.
            Ref:

            - https://github.com/palantir/conjure/blob/master/docs/concepts.md#built-in-types
            - https://github.com/palantir/conjure/pull/1643
        """
        return ingest_api.TimestampType(relative=self._to_conjure_relative_timestamp())

    def _to_conjure_ingest_avro_api(self) -> ingest_api.AvroNumericTimestampType:
        return ingest_api.AvroNumericTimestampType(relative=self._to_conjure_relative_timestamp())

    def _to_proto(self) -> timestamp_parsers_pb2.TimestampType:
        sn = _SecondsNanos.from_flexible(self.start)
        relative = timestamp_parsers_pb2.RelativeTimestamp(
            time_unit=_time_unit_to_conjure(self.unit).value,
            offset=timestamp_pb2.Timestamp(seconds=sn.seconds, nanos=sn.nanos),
        )
        return timestamp_parsers_pb2.TimestampType(relative=relative)


@dataclass(frozen=True)
class Custom(_ConjureTimestampType):
    """A custom timestamp format. The custom timestamps are expected to be absolute timestamps.

    The format string should be in the format of the `DateTimeFormatter` class in Java.
    Ref: https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/time/format/DateTimeFormatter.html#patterns
    """

    format: str
    """Must be in the format of the `DateTimeFormatter` class in Java."""
    default_year: int | None = None
    """Accepted as an optional field for cases like IRIG time codes, where the year is not present."""
    default_day_of_year: int | None = None
    """Accepted as an optional field for cases where the day of the year is not present."""

    def _to_conjure_ingest_api(self) -> ingest_api.TimestampType:
        fmt = ingest_api.CustomTimestamp(
            format=self.format,
            default_year=self.default_year,
            default_day_of_year=self.default_day_of_year,
        )
        return ingest_api.TimestampType(absolute=ingest_api.AbsoluteTimestamp(custom_format=fmt))

    def _to_conjure_ingest_avro_api(self) -> ingest_api.AvroNumericTimestampType:
        raise ValueError("Custom timestamps are not supported with .avro files")

    def _to_proto(self) -> timestamp_parsers_pb2.TimestampType:
        fmt = timestamp_parsers_pb2.CustomTimestamp(
            format=self.format,
            default_year=self.default_year,
            default_day_of_year=self.default_day_of_year,
        )
        return timestamp_parsers_pb2.TimestampType(absolute=timestamp_parsers_pb2.AbsoluteTimestamp(custom_format=fmt))


# constants for pedagogy, documentation, default arguments, etc.
ISO_8601 = Iso8601()
"""ISO 8601 timestamp format."""
EPOCH_PICOSECONDS = Epoch("picoseconds")
"""Epoch timestamp format in picoseconds."""
EPOCH_NANOSECONDS = Epoch("nanoseconds")
"""Epoch timestamp format in nanoseconds."""
EPOCH_MICROSECONDS = Epoch("microseconds")
"""Epoch timestamp format in microseconds."""
EPOCH_MILLISECONDS = Epoch("milliseconds")
"""Epoch timestamp format in milliseconds."""
EPOCH_SECONDS = Epoch("seconds")
"""Epoch timestamp format in seconds."""
EPOCH_MINUTES = Epoch("minutes")
"""Epoch timestamp format in minutes."""
EPOCH_HOURS = Epoch("hours")
"""Epoch timestamp format in hours."""
EPOCH_DAYS = Epoch("days")
"""Epoch timestamp format in days."""

_LiteralTimeUnit: TypeAlias = Literal[
    "picoseconds",
    "nanoseconds",
    "microseconds",
    "milliseconds",
    "seconds",
    "minutes",
    "hours",
    "days",
]

_LiteralNumericAbsolute: TypeAlias = Literal[
    "epoch_picoseconds",
    "epoch_nanoseconds",
    "epoch_microseconds",
    "epoch_milliseconds",
    "epoch_seconds",
    "epoch_minutes",
    "epoch_hours",
    "epoch_days",
]
_LiteralAbsolute: TypeAlias = Literal["iso_8601", _LiteralNumericAbsolute]

_ExportableTypedTimestampType: TypeAlias = Iso8601 | Epoch | Relative
"""Type alias for all of the strongly typed timestamp types that can be converted to a native python datetime"""

TypedTimestampType: TypeAlias = _ExportableTypedTimestampType | Custom
"""Type alias for all of the strongly typed timestamp types."""

_AnyExportableTimestampType: TypeAlias = _ExportableTypedTimestampType | _LiteralAbsolute
"""Type alias for all of the allowable timestamp types that can be converted to a native python datetime"""

_AnyTimestampType: TypeAlias = TypedTimestampType | _LiteralAbsolute
"""Type alias for all of the allowable timestamp types, including string representations."""

_AnyNumericTimestampType: TypeAlias = Epoch | Relative | _LiteralNumericAbsolute
"""Type alias for all of the allowable numeric timestamp types without string representations."""

_AnyEpochTimestampType: TypeAlias = Epoch | _LiteralNumericAbsolute
"""Type alias for absolute epoch timestamps, typed or as a string literal.

`Relative` is excluded on purpose: the requests taking this alias carry a time unit and have nowhere to
put a starting offset, so a relative type would lose its start.
"""


def _validate_timestamp_pair(timestamp_column: str | None, timestamp_type: _AnyTimestampType | None) -> None:
    """Require a timestamp column and type together, or neither.

    Naming a field without saying how to read it -- or the reverse -- describes nothing, so every
    method taking the pair rejects a half-specified one. Shared so they all reject it the same way.

    `timestamp_type` is typed to the widest alias, which every narrower one is a subset of, so callers
    restricted to numeric or epoch types can pass theirs unchanged.
    """
    if (timestamp_column is None) != (timestamp_type is None):
        raise ValueError("pass both timestamp_column and timestamp_type, or neither")


def _to_typed_timestamp_type(type_: _AnyTimestampType) -> TypedTimestampType:
    if isinstance(type_, (Iso8601, Epoch, Relative, Custom)):
        return type_
    if not isinstance(type_, str):
        raise TypeError(f"timestamp type {type_} must be a string or an instance of one of: {TypedTimestampType}")
    if type_ not in _str_to_type:
        raise ValueError(f"string timestamp types must be one of: {_str_to_type.keys()}")
    return _str_to_type[type_]


def _proto_timestamp_type_to_typed_timestamp_type(proto: timestamp_parsers_pb2.TimestampType) -> TypedTimestampType:
    """Convert a proto nominal.types.time.TimestampType to an SDK TypedTimestampType.

    The reverse of `_ConjureTimestampType._to_proto`: the proto `time_unit` strings carry conjure
    `api.TimeUnit` names, which `_str_to_literal_time_unit` validates and normalizes back to the
    SDK literal (raising on an unrecognized unit).

    `WhichOneof` returns a mypy-protobuf `Literal`, so the `assert_never` fallbacks make these
    matches exhaustive at type-check time: a typo'd case or a newly added oneof member fails mypy.
    """
    which = proto.WhichOneof("option")
    match which:
        case "absolute":
            absolute = proto.absolute
            which_absolute = absolute.WhichOneof("option")
            match which_absolute:
                case "iso8601":
                    return Iso8601()
                case "epoch_of_time_unit":
                    return Epoch(unit=_str_to_literal_time_unit(absolute.epoch_of_time_unit.time_unit))
                case "custom_format":
                    custom = absolute.custom_format
                    return Custom(
                        format=custom.format,
                        default_year=custom.default_year if custom.HasField("default_year") else None,
                        default_day_of_year=(
                            custom.default_day_of_year if custom.HasField("default_day_of_year") else None
                        ),
                    )
                case None:
                    raise ValueError("Absolute timestamp type has no option set")
                case _:
                    assert_never(which_absolute)
        case "relative":
            relative = proto.relative
            return Relative(
                unit=_str_to_literal_time_unit(relative.time_unit),
                start=relative.offset.ToNanoseconds(),
            )
        case None:
            raise ValueError("Timestamp type has no option set")
        case _:
            assert_never(which)


def _catalog_timestamp_type_to_typed_timestamp_type(type_: scout_catalog.TimestampType) -> TypedTimestampType:
    if type_.absolute is not None:
        if type_.absolute.iso8601 is not None:
            return Iso8601()
        elif type_.absolute.epoch_of_time_unit is not None:
            return Epoch(_api_time_unit_to_literal_time_unit(type_.absolute.epoch_of_time_unit.time_unit))
        elif type_.absolute.custom_format is not None:
            return Custom(
                format=type_.absolute.custom_format.format,
                default_year=type_.absolute.custom_format.default_year,
                default_day_of_year=type_.absolute.custom_format.default_day_of_year,
            )
        else:
            raise ValueError(f"Unknown absolute catalog timestamp type: {type_.absolute.type}")
    elif type_.relative is not None:
        api_unit = type_.relative.time_unit
        api_offset = type_.relative.offset
        if api_offset is None:
            raise ValueError("Catalog relative timestamp type missing offset")

        return Relative(
            unit=_api_time_unit_to_literal_time_unit(api_unit),
            start=_SecondsNanos.from_flexible(api_offset).to_nanoseconds(),
        )
    else:
        raise ValueError(f"Catalog timestamp has unknown type: {type_.type}")


def _time_unit_to_conjure(unit: _LiteralTimeUnit) -> api.TimeUnit:
    return api.TimeUnit[unit.upper()]


_str_to_type: Mapping[_LiteralAbsolute, Iso8601 | Epoch | Relative] = MappingProxyType(
    {
        "iso_8601": ISO_8601,
        "epoch_picoseconds": EPOCH_PICOSECONDS,
        "epoch_nanoseconds": EPOCH_NANOSECONDS,
        "epoch_microseconds": EPOCH_MICROSECONDS,
        "epoch_milliseconds": EPOCH_MILLISECONDS,
        "epoch_seconds": EPOCH_SECONDS,
        "epoch_minutes": EPOCH_MINUTES,
        "epoch_hours": EPOCH_HOURS,
        "epoch_days": EPOCH_DAYS,
    }
)

_InferrableTimestampType: TypeAlias = str | datetime | IntegralNanosecondsUTC
"""Timestamp types that can be converted to a _SecondsNanos using flexible deduction"""


class _SecondsNanos(NamedTuple):
    """A simple internal timestamp representation that can be converted to/from various formats.

    These represent nanosecond-precision epoch timestamps.
    """

    seconds: int
    nanos: int

    def _warn_if_nanos_truncated(self) -> None:
        if self.nanos != 0:
            logger.warning(
                "Truncating sub-second precision: %d nanos will be lost",
                self.nanos,
            )

    def to_run_proto(self) -> run_pb2.UtcTimestamp:
        return run_pb2.UtcTimestamp(seconds_since_epoch=self.seconds, offset_nanoseconds=self.nanos)

    def to_scout_run_api(self) -> scout_run_api.UtcTimestamp:
        return scout_run_api.UtcTimestamp(seconds_since_epoch=self.seconds, offset_nanoseconds=self.nanos)

    def to_scout_catalog(self) -> scout_catalog.UtcTimestamp:
        """Convert to a scout_catalog.UtcTimestamp.

        Note:
            scout_catalog.UtcTimestamp only supports second-level precision;
            any sub-second component (nanos) will be truncated and a warning will be logged.
        """
        self._warn_if_nanos_truncated()
        return scout_catalog.UtcTimestamp(seconds_since_epoch=self.seconds)

    def to_api(self) -> api.Timestamp:
        return api.Timestamp(seconds=self.seconds, nanos=self.nanos)

    def to_proto(self) -> time_pb2.Timestamp:
        return time_pb2.Timestamp(seconds=self.seconds, nanos=self.nanos)

    @classmethod
    def from_proto(cls, timestamp: time_pb2.Timestamp) -> Self:
        return cls(seconds=timestamp.seconds, nanos=timestamp.nanos)

    def to_iso8601(self) -> str:
        """To an iso8601 string with nanosecond precision.

        Note that nanos precision is the maximum allowable for conjure datetime fields.
        - https://github.com/palantir/conjure/blob/master/docs/concepts.md#built-in-types
        - https://github.com/palantir/conjure/pull/1643
        """
        # datetimes are only microsecond precise, so manually add in the nanos
        dt_s = datetime.fromtimestamp(self.seconds, UTC)
        return f"{dt_s.strftime('%Y-%m-%dT%H:%M:%S')}.{self.nanos:09d}Z"

    def to_nanoseconds(self) -> IntegralNanosecondsUTC:
        return self.seconds * 1_000_000_000 + self.nanos

    def to_datetime(self) -> datetime:
        """To a UTC datetime, truncated to the microsecond precision of datetimes."""
        # Integer arithmetic: float seconds can round up past the true instant.
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=self.seconds, microseconds=self.nanos // 1000)

    @classmethod
    def from_run_proto(cls, ts: run_pb2.UtcTimestamp) -> Self:
        return cls(seconds=ts.seconds_since_epoch, nanos=ts.offset_nanoseconds)

    @classmethod
    def from_api(cls, timestamp: api.Timestamp) -> Self:
        # TODO(alkasm): warn on pico-second precision loss
        return cls(timestamp.seconds, timestamp.nanos)

    @classmethod
    def from_datetime(cls, dt: datetime) -> Self:
        dt = dt.astimezone(UTC)
        seconds = int(dt.timestamp())
        nanos = dt.microsecond * 1000
        return cls(seconds, nanos)

    @classmethod
    def from_nanoseconds(cls, ts: IntegralNanosecondsUTC) -> Self:
        seconds, nanos = divmod(ts, 1_000_000_000)
        return cls(seconds, nanos)

    @classmethod
    def from_flexible(cls, ts: _InferrableTimestampType) -> Self:
        if isinstance(ts, int):
            return cls.from_nanoseconds(ts)
        if isinstance(ts, str):
            # TODO(drake-nominal): by involving dateutil, this chops off any nano level precision provided
            #                      in the timestamp. Update to not lose precision when converting to absolute
            #                      nanos.
            ts = dateutil.parser.parse(ts)
        return cls.from_datetime(ts)


_MIN_TIMESTAMP = _SecondsNanos(seconds=0, nanos=0)
_MAX_TIMESTAMP = _SecondsNanos(seconds=9223372036, nanos=854775807)


def _time_range_to_proto(
    start: datetime | IntegralNanosecondsUTC, end: datetime | IntegralNanosecondsUTC
) -> time_pb2.Range:
    """Convert a time interval to the proto `Range`, with both ends set."""
    return time_pb2.Range(
        start=_SecondsNanos.from_flexible(start).to_proto(),
        end=_SecondsNanos.from_flexible(end).to_proto(),
    )


"""
The maximum valid timestamp that can be represented in the APIs: 2262-04-11 19:47:16.854775807.
The backend converts to long nanoseconds, and the maximum long (int64) value is 9,223,372,036,854,775,807.
"""


_ONE_MICROSECOND = timedelta(microseconds=1)
"""timedelta's resolution, used to convert one losslessly to an integer without re-allocating it per call."""


def _to_seconds_nanos_duration(duration: timedelta | IntegralNanosecondsDuration) -> tuple[int, int]:
    """Split a duration into the seconds/nanos pair the platform APIs carry.

    The platform reconstructs the value as `seconds * 1e9 + nanos` using signed arithmetic and constrains
    neither field's sign, so the split is floored rather than truncated: `nanos` stays in [0, 1e9) and
    `seconds` carries the sign. -1.5s therefore splits as `(-2, 500_000_000)`, which looks like an overshoot
    but is the same value. Both the conjure and proto duration messages take this pair as-is.

    A `timedelta` is an exact multiple of its microsecond resolution, so dividing by one microsecond
    converts it losslessly.

    Note:
        This is not valid for `google.protobuf.Duration`, which requires both fields to share a sign
        and would reject a floored split. A duration bound for that type needs its own encoder.
    """
    total_nanos = duration // _ONE_MICROSECOND * 1_000 if isinstance(duration, timedelta) else duration
    return divmod(total_nanos, 1_000_000_000)


def _to_api_duration(duration: timedelta | IntegralNanosecondsDuration) -> scout_run_api.Duration:
    seconds, nanos = _to_seconds_nanos_duration(duration)
    return scout_run_api.Duration(seconds=seconds, nanos=nanos)


def _from_api_duration(duration: scout_run_api.Duration) -> IntegralNanosecondsDuration:
    return duration.seconds * 1_000_000_000 + duration.nanos


def _to_proto_duration(
    duration: timedelta | IntegralNanosecondsDuration, duration_type: Callable[..., _DurationT]
) -> _DurationT:
    """Convert a duration to `duration_type`, the calling service's proto `Duration` message.

    Run messages declare their own `Duration` rather than sharing `common_pb2.Duration`, so the caller
    names the message to build.
    """
    seconds, nanos = _to_seconds_nanos_duration(duration)
    return duration_type(seconds=seconds, nanos=nanos)


def _from_proto_duration(duration: common_pb2.Duration) -> IntegralNanosecondsDuration:
    return duration.seconds * 1_000_000_000 + duration.nanos


def _to_export_timestamp_format(type_: _AnyExportableTimestampType) -> scout_dataexport_api.TimestampFormat:
    typed_timestamp_format = _to_typed_timestamp_type(type_)
    if isinstance(typed_timestamp_format, Iso8601):
        return scout_dataexport_api.TimestampFormat(iso8601=scout_dataexport_api.Iso8601TimestampFormat())
    elif isinstance(typed_timestamp_format, Epoch):
        # Returning epoch based timestamps is the same as returning relative timestamps to unix epoch
        return scout_dataexport_api.TimestampFormat(
            relative=scout_dataexport_api.RelativeTimestampFormat(
                relative_to=_SecondsNanos.from_nanoseconds(0).to_api(),
                time_unit=_time_unit_to_conjure(typed_timestamp_format.unit),
            )
        )
    elif isinstance(typed_timestamp_format, Relative):
        return scout_dataexport_api.TimestampFormat(
            relative=scout_dataexport_api.RelativeTimestampFormat(
                relative_to=_SecondsNanos.from_flexible(typed_timestamp_format.start).to_api(),
                time_unit=_time_unit_to_conjure(typed_timestamp_format.unit),
            )
        )
    else:
        raise TypeError(f"Unsupported timestamp type for data export: {type_}")


def _to_export_timestamp_type(
    relative_to: datetime | IntegralNanosecondsUTC | None = None,
    relative_resolution: _LiteralTimeUnit = "nanoseconds",
) -> _AnyExportableTimestampType:
    if relative_to is None:
        return "iso_8601"
    else:
        return Relative(unit=relative_resolution, start=_SecondsNanos.from_flexible(relative_to).to_nanoseconds())
