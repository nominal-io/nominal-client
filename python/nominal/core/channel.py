from __future__ import annotations

import concurrent.futures
import enum
import functools
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import BinaryIO, Iterable, Iterator, Mapping, NamedTuple, Protocol, Self, Sequence, assert_never, cast, overload

from google.protobuf.field_mask_pb2 import FieldMask
from nominal_api import (
    api,
    datasource_api,
    scout_compute_api,
    scout_dataexport_api,
    scout_datasource,
)

from nominal._utils.iterator_tools import batched
from nominal.core import _display
from nominal.core._clientsbunch import HasScoutParams
from nominal.core._utils.api_tools import (
    RefreshableGrpcMixin,
    build_compute_tag_filter,
    create_api_tags,
    create_compute_tag_constraints,
)
from nominal.core._utils.frontend_urls import dataset_url
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core.bounds import Bounds
from nominal.core.log import LogPoint, _log_filter_operator
from nominal.core.unit import UnitLike, _unit_symbol_from_unit_like
from nominal.protos.channelmetadata.v1 import channel_metadata_pb2, channel_metadata_pb2_grpc
from nominal.protos.compute.v1 import (
    computation_spec_pb2,
    compute_pb2,
    compute_pb2_grpc,
    constants_pb2,
    execution_inputs_pb2,
    execution_options_pb2,
    execution_results_pb2,
    expressions_pb2,
    source_selection_pb2,
)
from nominal.protos.datasets.v1 import datasets_pb2, datasets_pb2_grpc
from nominal.protos.seriesmetadata.v1 import series_metadata_pb2
from nominal.protos.types.series import series_pb2
from nominal.protos.types.time import time_pb2
from nominal.ts import (
    _MAX_TIMESTAMP,
    _MIN_TIMESTAMP,
    IntegralNanosecondsUTC,
    _InferrableTimestampType,
    _LiteralTimeUnit,
    _SecondsNanos,
    _to_export_timestamp_format,
    _to_export_timestamp_type,
)

logger = logging.getLogger(__name__)


class LatestValue(NamedTuple):
    """Result of `Channel.get_latest_value`.

    `value` is `float` for DOUBLE channels, `int` for INT channels, and `str` for STRING channels.
    `timestamp` is timezone-aware and in UTC.
    """

    timestamp: datetime
    value: float | int | str


class ChannelDataType(enum.Enum):
    """The type of values stored in a channel."""

    DOUBLE = "DOUBLE"
    STRING = "STRING"
    LOG = "LOG"
    INT = "INT"
    UINT = "UINT"
    DOUBLE_ARRAY = "DOUBLE_ARRAY"
    STRING_ARRAY = "STRING_ARRAY"
    STRUCT = "STRUCT"
    VIDEO = "VIDEO"
    UNKNOWN = "UNKNOWN"

    def _to_proto(self) -> series_metadata_pb2.NominalDataType.ValueType:
        match self:
            case ChannelDataType.DOUBLE:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_DOUBLE
            case ChannelDataType.STRING:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_STRING
            case ChannelDataType.LOG:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_LOG
            case ChannelDataType.INT:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_INT64
            case ChannelDataType.UINT:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_UINT64
            case ChannelDataType.DOUBLE_ARRAY:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_DOUBLE_ARRAY
            case ChannelDataType.STRING_ARRAY:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_STRING_ARRAY
            case ChannelDataType.STRUCT:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_STRUCT
            case ChannelDataType.VIDEO:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_VIDEO
            case ChannelDataType.UNKNOWN:
                data_type = series_metadata_pb2.NOMINAL_DATA_TYPE_UNSPECIFIED
            case _:
                assert_never(self)
        return data_type

    @classmethod
    def _from_proto(cls, data_type: series_pb2.SeriesDataType.ValueType) -> ChannelDataType:
        try:
            type_name = series_pb2.SeriesDataType.Name(data_type)
        except ValueError:
            return cls.UNKNOWN
        return cls.__members__.get(type_name, cls.UNKNOWN)

    @classmethod
    def _from_conjure(cls, data_type: api.SeriesDataType) -> Self:
        if data_type.value in cls.__members__:
            return cls(data_type.value)
        else:
            return cls("UNKNOWN")


@dataclass(frozen=True)
class CreateChannelRequest:
    """Channel metadata to create or update through a dataset's batch methods."""

    name: str
    data_type: ChannelDataType
    description: str | None = None
    unit: str | None = None

    def _to_proto(
        self,
        data_source_rid: str,
        *,
        if_exists: series_metadata_pb2.IfSeriesMetadataExists.ValueType,
    ) -> series_metadata_pb2.CreateSeriesMetadataRequest:
        nominal_data_type = self.data_type._to_proto()
        locator = series_metadata_pb2.LocatorTemplate(
            nominal=series_metadata_pb2.NominalLocatorTemplate(channel=self.name, data_type=nominal_data_type)
        )
        return series_metadata_pb2.CreateSeriesMetadataRequest(
            channel=self.name,
            data_source_rid=data_source_rid,
            locator_template=locator,
            description=self.description,
            unit=self.unit,
            if_exists=if_exists,
        )


@dataclass(frozen=True)
class BatchAddChannelsResult:
    """Results of a batch channel create or update, including unresolved requests.

    Requests in ``missing`` were not found by the channel lookup after the write.
    """

    channels: Sequence[Channel]
    missing: Sequence[CreateChannelRequest]


@dataclass
class Channel(RefreshableGrpcMixin[channel_metadata_pb2.ChannelMetadata]):
    """Metadata for working with channels."""

    name: str
    data_source: str
    data_type: ChannelDataType | None
    unit: str | None
    description: str | None
    _clients: _Clients = field(repr=False)

    class _Clients(HasScoutParams, Protocol):
        @property
        def datasource(self) -> scout_datasource.DataSourceService: ...
        @property
        def dataexport(self) -> scout_dataexport_api.DataExportService: ...
        @property
        def compute(self) -> compute_pb2_grpc.ComputeServiceStub: ...
        @property
        def channel_metadata(self) -> channel_metadata_pb2_grpc.ChannelMetadataServiceStub: ...
        # Reads the dataset's time span for the channel's notebook display.
        @property
        def datasets(self) -> datasets_pb2_grpc.DatasetServiceStub: ...

    class _NotProvided:
        """Sentinel class for detecting when a user has or has not provided a value during updates"""

    @_display.card
    def _repr_html_(self) -> str | None:
        is_numeric = self.data_type in (ChannelDataType.DOUBLE, ChannelDataType.INT)
        return _display.render(
            kind="Channel",
            title=self.name,
            fallback=repr(self),
            fields=[
                (
                    "Dataset",
                    _display.identifier(
                        self.data_source, functools.partial(dataset_url, self._clients, self.data_source)
                    ),
                ),
                ("Type", _display.escape(self.data_type.value.lower() if self.data_type else "unknown")),
                ("Unit", _display.escape(self.unit) if self.unit else None),
                ("Description", _display.escape(self.description) if self.description else None),
            ],
            sections=[_display.fetched("Data", self._data_section) if is_numeric else None],
        )

    def _data_section(self) -> _display.Section:
        """Summary statistics and a chart of the channel's values over its dataset's time span."""
        request = datasets_pb2.BatchGetDatasetsRequest(dataset_rids=[self.data_source])
        with translate_grpc_errors():
            datasets = self._clients.datasets.BatchGetDatasets(request).datasets
        if not datasets or not datasets[0].HasField("bounds"):
            return _display.Section("Data", note="The dataset has no data yet.")
        bounds = Bounds._from_proto(datasets[0].bounds)
        # One request returns 60 buckets: enough for the chart, and they combine into whole-channel statistics.
        # A channel with few points comes back as the points themselves, which are their own buckets.
        response = self._decimate_request(bounds.start, bounds.end + 1, buckets=60)
        buckets: list[tuple[int, float, float, float] | None] = []
        times: list[time_pb2.Timestamp] = []
        if response.HasField("numeric_buckets"):
            for bucket in response.numeric_buckets.buckets:
                stats = bucket.statistics
                if stats.count and stats.HasField("min") and stats.HasField("max") and stats.HasField("mean"):
                    buckets.append((stats.count, stats.min, stats.max, stats.mean))
                    # First and last samples give exact bounds; otherwise use the bucket timestamp.
                    points = []
                    if stats.HasField("first"):
                        points.append(stats.first.timestamp)
                    if stats.HasField("last"):
                        points.append(stats.last.timestamp)
                    times.extend(points or [bucket.end])
                else:
                    buckets.append(None)
        elif response.HasField("numeric_samples"):
            buckets = [(1, point.value, point.value, point.value) for point in response.numeric_samples.samples]
            times = [point.timestamp for point in response.numeric_samples.samples]
        elif response.HasField("numeric_sample") and response.numeric_sample.HasField("sample"):
            point = response.numeric_sample.sample
            buckets = [(1, point.value, point.value, point.value)]
            times = [point.timestamp]
        filled = [bucket for bucket in buckets if bucket is not None]
        if not filled:
            return _display.Section("Data", note="No values in the dataset's time span.")

        count = sum(bucket[0] for bucket in filled)
        rows = [
            ["Samples", _display.escape(f"{count:,}")],
            ["Min", _display.number(min(bucket[1] for bucket in filled), self.unit)],
            ["Max", _display.number(max(bucket[2] for bucket in filled), self.unit)],
            ["Mean", _display.number(sum(bucket[0] * bucket[3] for bucket in filled) / count, self.unit)],
        ]
        if times:
            nanoseconds = [_SecondsNanos.from_proto(time).to_nanoseconds() for time in times]
            rows.append(["First", _display.timestamp(min(nanoseconds))])
            rows.append(["Last", _display.timestamp(max(nanoseconds))])
        chart = _display.sparkline([bucket[1:] if bucket is not None else None for bucket in buckets])
        return _display.Section("Data", rows, body=chart, counted=False)

    def _channel_identifier(self) -> channel_metadata_pb2.ChannelIdentifier:
        return channel_metadata_pb2.ChannelIdentifier(
            channel_name=self.name,
            data_source_rid=self.data_source,
        )

    def _get_latest_api(self) -> channel_metadata_pb2.ChannelMetadata:
        request = channel_metadata_pb2.GetChannelMetadataRequest(channel_identifier=self._channel_identifier())
        with translate_grpc_errors():
            return self._clients.channel_metadata.GetChannelMetadata(request).channel_metadata

    def update(
        self,
        *,
        description: str | None = None,
        unit: UnitLike | _NotProvided = _NotProvided(),
    ) -> Self:
        """Replace channel metadata within Nominal, and updates / returns the local instance.

        Only the metadata passed in will be replaced, the rest will remain untouched.

        Args:
            description: Human-readable description of data within the channel
            unit: Unit symbol to apply to the channel. If unit is a string or a `Unit`, this will update the unit symbol
                for the channel. If unit is None, this will clear the unit symbol for the channel. If not provided (or
                `_NotProvided`), this will leave the unit unaffected.

                **Note:** This is in contrast to other fields in other `update()` calls where `None` is treated as a
                "no-op".
        """
        metadata = channel_metadata_pb2.ChannelMetadata(channel_identifier=self._channel_identifier())
        paths = []
        if description is not None:
            metadata.description = description
            paths.append("description")
        if not isinstance(unit, self._NotProvided):
            symbol = _unit_symbol_from_unit_like(unit)
            if symbol is not None:
                metadata.unit = symbol
            paths.append("unit")
        if not paths:
            return self.refresh()
        request = channel_metadata_pb2.UpdateChannelMetadataRequest(
            channel_metadata=metadata, update_mask=FieldMask(paths=paths)
        )
        with translate_grpc_errors():
            response = self._clients.channel_metadata.UpdateChannelMetadata(request)
        return self._refresh_from_api(response.channel_metadata)

    @overload
    def search_logs(
        self,
        *,
        tags: Mapping[str, str] | None = None,
        regex_match: str,
        start: _InferrableTimestampType | None = None,
        end: _InferrableTimestampType | None = None,
    ) -> Iterable[LogPoint]: ...

    @overload
    def search_logs(
        self,
        *,
        tags: Mapping[str, str] | None = None,
        insensitive_match: str,
        start: _InferrableTimestampType | None = None,
        end: _InferrableTimestampType | None = None,
    ) -> Iterable[LogPoint]: ...

    @overload
    def search_logs(
        self,
        *,
        tags: Mapping[str, str] | None = None,
        start: _InferrableTimestampType | None = None,
        end: _InferrableTimestampType | None = None,
    ) -> Iterable[LogPoint]: ...

    def search_logs(
        self,
        *,
        regex_match: str | None = None,
        insensitive_match: str | None = None,
        tags: Mapping[str, str] | None = None,
        start: _InferrableTimestampType | None = None,
        end: _InferrableTimestampType | None = None,
    ) -> Iterable[LogPoint]:
        """Yields logpoints from the current channel that match the provided arguments

        Args:
            regex_match: Regular expression to match against log messages, up to 1,000 characters.

                **Note:** Must not be present with `insensitive_match`.
            insensitive_match: Substring to match in log messages ignoring case, up to 1,000 characters.

                **Note:** Must not be present with `regex_match`.
            tags: Exact tags to match. See :ref:`compute-filter-limits`.
            start: Timestamp to start yielding results from. If not present, searches starting from unix epoch
            end: Timestamp after which to stop yielding results from. If not present, searches until end of time.
        """
        # Must be <= 500
        PAGE_SIZE = 200

        if self.data_type is not ChannelDataType.LOG:
            raise TypeError(f"Not searching channel {self.name} for logs-- not a log channel!")

        api_start = (_SecondsNanos.from_flexible(start) if start else _MIN_TIMESTAMP).to_proto()
        api_end = (_SecondsNanos.from_flexible(end) if end else _MAX_TIMESTAMP).to_proto()
        log_series = self._to_proto_compute_series(tags=tags).log
        predicate = _log_filter_operator(regex_match=regex_match, insensitive_match=insensitive_match)
        if predicate is not None:
            log_series = expressions_pb2.LogExpression(
                filter=expressions_pb2.LogFilterExpression(input=log_series, predicate=predicate)
            )

        def request_factory(page_token: str | None) -> compute_pb2.ComputeRequest:
            return compute_pb2.ComputeRequest(
                input=execution_inputs_pb2.ExecutionInput(
                    context=expressions_pb2.ComputeContext(),
                    start=api_start,
                    end=api_end,
                    computation=computation_spec_pb2.ComputationSpec(
                        series_summary=computation_spec_pb2.SeriesSummarySpec(
                            input=expressions_pb2.SeriesExpression(log=log_series),
                            summarization=execution_options_pb2.SeriesSummarization(
                                point_page=execution_options_pb2.PointPageSummary(
                                    page_size=PAGE_SIZE,
                                    page_token=page_token or "",
                                    direction=execution_options_pb2.COMPUTE_TIME_DIRECTION_ASCENDING,
                                )
                            ),
                        )
                    ),
                )
            )

        def token_factory(response: compute_pb2.ComputeResponse) -> str | None:
            if not response.result.HasField("log_samples"):
                raise RuntimeError(
                    f"Expected response to support paging, received {response.result.WhichOneof('kind')}"
                )
            return response.result.log_samples.next_page_token or None

        page_token = None
        while True:
            with translate_grpc_errors():
                response = self._clients.compute.Compute(request_factory(page_token))
            page_token = token_factory(response)
            for sample in response.result.log_samples.samples:
                yield LogPoint._from_proto(sample)
            if page_token is None:
                return

    def get_latest_value(
        self,
        *,
        start: _InferrableTimestampType | None = None,
        end: _InferrableTimestampType | None = None,
        lookback: timedelta | None = None,
        tags: Mapping[str, str] | None = None,
    ) -> LatestValue | None:
        """Return the most recent ``(timestamp, value)`` for this channel within a time window.

        Provide exactly one of ``start`` or ``lookback`` to bound the window. ``end`` is
        accepted in either mode:

        * ``lookback``: window is ``[end - lookback, end]``; ``end`` defaults to
          ``datetime.now(UTC)`` captured client-side at call time.
        * ``start`` (with optional ``end``): window is ``[start, end]``; ``end`` defaults
          to ``_MAX_TIMESTAMP``.

        Args:
            start: Lower bound of the search window. Mutually exclusive with ``lookback``.
            end: Upper bound of the search window. Default depends on mode (see above).
            lookback: How far back from ``end`` to search. Must be strictly positive.
            tags: Tags to filter the channel by (exact-match). Group-by is not supported.

        Returns:
            See ``LatestValue``. Returns ``None`` if the window is empty.

        Raises:
            TypeError: If the channel is not a numeric (DOUBLE, INT) or string channel.
            ValueError: If neither or both of ``start`` and ``lookback`` are provided, if
                ``lookback <= timedelta(0)``, or if ``end <= start``.
        """
        if self.data_type not in (ChannelDataType.DOUBLE, ChannelDataType.INT, ChannelDataType.STRING):
            raise TypeError(
                f"get_latest_value only supports numeric (DOUBLE, INT) and STRING channels; "
                f"channel {self.name!r} has type {self.data_type}"
            )
        if (start is None) == (lookback is None):
            raise ValueError("exactly one of `start` or `lookback` must be provided")
        if lookback is not None and lookback <= timedelta(0):
            raise ValueError(f"lookback must be strictly positive, got {lookback!r}")

        if lookback is not None:
            end_dt = datetime.now(timezone.utc) if end is None else _SecondsNanos.from_flexible(end).to_datetime()
            api_start = _SecondsNanos.from_flexible(end_dt - lookback).to_api()
            api_end = _SecondsNanos.from_flexible(end_dt).to_api()
        else:
            assert start is not None
            start_sn = _SecondsNanos.from_flexible(start)
            end_sn = _SecondsNanos.from_flexible(end) if end is not None else _MAX_TIMESTAMP
            if end_sn.to_nanoseconds() <= start_sn.to_nanoseconds():
                raise ValueError(f"`end` must be strictly after `start`, got start={start!r} end={end!r}")
            api_start = start_sn.to_api()
            api_end = end_sn.to_api()

        request = scout_compute_api.ComputeNodeRequest(
            start=api_start,
            end=api_end,
            node=scout_compute_api.ComputableNode(
                value=scout_compute_api.SelectValue(last_value_point=self._to_compute_series(tags=tags)),
            ),
            context=scout_compute_api.Context(frame_references={}, variables={}, function_variables={}),
        )
        try:
            response = self._clients.compute.compute(self._clients.auth_header, request)
        except ValueError as e:
            # Empty windows return {"type":"singlePoint","singlePoint":null}; conjure rejects null
            # unions with this exact message. Match exactly so we don't swallow unrelated ValueErrors.
            if str(e) == "a union value must not be None":
                return None
            raise

        point = response.single_point
        if point is None:
            raise RuntimeError(f"Expected response type to be `single_point`, received: `{response.type}`")
        ts = _SecondsNanos.from_api(point.timestamp).to_datetime()
        v = point.value
        if v.float64_value is not None:
            return LatestValue(ts, v.float64_value)
        if v.int64_value is not None:
            # int64 is wire-encoded as a string to preserve precision across JSON
            return LatestValue(ts, int(v.int64_value))
        if v.string_value is not None:
            return LatestValue(ts, v.string_value)
        raise RuntimeError(f"Unexpected value variant in `single_point` response: `{type(v).__name__}`")

    def get_available_tags(
        self,
        start_time: _InferrableTimestampType | None = None,
        end_time: _InferrableTimestampType | None = None,
        initial_tags: Mapping[str, str] | None = None,
    ) -> Mapping[str, set[str]]:
        """Return available tag key-values for the channel over the given time period

        Args:
            start_time: Start time to start scanning for tags from (defaults to the beginning of time)
            end_time: End time to stop scanning for tags until (defaults to the end of time)
            initial_tags: Initial tags to filter results by

        Returns:
            Mapping of all tag names to all tag values present

        Example:
            Given data with the following tags per-point within the specified time range:

            ```python
            {"tag_a": "123", "tag_b": "xyz"}
            {"tag_a": "123", "tag_b": "abc"}
            {"tag_a": "234", "tag_b": "qqq"}
            ```

            With an initial filter of ``{"tag_a": "123"}``, we would return:

            ```python
            {"tag_a": set(["123"]), "tag_b": set(["abc", "xyz"])}
            ```

            Because we filtered data to only include data where "tag_a" is "123"

        Note:
            It is not accurate to say that the cartesian product of all returned tag key-value pairs
            is present in the data, only that for each unique key-value pair present, that specific tag key/value
            pair is present on *at least* one point in the data.

        Note:
            This may be used to determine if the given set of initial tags *fully constrains* data in a channel over
            a given timespan by checking to see if the length of all of the tag-value sets is 1.
        """
        if start_time is None:
            start_time = _MIN_TIMESTAMP.to_nanoseconds()
        api_start = _SecondsNanos.from_flexible(start_time).to_scout_run_api()

        if end_time is None:
            end_time = _MAX_TIMESTAMP.to_nanoseconds()
        api_end = _SecondsNanos.from_flexible(end_time).to_scout_run_api()

        request = datasource_api.GetAvailableTagsForChannelRequest(
            channel_with_tag_filters=datasource_api.ChannelWithTagFilters(
                channel=self.name,
                data_source_rid=self.data_source,
                tag_filters={**(initial_tags or {})},
            ),
            start_time=api_start,
            end_time=api_end,
        )
        resp = self._clients.datasource.get_available_tags_for_channel(self._clients.auth_header, request)
        return {tag_name: set(tag_values) for tag_name, tag_values in resp.available_tags.available_tags.items()}

    @classmethod
    def _from_conjure_datasource_api(cls, clients: _Clients, channel: datasource_api.ChannelMetadata) -> Self:
        # NOTE: intentionally ignoring archetype RID as it does not correspond to a Channel in the same way that a
        #   logical series does
        channel_unit = channel.unit.symbol if channel.unit else None
        channel_data_type = ChannelDataType._from_conjure(channel.data_type) if channel.data_type else None
        return cls(
            name=channel.name,
            data_source=channel.data_source,
            unit=channel_unit,
            description=channel.description,
            data_type=channel_data_type,
            _clients=clients,
        )

    @classmethod
    def _from_proto(cls, clients: _Clients, channel: channel_metadata_pb2.ChannelMetadata) -> Self:
        return cls(
            name=channel.channel_identifier.channel_name,
            data_source=channel.channel_identifier.data_source_rid,
            unit=channel.unit if channel.HasField("unit") else None,
            description=channel.description if channel.HasField("description") else None,
            # Preserve the query type used by compute, rather than the underlying storage type.
            data_type=ChannelDataType._from_proto(channel.data_type) if channel.HasField("data_type") else None,
            _clients=clients,
        )

    def _to_channel_series(self, tags: Mapping[str, str] | None = None) -> scout_compute_api.ChannelSeries:
        return scout_compute_api.ChannelSeries(
            data_source=scout_compute_api.DataSourceChannel(
                channel=scout_compute_api.StringConstant(literal=self.name),
                data_source_rid=scout_compute_api.StringConstant(literal=self.data_source),
                tags=create_api_tags(tags),
                tags_to_group_by=[],
                group_by_tags=[],
            )
        )

    def _to_compute_series(self, tags: Mapping[str, str] | None = None) -> scout_compute_api.Series:
        channel_series = self._to_channel_series(tags=tags)
        return _create_series_from_channel(channel_series, self.data_type)

    def _to_time_domain_channel(self, tags: Mapping[str, str] | None = None) -> scout_dataexport_api.TimeDomainChannel:
        return scout_dataexport_api.TimeDomainChannel(
            column_name=self.name, compute_node=self._to_compute_series(tags=tags)
        )

    def _to_proto_compute_series(self, tags: Mapping[str, str] | None = None) -> expressions_pb2.SeriesExpression:
        channel = source_selection_pb2.ChannelSelection(
            data_source=source_selection_pb2.DataSourceChannelSelection(
                data_source=source_selection_pb2.DataSourceReferenceExpression(literal=self.data_source),
                channel=constants_pb2.StringConstant(literal=self.name),
                tags=create_compute_tag_constraints(tags),
            )
        )
        if self.data_type is ChannelDataType.STRING:
            return expressions_pb2.SeriesExpression(
                categorical=expressions_pb2.CategoricalExpression(channel_selection=channel)
            )
        if self.data_type in (ChannelDataType.DOUBLE, ChannelDataType.INT):
            return expressions_pb2.SeriesExpression(
                numeric=expressions_pb2.NumericExpression(channel_selection=channel)
            )
        if self.data_type is ChannelDataType.LOG:
            return expressions_pb2.SeriesExpression(log=expressions_pb2.LogExpression(channel_selection=channel))
        raise ValueError(f"Unsupported channel data type: {self.data_type}")

    def _series_summary_input(
        self,
        start: str | datetime | IntegralNanosecondsUTC,
        end: str | datetime | IntegralNanosecondsUTC,
        tags: Mapping[str, str] | None = None,
        buckets: int | None = None,
        resolution: int | None = None,
    ) -> execution_inputs_pb2.ExecutionInput:
        summarization = None
        if buckets is not None:
            summarization = execution_options_pb2.SeriesSummarization(
                bucket_count=execution_options_pb2.BucketCountSummary(bucket_count=buckets)
            )
        elif resolution is not None:
            summarization = execution_options_pb2.SeriesSummarization(
                fixed_resolution=execution_options_pb2.FixedResolutionSummary(resolution_nanos=resolution)
            )
        return execution_inputs_pb2.ExecutionInput(
            start=_SecondsNanos.from_flexible(start).to_proto(),
            end=_SecondsNanos.from_flexible(end).to_proto(),
            computation=computation_spec_pb2.ComputationSpec(
                series_summary=computation_spec_pb2.SeriesSummarySpec(
                    input=self._to_proto_compute_series(tags=tags), summarization=summarization
                )
            ),
            context=expressions_pb2.ComputeContext(),
        )

    def _decimate_request(
        self,
        start: str | datetime | IntegralNanosecondsUTC,
        end: str | datetime | IntegralNanosecondsUTC,
        tags: Mapping[str, str] | None = None,
        buckets: int | None = None,
        resolution: int | None = None,
    ) -> execution_results_pb2.ComputationResult:
        request = compute_pb2.ComputeRequest(input=self._series_summary_input(start, end, tags, buckets, resolution))
        with translate_grpc_errors():
            return self._clients.compute.Compute(request).result

    def _get_series_values_csv(
        self,
        start: api.Timestamp,
        end: api.Timestamp,
        relative_to: datetime | IntegralNanosecondsUTC | None = None,
        relative_resolution: _LiteralTimeUnit = "nanoseconds",
        *,
        enable_gzip: bool = True,
        tags: Mapping[str, str] | None = None,
    ) -> BinaryIO:
        """Get the channel data as a CSV file-like object.

        Args:
            start: Start timestamp
            end: End timestamp
            relative_to: If provided, timestamps are returned relative to the given timestamp
            relative_resolution: If timestamps are returned in relative time, the resolution to use.
            enable_gzip: If true, use gzip when exporting data from Nominal. This will almost always make export
                faster and use less bandwidth.
            tags: Tags to filter the series by

        Returns:
            A binary file-like object containing the CSV data
        """
        request = scout_dataexport_api.ExportDataRequest(
            channels=scout_dataexport_api.ExportChannels(
                time_domain=scout_dataexport_api.ExportTimeDomainChannels(
                    channels=[self._to_time_domain_channel(tags=tags)],
                    merge_timestamp_strategy=scout_dataexport_api.MergeTimestampStrategy(
                        # only one series will be returned, so no need to merge
                        none=scout_dataexport_api.NoneStrategy(),
                    ),
                    output_timestamp_format=_to_export_timestamp_format(
                        _to_export_timestamp_type(relative_to, relative_resolution)
                    ),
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
        response = self._clients.dataexport.export_channel_data(self._clients.auth_header, request)
        # note: the response is the same as the requests.Response.raw field, with stream=True on the request;
        # this acts like a file-like object in binary-mode.
        return cast(BinaryIO, response)


def _create_series_from_channel(
    channel_series: scout_compute_api.ChannelSeries, data_type: ChannelDataType | None
) -> scout_compute_api.Series:
    """Create a Series object based on the channel's data type.

    Args:
        channel_series: The channel series to use
        data_type: The data type of the channel

    Returns:
        A Series object appropriate for the channel's data type

    Raises:
        ValueError: If the channel's data type is not supported
    """
    if data_type == ChannelDataType.STRING:
        return scout_compute_api.Series(enum=scout_compute_api.EnumSeries(channel=channel_series))
    elif data_type in (ChannelDataType.DOUBLE, ChannelDataType.INT):
        return scout_compute_api.Series(numeric=scout_compute_api.NumericSeries(channel=channel_series))
    elif data_type == ChannelDataType.LOG:
        return scout_compute_api.Series(log=scout_compute_api.LogSeries(channel=channel_series))
    else:
        raise ValueError(f"Unsupported channel data type: {data_type}")


def _batch_series_counts(
    clients: Channel._Clients,
    channels: Sequence[Channel],
    tag_filters: scout_compute_api.TagFilters | None,
    start: api.Timestamp,
    end: api.Timestamp,
) -> list[tuple[Channel, int | None]]:
    """Check a batch of channels for data presence via a single batchGetSeriesCount call.

    Omit confirmed zeros. Pair each remaining channel with its series count or None for an unknown count.

    Note:
        Request may fail if rate limits are breached, too many series are queried, bounds are invalid
        (such as end < start), timeouts are reached, or otherwise if tag filters are invalid or contradictory.
        This will raise various ConjureHttpError exceptions.
    """
    time_range = api.Range(start=start, end=end)
    request = datasource_api.BatchGetSeriesCountRequest(
        requests=[
            datasource_api.GetSeriesCountRequest(
                data_source_rid=channel.data_source,
                channel=channel.name,
                range=time_range,
                tag_filters=tag_filters,
            )
            for channel in channels
        ]
    )
    response = clients.datasource.batch_get_series_count(clients.auth_header, request)

    return [
        (channel, result.series_count)
        for channel, result in zip(channels, response.responses, strict=True)
        if result.series_count != 0
    ]


def filter_channels_with_data(
    channels: Sequence[Channel],
    *,
    tags: Mapping[str, str] | None = None,
    start_time: datetime | IntegralNanosecondsUTC,
    end_time: datetime | IntegralNanosecondsUTC,
    num_workers: int = 8,
    batch_size: int = 200,
) -> Iterator[Channel]:
    """Yield channels that have data in the given time range, optionally filtered by tags.

    Uses batchGetSeriesCount to query data presence server-side in batched API calls. If a
    batch call fails, its channels are re-submitted individually into the same pool; a
    single-channel call that fails is treated as having no data and excluded.

    Args:
        channels: Channels to check for data presence.
        tags: If provided, only yield channels matching these tag key-value pairs.
        start_time: Start of the time range to check for data.
        end_time: End of the time range to check for data.
        num_workers: Number of concurrent API requests.
        batch_size: Max channels per API call.

    Yields:
        Channel objects for each input channel confirmed to have data in the range.
    """
    matches = _channels_with_series_counts(
        channels, tags=tags, start_time=start_time, end_time=end_time, num_workers=num_workers, batch_size=batch_size
    )
    multiple = [ch.name for ch, count in matches if count is not None and count > 1]
    if multiple:
        suffix = f", ... ({len(multiple) - 10} more)" if len(multiple) > 10 else ""
        logger.warning("%d channels matched multiple series: %s%s", len(multiple), ", ".join(multiple[:10]), suffix)
    yield from (ch for ch, count in matches if count is not None)


def _channels_with_series_counts(
    channels: Sequence[Channel],
    *,
    tags: Mapping[str, str] | None,
    start_time: datetime | IntegralNanosecondsUTC,
    end_time: datetime | IntegralNanosecondsUTC,
    num_workers: int,
    batch_size: int = 200,
) -> list[tuple[Channel, int | None]]:
    """Return matches in input order with their series count, or None if the check failed."""
    if not channels:
        return []

    clients = channels[0]._clients
    api_start = _SecondsNanos.from_flexible(start_time).to_api()
    api_end = _SecondsNanos.from_flexible(end_time).to_api()
    tag_filters = build_compute_tag_filter(tags)

    counts: dict[tuple[str, str], int | None] = {}
    still_failing: list[Channel] = []

    check_batch = functools.partial(
        _batch_series_counts,
        clients,
        tag_filters=tag_filters,
        start=api_start,
        end=api_end,
    )

    with concurrent.futures.ThreadPoolExecutor(max_workers=num_workers) as pool:
        pending: dict[concurrent.futures.Future[list[tuple[Channel, int | None]]], Sequence[Channel]] = {
            pool.submit(check_batch, batch): batch for batch in batched(channels, batch_size)
        }

        while pending:
            done, _ = concurrent.futures.wait(pending, return_when=concurrent.futures.FIRST_COMPLETED)
            for future in done:
                batch = pending.pop(future)
                try:
                    matched = future.result()
                except Exception:
                    # A single-channel request that failed is already a retry (or was submitted
                    # that way by the caller via batch_size=1); don't retry indefinitely.
                    if len(batch) == 1:
                        still_failing.extend(batch)
                        continue
                    logger.warning(
                        "Batch data-presence check failed for %d channels; retrying individually",
                        len(batch),
                    )
                    for ch in batch:
                        pending[pool.submit(check_batch, [ch])] = [ch]
                    continue

                counts.update(((ch.data_source, ch.name), count) for ch, count in matched)

    if still_failing:
        logger.warning(
            "Could not verify data presence for %d channels: %s",
            len(still_failing),
            ", ".join(ch.name for ch in still_failing),
        )
        counts.update(((ch.data_source, ch.name), None) for ch in still_failing)

    return [(ch, counts[key]) for ch in channels if (key := (ch.data_source, ch.name)) in counts]
