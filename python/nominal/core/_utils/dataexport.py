from __future__ import annotations

import io
from typing import TYPE_CHECKING, BinaryIO, Literal, Mapping, Protocol, Sequence, cast

from typing_extensions import Buffer

from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.protos.compute.v1 import expressions_pb2
from nominal.protos.dataexports.v1 import data_exports_pb2, data_exports_pb2_grpc
from nominal.protos.types import common_pb2
from nominal.protos.types.time import time_pb2
from nominal.ts import (
    Epoch,
    Iso8601,
    Relative,
    _AnyExportableTimestampType,
    _SecondsNanos,
    _to_proto_duration,
    _to_typed_timestamp_type,
)

if TYPE_CHECKING:
    from nominal.core.channel import Channel

MAX_EXPORT_COLUMNS = 10_000


def stream_channel_export(
    clients: Channel._Clients,
    channels: Sequence[Channel],
    start: _SecondsNanos,
    end: _SecondsNanos,
    *,
    file_format: Literal["csv", "matfile"] = "csv",
    timestamp_type: _AnyExportableTimestampType = "iso_8601",
    forward_fill_lookback: int | None = None,
    tags: Mapping[str, str] | None = None,
    enable_gzip: bool = True,
    buckets: int | None = None,
    resolution: int | None = None,
) -> BinaryIO:
    """Stream channel columns in a shared timestamp domain."""
    if buckets is not None and resolution is not None:
        raise ValueError("Only one of buckets or resolution may be provided")
    if buckets is not None:
        export_resolution = data_exports_pb2.ExportResolution(bucket_count=buckets)
    elif resolution is not None:
        export_resolution = data_exports_pb2.ExportResolution(step=_to_proto_duration(resolution, common_pb2.Duration))
    else:
        export_resolution = data_exports_pb2.ExportResolution(full=data_exports_pb2.FullResolution())
    definition = data_exports_pb2.ExportDefinition(
        time_domain=data_exports_pb2.TimeDomainColumns(
            columns=[
                data_exports_pb2.ExportColumn(name=channel.name, series=channel._to_proto_compute_series(tags=tags))
                for channel in channels
            ],
            gap_fill=data_exports_pb2.GapFill(leave_empty=data_exports_pb2.LeaveEmpty())
            if forward_fill_lookback is None or forward_fill_lookback == 0
            else data_exports_pb2.GapFill(
                forward_fill=data_exports_pb2.ForwardFill(
                    max_fill_duration=_to_proto_duration(forward_fill_lookback, common_pb2.Duration)
                )
            ),
            timestamp_format=export_timestamp_format(timestamp_type),
        ),
        context=expressions_pb2.ComputeContext(),
        start_time=start.to_google_timestamp(),
        end_time=end.to_google_timestamp(),
        resolution=export_resolution,
        format=data_exports_pb2.ExportFileFormat(matfile=data_exports_pb2.MatfileFormat())
        if file_format == "matfile"
        else data_exports_pb2.ExportFileFormat(csv=data_exports_pb2.CsvFormat()),
        compression=data_exports_pb2.EXPORT_COMPRESSION_GZIP
        if enable_gzip
        else data_exports_pb2.EXPORT_COMPRESSION_UNSPECIFIED,
    )
    return stream_export(clients.grpc_dataexport, definition)


class _ExportCall(Protocol):
    def __next__(self) -> data_exports_pb2.StreamExportResponse: ...
    def cancel(self) -> bool: ...


class _ExportStream(io.RawIOBase):
    """Adapt an export RPC to a binary stream, retaining at most one unread response chunk."""

    def __init__(self, call: _ExportCall) -> None:
        super().__init__()
        self._call = call
        self._pending = memoryview(b"")

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Buffer) -> int:
        if self.closed:
            raise ValueError("I/O operation on closed export stream")
        target = memoryview(buffer).cast("B")
        if not target:
            return 0
        while not self._pending:
            with translate_grpc_errors():
                response = next(self._call, None)
            if response is None:
                return 0
            self._pending = memoryview(response.data)
        size = min(len(target), len(self._pending))
        target[:size] = self._pending[:size]
        self._pending = self._pending[size:]
        return size

    def close(self) -> None:
        if not self.closed:
            self._call.cancel()
            self._pending = memoryview(b"")
        super().close()


def stream_export(
    service: data_exports_pb2_grpc.DataExportServiceStub, definition: data_exports_pb2.ExportDefinition
) -> BinaryIO:
    """Open an export as a buffered binary stream; the caller owns closing and cancellation."""
    with translate_grpc_errors():
        call = service.StreamExport(data_exports_pb2.StreamExportRequest(definition=definition))
    return cast(BinaryIO, io.BufferedReader(_ExportStream(call)))


def export_timestamp_format(timestamp_type: _AnyExportableTimestampType) -> data_exports_pb2.ExportTimestampFormat:
    timestamp = _to_typed_timestamp_type(timestamp_type)
    if isinstance(timestamp, Iso8601):
        return data_exports_pb2.ExportTimestampFormat(iso8601=data_exports_pb2.Iso8601Timestamps())
    if isinstance(timestamp, (Relative, Epoch)):
        offset = (
            _SecondsNanos.from_flexible(timestamp.start) if isinstance(timestamp, Relative) else _SecondsNanos(0, 0)
        )
        return data_exports_pb2.ExportTimestampFormat(
            relative=data_exports_pb2.RelativeTimestamps(
                relative_to=offset.to_google_timestamp(),
                unit=time_pb2.TimeUnit.Value(timestamp.unit.upper()),
            )
        )
    raise TypeError(f"Unsupported timestamp type for data export: {timestamp_type}")
