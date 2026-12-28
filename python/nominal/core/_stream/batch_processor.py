from __future__ import annotations

from typing import Sequence

from nominal_api import storage_writer_api

from nominal.core._stream.write_stream import LogItem
from nominal.ts import _SecondsNanos


def process_log_batch(
    batch: Sequence[LogItem],
    nominal_data_source_rid: str,
    auth_header: str,
    storage_writer: storage_writer_api.NominalChannelWriterService,
) -> None:
    by_channel: dict[str, list[storage_writer_api.LogPoint]] = {}
    for item in batch:
        point = storage_writer_api.LogPoint(
            timestamp=_SecondsNanos.from_nanoseconds(item.timestamp).to_api(),
            value=storage_writer_api.LogValue(message=item.value, args=dict(item.tags or {})),
        )
        by_channel.setdefault(item.channel_name, []).append(point)

    for channel in sorted(by_channel):
        request = storage_writer_api.WriteLogsRequest(channel=channel, logs=by_channel[channel])
        storage_writer.write_logs(auth_header, nominal_data_source_rid, request)
