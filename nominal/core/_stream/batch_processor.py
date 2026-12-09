from __future__ import annotations

import itertools
from typing import Sequence

from nominal_api import storage_writer_api

from nominal.core._stream.write_stream import BatchItem, LogItem, LogStream, WriteStream
from nominal.core.log import LogPoint


def process_log_batch(
    batch: Sequence[LogItem],
    nominal_data_source_rid: str,
    auth_header: str,
    storage_writer: storage_writer_api.NominalChannelWriterService,
) -> None:
    def _get_channel_name(batch_item: LogItem) -> str:
        return batch_item.channel_name

    # Not using BatchItem.sort_key, as we don't need to group by tags-- each log
    # has its own set of args when streamed.
    batches_by_channel = itertools.groupby(sorted(batch, key=_get_channel_name), key=_get_channel_name)
    requests = [
        storage_writer_api.WriteLogsRequest(
            logs=[
                LogPoint(batch_item.timestamp, batch_item.value, batch_item.tags or {})._to_conjure()
                for batch_item in batch_by_channel
            ],
            channel=channel,
        )
        for channel, batch_by_channel in batches_by_channel
    ]
    for request in requests:
        storage_writer.write_logs(auth_header, nominal_data_source_rid, request)


class PythonLogStream(WriteStream[str], LogStream):
    """Use the SDK's configured HTTP client to send log batches."""

    def _write_log_batch(self, channel: str, logs: Sequence[LogPoint]) -> None:
        # The background worker logs failures. A synchronous caller must receive the exception.
        self._process_batch([BatchItem(channel, log.timestamp, log.message, log.args) for log in logs])
