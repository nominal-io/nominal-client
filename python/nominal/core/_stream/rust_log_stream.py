from __future__ import annotations

from datetime import datetime, timedelta
from types import TracebackType
from typing import Mapping, Self, Sequence

from nominal_streaming import NominalLogStream

from nominal.core._clientsbunch import HasScoutParams
from nominal.core._stream.write_stream import LogStream
from nominal.core.log import LogPoint
from nominal.ts import IntegralNanosecondsUTC, _SecondsNanos


class RustLogStream(LogStream):
    """Adapt the native log writer to SDK timestamps, batch enqueues and stream lifecycle."""

    def __init__(self, clients: HasScoutParams, dataset_rid: str, batch_size: int, max_wait: timedelta) -> None:
        self._stream = (
            NominalLogStream.create(
                clients.auth_header.removeprefix("Bearer "),
                clients.api_base_url,
                max_points_per_batch=batch_size,
                max_request_delay_secs=max_wait.total_seconds(),
                num_upload_workers=1,
            )
            .with_core_consumer(dataset_rid)
            .open()
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        try:
            self.close()
        except Exception as delivery_error:
            if exc is None:
                raise
            exc.add_note(f"Closing the log stream also failed: {delivery_error}")

    def enqueue(
        self,
        channel_name: str,
        timestamp: str | datetime | IntegralNanosecondsUTC,
        value: str,
        tags: Mapping[str, str] | None = None,
    ) -> None:
        self._stream.enqueue(channel_name, _SecondsNanos.from_flexible(timestamp).to_nanoseconds(), value, args=tags)

    def _write_log_batch(self, channel: str, logs: Sequence[LogPoint]) -> None:
        for log in logs:
            self._stream.enqueue(channel, log.timestamp, log.message, args=log.args)
        self._stream.flush()

    def flush(self, wait: bool = True, timeout: float | None = None) -> None:
        """Drain native uploads. The Rust writer always waits and has no caller-supplied deadline."""
        if wait and timeout is not None:
            raise ValueError("Use implementation='python' for a timed flush.")
        self._stream.flush()

    def close(self, wait: bool = True) -> None:
        self._stream.close(wait=wait)
