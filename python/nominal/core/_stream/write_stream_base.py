from __future__ import annotations

import abc
from datetime import datetime
from types import TracebackType
from typing import Any, Mapping, Protocol, Self, Sequence, Type, TypeVar

from nominal.ts import IntegralNanosecondsUTC

StreamType = TypeVar("StreamType")
_ScalarT_contra = TypeVar("_ScalarT_contra", contravariant=True)


class ScalarWriteStream(Protocol[_ScalarT_contra]):
    """Common enqueue and lifecycle operations for scalar data and log messages."""

    @abc.abstractmethod
    def __enter__(self) -> Self:
        """Create the stream as a context manager."""

    @abc.abstractmethod
    def __exit__(
        self, exc_type: Type[BaseException] | None, exc_value: BaseException | None, traceback: TracebackType | None
    ) -> None:
        """Exit the stream and close out any used system resources."""

    @abc.abstractmethod
    def enqueue(
        self,
        channel_name: str,
        timestamp: str | datetime | IntegralNanosecondsUTC,
        value: _ScalarT_contra,
        tags: Mapping[str, str] | None = None,
    ) -> None:
        """Write a single value to the stream

        Args:
            channel_name: Name of the channel to upload data for.
            timestamp: Absolute timestamp of the data being uploaded.
            value: Value to write to the specified channel.
            tags: Key-value tags associated with the data being uploaded.

                **Note:** This *must* include all `required_tags` configured for the dataset.
        """

    def enqueue_batch(
        self,
        channel_name: str,
        timestamps: Sequence[str | datetime | IntegralNanosecondsUTC],
        values: Sequence[_ScalarT_contra],
        tags: Mapping[str, str] | None = None,
    ) -> None:
        """Add a sequence of messages to the queue to upload to Nominal.

        Messages are added one-by-one (with timestamp normalization) and flushed
        based on the batch conditions.

        Args:
            channel_name: Name of the channel to upload data for.
            timestamps: Absolute timestamps of the data being uploaded.
            values: Values to write to the specified channel.
            tags: Key-value tags associated with the data being uploaded.

                **Note:** This *must* include all `required_tags` configured for the dataset.
        """
        if len(timestamps) != len(values):
            raise ValueError(
                f"Expected equal numbers of timestamps and values! "
                f"Received {len(timestamps)} timestamp(s) vs. {len(values)} value(s)."
            )

        for timestamp, value in zip(timestamps, values):
            self.enqueue(channel_name, timestamp, value, tags)

    def enqueue_from_dict(
        self,
        timestamp: str | datetime | IntegralNanosecondsUTC,
        channel_values: Mapping[str, _ScalarT_contra],
        tags: Mapping[str, str] | None = None,
    ) -> None:
        """Write multiple channel values at a given timestamp using a flattened dictionary.

        Each key in the dictionary is treated as a channel name and the corresponding value
        is enqueued with the given timestamp.

        Args:
            timestamp: The shared timestamp to use for all items to enqueue.
            channel_values: A dictionary mapping channel names to their respective values.
            tags: Key-value tags associated with the data being uploaded.

                **Note:** This *should* include all `required_tags` configured for the dataset.
        """
        for channel, value in channel_values.items():
            self.enqueue(channel, timestamp, value, tags)

    @abc.abstractmethod
    def close(self, wait: bool = True) -> None:
        """Close the stream.
        Stops any process timeout threads, and flushes any remaining batches.

        Args:
            wait: If true, block until stream is closed.
        """


class WriteStreamBase(ScalarWriteStream[StreamType], abc.ABC):
    """A data stream also accepts array and struct points."""

    @abc.abstractmethod
    def enqueue_float_array(
        self,
        channel_name: str,
        timestamp: str | datetime | IntegralNanosecondsUTC,
        value: list[float],
        tags: Mapping[str, str] | None = None,
    ) -> None:
        """Write an array of floats to the stream at a single timestamp.

        Args:
            channel_name: Name of the channel to upload data for.
            timestamp: Absolute timestamp of the data being uploaded.
            value: List of float values to write to the specified channel.
            tags: Key-value tags associated with the data being uploaded.

                **Note:** This *must* include all `required_tags` configured for the dataset.
        """

    @abc.abstractmethod
    def enqueue_string_array(
        self,
        channel_name: str,
        timestamp: str | datetime | IntegralNanosecondsUTC,
        value: list[str],
        tags: Mapping[str, str] | None = None,
    ) -> None:
        """Write an array of strings to the stream at a single timestamp.

        Args:
            channel_name: Name of the channel to upload data for.
            timestamp: Absolute timestamp of the data being uploaded.
            value: List of string values to write to the specified channel.
            tags: Key-value tags associated with the data being uploaded.

                **Note:** This *must* include all `required_tags` configured for the dataset.
        """

    @abc.abstractmethod
    def enqueue_struct(
        self,
        channel_name: str,
        timestamp: str | datetime | IntegralNanosecondsUTC,
        value: dict[str, Any],
        tags: Mapping[str, str] | None = None,
    ) -> None:
        """Write a struct (dict) to the stream at a single timestamp.

        Args:
            channel_name: Name of the channel to upload data for.
            timestamp: Absolute timestamp of the data being uploaded.
            value: Dict to write to the specified channel. Must be JSON-serializable.
            tags: Key-value tags associated with the data being uploaded.

                **Note:** This *must* include all `required_tags` configured for the dataset.
        """
