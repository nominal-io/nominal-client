from __future__ import annotations

from dataclasses import dataclass
from typing import Self

from nominal.protos.datasets.v1 import dataset_files_pb2
from nominal.ts import (
    IntegralNanosecondsDuration,
    IntegralNanosecondsUTC,
)


@dataclass(frozen=True)
class Bounds:
    """Start and end timestamps of a time interval, in UTC nanoseconds."""

    start: IntegralNanosecondsUTC
    end: IntegralNanosecondsUTC

    @property
    def duration(self) -> IntegralNanosecondsDuration:
        """Length of the interval, in nanoseconds."""
        return self.end - self.start

    @classmethod
    def _from_proto(cls, bounds: dataset_files_pb2.DataBounds) -> Self:
        return cls(start=bounds.start.ToNanoseconds(), end=bounds.end.ToNanoseconds())
