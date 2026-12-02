"""Stage frame-homogeneous CSV sources without changing the import wire format."""

from __future__ import annotations

import csv
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import IO, Iterator


@dataclass(frozen=True)
class _FrameCsv:
    frame_id: str
    path: Path
    point_count: int


def _frame_index(header: list[str] | None, frame_column: str) -> int:
    if not header:
        raise ValueError("Point-cloud CSV has no header")
    normalized = [column.strip() for column in header]
    if normalized.count(frame_column) != 1:
        raise ValueError(f"frame_column {frame_column!r} must name exactly one CSV column")
    return normalized.index(frame_column)


@contextmanager
def _stage_frame_csvs(path: Path, frame_column: str) -> Iterator[tuple[_FrameCsv, ...]]:
    """Group interleaved rows with bounded open files and preserve the original columns.

    Frame IDs are opaque strings after whitespace trimming. Zero is a valid ID.
    Sources live until this context exits, including when downstream ingestion fails.
    """
    with TemporaryDirectory(prefix="nominal-spatial-frames-") as directory:
        root = Path(directory)
        frames: dict[str, tuple[Path, int]] = {}
        handles: OrderedDict[str, IO[str]] = OrderedDict()
        try:
            with path.open(newline="", encoding="utf-8") as source:
                reader = csv.reader(source)
                header = next(reader, None)
                index = _frame_index(header, frame_column)
                assert header is not None
                for row in reader:
                    if not any(value.strip() for value in row):
                        continue
                    if len(row) != len(header):
                        raise ValueError(f"CSV row {reader.line_num} has a different column count from its header")
                    frame_id = row[index].strip()
                    if not frame_id:
                        raise ValueError(f"frame_column {frame_column!r} has no frame ID on line {reader.line_num}")
                    if frame_id not in frames:
                        frames[frame_id] = (root / f"frame-{len(frames):08d}.csv", 0)
                    frame_path, count = frames[frame_id]
                    handle = handles.pop(frame_id, None)
                    if handle is None:
                        if len(handles) == 32:
                            _, oldest = handles.popitem(last=False)
                            oldest.close()
                        handle = frame_path.open("a", newline="", encoding="utf-8")
                        if count == 0:
                            csv.writer(handle).writerow(header)
                    csv.writer(handle).writerow(row)
                    handles[frame_id] = handle
                    frames[frame_id] = (frame_path, count + 1)
            if not frames:
                raise ValueError("Frame-partitioned CSV has no data rows")
        finally:
            for handle in handles.values():
                handle.close()
        yield tuple(_FrameCsv(frame_id, frame_path, count) for frame_id, (frame_path, count) in frames.items())
