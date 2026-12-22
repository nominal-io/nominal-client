"""Measure NumPy-to-disk throughput, including close and a final fsync."""

import os
import tempfile
import time
from pathlib import Path

import numpy as np
from nominal_streaming import AvroWriter


def main() -> None:
    """Write 20,971,520 double points with distinct Unix nanosecond timestamps."""
    batch_size = 65_536
    batches = 320
    # Keep input generation outside the timed region.
    times = np.arange(batch_size * batches, dtype=np.int64)
    times *= 100_000
    times += 1_767_268_800_000_000_000
    values = np.sin(0.001 * np.arange(batch_size * batches))
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "telemetry.avro"
        start = time.perf_counter()
        with AvroWriter(path) as writer:
            for offset in range(0, times.size, batch_size):
                batch = slice(offset, offset + batch_size)
                writer.write_batch("sensor/0", times[batch], values[batch])
        with path.open("ab") as file:
            os.fsync(file.fileno())
        elapsed = time.perf_counter() - start
        print(f"{times.size / elapsed / 1e6:.2f} Mpoints/s, {path.stat().st_size} bytes")


if __name__ == "__main__":
    main()
