"""Test that streaming works from a worker thread (not the main thread).

This test verifies the fix for the signal handler threading issue.
Before the fix, this would raise:
    ValueError: signal only works in main thread of the main interpreter

Usage:
    uv run --no-project --python streaming/.venv python streaming/py-nominal-streaming/examples/test_worker_thread.py
"""

import logging
import threading
import time

from nominal.core import NominalClient
from nominal_streaming import NominalDatasetStream, PyNominalStreamOpts

logger = logging.getLogger(__name__)

if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    num_rows = 100_000
    num_batches = 1000
    client = NominalClient.from_profile("staging")
    dataset = client.create_dataset("py-nominal-streaming threading test")

    auth_header = client._clients.auth_header.split()[-1]
    base_api_url = client._clients.authentication._uri

    logger.info("Streaming to dataset %s", dataset.nominal_url)

    error_holder: list[Exception] = []

    def worker() -> None:
        try:
            stream = (
                NominalDatasetStream(
                    auth_header=auth_header,
                    opts=PyNominalStreamOpts(
                        num_upload_workers=16,
                        max_buffered_requests=4,
                        num_runtime_workers=20,
                        max_points_per_batch=100_000,
                        base_api_url=base_api_url,
                    ),
                )
                .enable_logging("info")
                .with_core_consumer(dataset.rid)
            )

            start_time = time.time()
            offset = 1.0 / 1600
            curr_offset = 0.0
            values = [1.3 + idx for idx in range(num_rows)]

            with stream:
                for batch_idx in range(num_batches):
                    batch_build_start = time.time()
                    timestamps = [int((start_time + curr_offset + offset * idx) * 1e9) for idx in range(num_rows)]
                    curr_offset += num_rows * offset
                    batch_build_end = time.time()
                    stream.enqueue_batch("worker_thread_channel", timestamps, values)
                    batch_enqueue_end = time.time()

                    logger.info(
                        "Batch took %f seconds; build took %f seconds; enqueue took %f seconds",
                        batch_enqueue_end - batch_build_start,
                        batch_build_end - batch_build_start,
                        batch_enqueue_end - batch_build_end,
                    )
                enqueue_end = time.time()
            end_time = time.time()

            logger.info(
                "Overall: %f seconds to enqueue; %f seconds to flush, %f seconds overall",
                enqueue_end - start_time,
                end_time - enqueue_end,
                end_time - start_time,
            )
        except Exception as e:
            error_holder.append(e)

    thread = threading.Thread(target=worker, name="nominal-write-thread-0")
    thread.start()
    thread.join()

    if error_holder:
        dataset.archive()
        logger.info("Archived dataset %s", dataset.nominal_url)
        raise error_holder[0]

    dataset.archive()
    logger.info("Archived dataset %s", dataset.nominal_url)
    logger.info("SUCCESS: Worker thread streaming completed without error")
