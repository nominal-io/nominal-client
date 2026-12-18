---
name: reviewing-streaming-changes
description: Review dataset and log writers in nominal-streaming, their PyO3 bindings and Python SDK adapters. Trace batching, shutdown, delivery failures and caller compatibility.
---

# Review a streaming change

Start with one observable promise. If a caller writes two points and closes a file
stream before a batch fills, when can the caller read both points back?

1. **Identify the implementation.** Use the [streaming guide](../../../streaming/AGENTS.md)
   to find the writer. For Python, follow the [SDK factory](../../../python/nominal/core/_stream/factory.py)
   and verify which backend the test selects. For example, the context-exit drain
   test in [the SDK suite](../../../python/tests/core/test_write_stream_implementation.py)
   exercises `experimental.stream_v2`. It gives no evidence about the Rust workers.
2. **Follow accepted work.** For datasets, trace enqueue through `batch_processor`,
   `request_dispatcher` and the selected consumer. For logs, follow pending records,
   buffered bytes and delivery errors. Compare partial and full batches. On failure,
   check the configured retry or fallback path and what the caller can observe.
3. **Check shutdown order.** Find who stops admission, drains work and joins workers.
   In the [dataset binding](../../../streaming/py-nominal-streaming/src/nominal_dataset_stream.rs),
   dropping the stream needs the runtime alive. Check which waits release the GIL.
   The [SDK adapter](../../../python/nominal/core/_stream/rust_write_stream.py) opens in
   `_from_dataset` and accepts writes before entering a context. Its legacy `flush()`
   warns and does no work. Check the drain at `close()`.
4. **Look for evidence at the destination.** The [batch tests](../../../streaming/py-nominal-streaming/tests/test_numpy_batch.py)
   read Avro records after close. The [log tests](../../../streaming/py-nominal-streaming/tests/test_log_stream.py)
   also check failed delivery. An enqueue count alone cannot prove delivery.
   For local validation across PyO3, use the [binding guide](../../../streaming/py-nominal-streaming/AGENTS.md)
   to distinguish checkout tests from installed-wheel checks. In a static review,
   inspect the test paths and identify missing evidence without running commands.

For each finding, name the entry point, the observable consequence and a focused
remedy. Distinguish an untested path from a demonstrated bug.
