# Streaming

`nominal-streaming/src/stream.rs` owns dataset writers and buffered points;
`nominal-streaming/src/consumer.rs` owns delivery to a consumer.
The log stream has a separate implementation under `nominal-streaming/src/log/`.
Check which pipeline the change actually touches.

For a change to enqueue, batching, retries, or shutdown, trace an accepted point
through the final flush. Who signals shutdown, who waits, and which runtime must
still be alive? Exercise the partially filled batch as well as the size-triggered
flush. Keep deterministic failure and retry tests beside the owner.

Follow the [binding guide](py-nominal-streaming/AGENTS.md) and the
[Python SDK contract guide](../../.agents/conventions/sdk.md) when behavior reaches
the installed wheel. The installed-wheel check sends points through
`Dataset.get_write_stream` and observes the bytes delivered before close returns.
