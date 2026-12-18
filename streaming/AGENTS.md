# Streaming

Follow the [Rust guide](../rust/AGENTS.md) for changes to either crate. Identify the
affected path before choosing tests.

- [Dataset streams](nominal-streaming/src/stream.rs) batch points and pass requests
  to a [consumer](nominal-streaming/src/consumer.rs). [Log streams](nominal-streaming/src/log/stream.rs)
  have their own queue and delivery errors. Use the [streaming review skill](../.agents/skills/reviewing-streaming-changes/SKILL.md)
  when changing either writer.
- The [client](nominal-streaming/src/client.rs) also serves the Rust SDK. For example,
  [multipart ingest](../rust/client/nominal/src/core/ingest/multipart.rs) uses
  `ConjureClient` without opening a dataset stream. Check those callers when changing
  transport, authentication or request metadata.
- Follow the [binding guide](py-nominal-streaming/AGENTS.md) when a changed type,
  default, error or lifecycle reaches Python, including through a Rust-only diff.
