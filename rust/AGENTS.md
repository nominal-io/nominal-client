# Rust SDK, CLI and streaming

Use the root Cargo workspace. `rust/client/nominal` owns the SDK,
`rust/client/nominal-cli` owns the CLI, and `rust/streaming` owns the writer and its
Python extension. Start with the changed crate's public entry point and follow the call
into the crate that owns the behavior.

- When changing an async operation, identify who owns its task, channel, and runtime.
  Check what happens to accepted work on cancellation, a send error, and shutdown.
  Keep blocking I/O and thread joins off executor threads that must make progress.
- Preserve the error information a caller needs to distinguish retryable failures,
  rejected input, and partially completed work. Trace the error to its SDK, CLI, or
  Python boundary before changing its type or message.
- Check changes to public types, feature defaults, and dependency versions against
  consumers outside the workspace. A published path dependency needs a registry
  version requirement. Inspect the packaged manifest when changing those edges.
- A CLI-only change calls for the affected command, its exit status, stdout/stderr,
  and its tests. A shared streaming change also needs the
  [streaming](streaming/AGENTS.md) and [Python binding](streaming/py-nominal-streaming/AGENTS.md)
  routes, even when the diff contains only Rust.
