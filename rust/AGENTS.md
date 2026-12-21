# Rust workspace

Use the [root Cargo workspace](../Cargo.toml). Start at the changed entry point
in the [SDK](client/nominal/src/lib.rs), [nomctl](client/nominal-cli/src/main.rs),
[streaming library](../streaming/nominal-streaming/src/lib.rs) or [video crate](../video/src/lib.rs).
Follow the call to the crate that owns the behavior and check the affected callers.

- Check dependency features on each consumer. Before consolidating versions, inspect
  the public types and transport behavior each crate relies on. For example, the
  streaming upload API exposes reqwest 0.13 types while the SDK and CLI use 0.12.
- When changing an async operation, identify who owns its task, channel, and runtime.
  Check what happens to accepted work on cancellation, a send error, and shutdown.
  Keep blocking I/O and thread joins off executor threads that must make progress.
- Preserve the error information a caller needs to distinguish retryable failures,
  rejected input, and partially completed work. Trace the error to its SDK, CLI, or
  Python boundary before changing its type or message.
- Check changes to public types, feature defaults, and dependency versions against
  consumers outside the workspace. A published path dependency needs a registry
  version requirement. Inspect the packaged manifest when changing those edges.
- For CLI-only changes, check the affected command, exit status, stdout, stderr and tests.
- The SDK re-exports `nominal_streaming` as `nominal::streaming`. Follow the
  [streaming guide](../streaming/AGENTS.md) for changes to that surface.
