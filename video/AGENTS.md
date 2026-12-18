# Working on nominal-video

Use the [video build and test commands](CONTRIBUTING.md) from the repository root.
Cargo workspace checks include video. The default build skips it. Rebuild the
extension before testing Rust changes through Python.

- For a source, sink, or option, trace [arguments](src/args.rs) through the
  [pipeline](src/pipeline.rs). Follow a buffer across format changes and check
  the timestamp units and origin. If one sink fails, check the surviving branches.
- For reconnect or shutdown, follow [stream ownership](src/stream.rs),
  [bus events](src/bus.rs), and [retries](src/reconnect.rs). Check who wakes
  blocked callers and who tears down a replacement pipeline if close wins a race.
- For [Python bindings](src/py.rs), compare the [stubs](python/nominal/video/_video.pyi)
  and [callers](tests/). Trace the GIL and stream locks when a blocking call
  can invoke a Python callback, including [WHIP credential refresh](src/whip.rs).
