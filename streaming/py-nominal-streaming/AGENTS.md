# Python streaming binding

Trace an exported change through its PyO3 method in `src/`, its signature in
`python/nominal_streaming/_nominal_streaming.pyi`, the Python wrapper and its consumers.
For dataset streams, check the [SDK adapter](../../python/nominal/core/_stream/rust_write_stream.py).
Keep defaults, accepted values, and exception types consistent with the public entry point.

Check who owns any Python references while Rust is running detached from the
interpreter. A blocking drain or join may require detaching so that other Python
threads can make progress. Check repeated close and error paths for each resource
whose ownership changes.

The extension targets the CPython 3.11 stable ABI. Exercise changes to the SDK
adapter with the [local binding](../CONTRIBUTING.md#check-the-sdk-with-the-local-binding).
For packaging changes, [check the wheel](../CONTRIBUTING.md#test-an-installed-wheel)
and inspect its contents for the stub, `py.typed`, wrappers and compiled module.
A checkout import can hide missing files.
