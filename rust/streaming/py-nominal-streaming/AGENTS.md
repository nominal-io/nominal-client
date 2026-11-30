# Python streaming binding

Trace an exported change through its PyO3 method in `src/`, its signature in
`python/nominal_streaming/_nominal_streaming.pyi`, the Python wrapper, and the
[SDK adapter](../../../python/nominal/core/_stream/rust_write_stream.py).
Keep defaults, accepted values, and exception types consistent with the public entry point.

Check who owns any Python references while Rust is running detached from the
interpreter. A blocking drain or join may require detaching so that other Python
threads can make progress. Check repeated close and error paths for each resource
whose ownership changes.

The extension uses the CPython 3.11 stable ABI. Run binding tests against the built
wheel and exercise the SDK consumer with that same wheel. A checkout import can
hide a missing stub, Python file, or compiled module in the distribution.
