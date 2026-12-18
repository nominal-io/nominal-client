#!/usr/bin/env bash
cd -- "$(dirname -- "$0")/.." || exit 1

# Linux wheels use the host GStreamer installation at runtime.
exec maturin build --locked --compatibility manylinux_2_35 --auditwheel skip --out dist
