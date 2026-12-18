#!/usr/bin/env bash
# Linux wheels use the host GStreamer installation at runtime.
exec maturin build --profile video-release --compatibility manylinux_2_35 --auditwheel skip --out dist
