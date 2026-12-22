#!/usr/bin/env bash
# Use only installed distributions in the test interpreter. Unselected siblings resolve from PyPI.
set -euo pipefail
python3 ci/rehearsal.py verify
shopt -s nullglob
wheels=(bundle/dist/*-any.whl)
if (( ! ${#wheels[@]} )); then exit 0; fi
export UV_PROJECT_ENVIRONMENT="$RUNNER_TEMP/consumer"
uv sync --locked --all-packages --all-extras --no-install-workspace \
    --no-install-package nominal-streaming --no-install-package nominal-video
python="$UV_PROJECT_ENVIRONMENT/bin/python"
# Named constraints pin the bytes without adding a missing SDK dependency.
native=(bundle/dist/*-cp311-abi3-manylinux*x86_64.whl)
for wheel in "${native[@]}"; do
    file="${wheel##*/}"
    echo "${file%%-*} @ file://$PWD/$wheel"
done > "$RUNNER_TEMP/native.txt"
uv pip install --python "$python" --only-binary :all: --no-sources --constraints "$RUNNER_TEMP/native.txt" \
    'nominal[video,ibis,tdms]' "${wheels[@]}"
"$python" -I - "${native[@]}" <<'PYTHON'
import json
import sys
from importlib.metadata import distribution
from pathlib import Path

for wheel in map(Path, sys.argv[1:]):
    installed = distribution(wheel.name.split("-")[0])
    if json.loads(installed.read_text("direct_url.json"))["url"] != wheel.resolve().as_uri():
        raise SystemExit(f"Expected installed candidate {wheel.name}")
PYTHON
uv pip check --python "$python"
video=(bundle/dist/nominal_video-*-manylinux_2_35_x86_64.whl)
sudo apt-get update
sudo apt-get install -y --no-install-recommends ffmpeg gstreamer1.0-plugins-base gstreamer1.0-plugins-good \
        gstreamer1.0-plugins-bad gstreamer1.0-plugins-ugly gstreamer1.0-libav gstreamer1.0-nice gstreamer1.0-x
if (( ${#video[@]} )); then
    "$python" -I video/tests/check_wheel.py manylinux_2_35_x86_64 --installed "${video[0]}" --suite smoke
fi
cd "$RUNNER_TEMP"
"$python" -I -m pytest --import-mode=importlib --no-cov -c "$GITHUB_WORKSPACE/pyproject.toml" \
    "$GITHUB_WORKSPACE/python/tests" --ignore="$GITHUB_WORKSPACE/python/tests/e2e"
