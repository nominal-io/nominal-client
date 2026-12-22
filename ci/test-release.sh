#!/usr/bin/env bash
# The root recipe supplies a complete set. CI can resolve unselected siblings from PyPI.
set -euo pipefail
root="$PWD"
scratch=$1
source_dir=$2
mode=$3
shift 3
[[ $# -gt 0 ]] || { echo "Expected at least one candidate wheel" >&2; exit 1; }
export UV_PROJECT_ENVIRONMENT="$scratch/consumer"
uv sync --locked --all-packages --all-extras --no-install-workspace \
    --no-install-package nominal-streaming --no-install-package nominal-video

# Constraints let the SDK's own metadata determine which packages must install.
# Never mask a missing native dependency by explicitly requesting its wheel.
case "$mode" in
    complete) export UV_NO_INDEX=1 ;;
    partial) ;;
    *) exit 1 ;;
esac
uv run --no-sync python -I - "$source_dir" "$@" > "$scratch/wheels.txt" <<'PYTHON'
import sys
from pathlib import Path

for name in sys.argv[2:]:
    wheel = (Path(sys.argv[1]) / name).resolve(strict=True)
    print(wheel.name.split("-")[0], "@", wheel.as_uri())
PYTHON
uv pip install --python "$UV_PROJECT_ENVIRONMENT" --only-binary :all: --no-sources \
    --constraints "$scratch/wheels.txt" 'nominal[video,ibis,tdms]'
uv pip check --python "$UV_PROJECT_ENVIRONMENT"
uv run --no-sync python -I - "$scratch/wheels.txt" <<'PYTHON'
import json
import sys
from importlib.metadata import distribution
from pathlib import Path

for constraint in Path(sys.argv[1]).read_text().splitlines():
    name, url = constraint.split(" @ ")
    if json.loads(distribution(name).read_text("direct_url.json") or "{}").get("url") != url:
        raise SystemExit(f"Expected installed candidate {url}")
PYTHON

cd "$scratch"
# TDMS exports its public adapters on import. It has no separate pytest suite.
if grep -q '^nominal_tdms @ ' wheels.txt; then
    uv run --project "$root" --no-sync python -I -c 'import nominal.tdms'
fi
# Extension-only builds resolve a released SDK. Its API can predate this checkout's SDK tests.
if grep -q '^nominal @ ' wheels.txt; then
    tests="$root/python/tests"
elif grep -q '^nominal_ibis @ ' wheels.txt; then
    tests="$root/python/tests/ibis"
else
    # The import check is sufficient only when TDMS is the sole candidate.
    grep -q '^nominal_tdms @ ' wheels.txt
    exit 0
fi
uv run --project "$root" --no-sync python -I -m pytest --import-mode=importlib --no-cov \
    -c "$root/pyproject.toml" "$tests" --ignore="$root/python/tests/e2e"
