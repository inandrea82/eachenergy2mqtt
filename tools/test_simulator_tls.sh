#!/bin/sh
# Run the full suite in the local Alpine image with two ephemeral trust roots.
set -eu
cd "$(dirname "$0")/.."
certs=$(mktemp -d)
trap 'rm -rf "$certs"' EXIT
PYTHONPATH=src python3 -B - "$certs" <<'PY'
from pathlib import Path
import sys
from tools.simulator_certs import issue
for name in ("trusted", "other"):
    issue(Path(sys.argv[1]) / name, ["127.0.0.1"])
PY
docker run --rm --network none -v "$PWD:/project:ro" -w /project \
    -v "$certs:/tmp/tls-fixtures:ro" -e SIMULATOR_TEST_CERTS=/tmp/tls-fixtures \
    -e PYTHONPATH=/project/src eachenergy2mqtt:local \
    python -B -W error::ResourceWarning -m unittest discover -s tests
