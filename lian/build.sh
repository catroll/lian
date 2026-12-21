#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
# Build the legacy lian distribution. Requires the `build` package
# (installed by `make install`).
python3 -m build "$@"
