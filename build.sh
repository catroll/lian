#!/usr/bin/env bash
set -euo pipefail

# Build the legacy lian distribution. Requires the `build` package
# (installed by `make install`).
python3 -m build "$@"
