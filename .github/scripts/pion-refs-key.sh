#!/usr/bin/env bash
# Cache key of pion's compiler records for one commit. Recording (pion-refs.yml)
# and planning (rust-parity.yml) must agree on it.
# Usage: pion-refs-key.sh <commit-sha>
# Change the versions here together with the workflows that install them.
set -euo pipefail
echo "pion-refs-v0.2.0-nightly-2026-06-04-allfeatures-${RUNNER_OS:-Linux}-${RUNNER_ARCH:-X64}-$1"
