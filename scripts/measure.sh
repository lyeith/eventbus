#!/bin/bash
# Source area across all platforms, including untracked work and development
# adapters. Keep this informational: package size alone says nothing about cost.
set -euo pipefail
cd "$(dirname "$0")/.."
export LC_ALL=C
find_sources() {
  find "$@" -type f -name '*.go' ! -name '*_test.go' -print0
}
{
  find_sources . -maxdepth 1
  find_sources cmd internal
} | xargs -0 awk '
  FNR == 1 {
    owner = FILENAME
    sub(/\/[^\/]+$/, "", owner)
  }
  NF { lines[owner]++ }
  END { for (owner in lines) print owner, lines[owner] }
' | awk '
  { area[$1] += $2; total += $2 }
  END {
    for (owner in area) printf "%7d  %s\n", area[owner], owner
    printf "%7d  TOTAL\n", total
  }
' | sort -nr
