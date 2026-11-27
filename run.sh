#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
if [[ $# -ne 2 ]]; then echo "usage: ./run.sh <raw_dir> <out_dir>" >&2; exit 2; fi
python "$ROOT/src/pipeline.py" "$1" "$2"
