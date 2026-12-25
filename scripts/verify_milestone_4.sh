#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "=== 1. Building Debug, ThreadSanitizer, and Release ==="
make debug
make tsan
make release

echo "=== 2. Running 32-thread stress test against Debug search_server (port 18080) ==="
python3 tests/stress_test.py --bin ./build/debug/search_server --port 18080

echo "=== 3. Running 32-thread stress test against TSan search_server (port 18081) ==="
TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1" \
    python3 tests/stress_test.py --bin ./build/tsan/search_server --port 18081

echo "=== 4. Running C++ Release benchmark ==="
./build/release/benchmark

echo "=== Milestone 4 verification PASSED ==="
