#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "=== 1. Building & Testing Debug, ThreadSanitizer, and Release ==="
make test-debug
make test-tsan
make release
ctest --test-dir build/release --output-on-failure

echo "=== 2. Running 32-thread stress & WAL recovery tests against Debug search_server ==="
python3 tests/stress_test.py --bin ./build/debug/search_server --port 18080
python3 tests/wal_recovery_test.py --bin ./build/debug/search_server --port 18090

echo "=== 3. Running 32-thread stress & WAL recovery tests against TSan search_server ==="
TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1" \
    python3 tests/stress_test.py --bin ./build/tsan/search_server --port 18081
TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1" \
    python3 tests/wal_recovery_test.py --bin ./build/tsan/search_server --port 18091

echo "=== 4. Running C++ Release benchmark ==="
./build/release/benchmark

echo "=== Milestone 4 verification PASSED ==="
