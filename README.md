# InMemorySearchEngine

A thread-safe C++20 in-memory TF-IDF search engine built from scratch using only the C++20 STL and POSIX APIs (`poll`, sockets, pipes).

## Architecture

```
                         Clients / Stress Test / Benchmarks
                                         │
                             TCP :8080   ▼
+-------------------------------------------------------------------------+
|  SearchServer (include/server.hpp, src/server.cpp)                      |
|  poll() + wakeup-pipe reactor -> Bounded ThreadPool (include/thread_pool.hpp)
+----------------------------------------+--------------------------------+
                                         │
                                         ▼
+-------------------------------------------------------------------------+
|  SearchEngine (include/search_engine.hpp)                               |
|                                                                         |
|  1. Normalize query: Tokenizer::canonical_query_key() (lowercase,       |
|     non-alnum split, stop-word filter, sorted deduplicated key)         |
|  2. Cache lookup: key = "<canonical_key>#<k>" @ index_.version()        |
|                                                                         |
|  +-------------------------------------------------------------------+  |
|  |  LRUCache (include/lru_cache.hpp)                                 |  |
|  |  - 16 shards (SplitMix64 hash -> per-shard std::mutex)            |  |
|  |  - std::list + std::unordered_map O(1) get/put/eviction           |  |
|  |  - Version-tagged lazy O(1) stale eviction on index writes        |  |
|  +----------------------------------+--------------------------------+  |
|                                     │ miss / version mismatch           |
|                                     ▼                                   |
|  +-------------------------------------------------------------------+  |
|  |  InvertedIndex (include/inverted_index.hpp)                       |  |
|  |  - std::shared_mutex (parallel shared_lock search, unique_lock    |  |
|  |    add_document / remove_document, atomic version_ counter)       |  |
|  |  - term -> postings ({doc_id, tf})                                |  |
|  |  - Smooth IDF = ln((N + 1) / (df + 1)) + 1.0                      |  |
|  |  - Min-heap top-K extraction, deterministic doc_id tie-break      |  |
|  +-------------------------------------------------------------------+  |
+-------------------------------------------------------------------------+
```

## Quick Start

### Build & Verify (Ubuntu / WSL2)
```bash
make test-debug                    # Debug (-O0 -g) unit tests (4 suites)
make test-tsan                     # ThreadSanitizer (-fsanitize=thread -g)
make release                       # Release (-O3 -DNDEBUG) binaries

bash scripts/verify_milestone_3.sh # Full Debug, TSan, Release + 32-thread stress
python3 scripts/benchmark.py       # LRU Cache OFF vs ON benchmark
```

### Run `search_server` Locally
```bash
./build/release/search_server --host 127.0.0.1 --port 8080 \
  --threads 8 --queue-size 1024 --cache-capacity 1024 --cache-shards 16
```

### Wire Protocol Commands (`\n`-terminated)
- `PING` → `PONG\n`
- `INDEX <doc_id> <text>` → `OK\n`
- `GET <doc_id>` → `DOC <text>\n` | `NOT_FOUND\n`
- `DELETE <doc_id>` → `DELETED\n` | `NOT_FOUND\n`
- `SEARCH <k> <query>` → `RESULTS <count>\n` (`HIT <doc_id> <score>\n` × count) `END_RESULTS\n`
- `STATS` → `STATS docs=<N> vocab=<V> version=<ver> cache_size=<sz> cache_cap=<cap> hits=<h> misses=<m> evictions=<e> stale=<st>\n`
- `QUIT` → `BYE\n`

---

## Measured Results (Real Observed Outputs)

> Environment: Ubuntu 24.04 on WSL2 (`g++ 15.2.0`, C++20, `-Wall -Wextra -Wpedantic`).

### 1. Unit, Concurrency & ThreadSanitizer Tests (`ctest`)
All 4 test suites passed with **0 compiler warnings** and **0 data races**:
- **Debug (`build/debug`)**: `4/4` passed (`0.19s`) — `milestone_1_unit` (`0.04s`), `milestone_2_lru` (`0.01s`), `milestone_2_unit` (`0.04s`), `milestone_3_unit` (`0.04s`).
- **ThreadSanitizer (`build/tsan`, `-fsanitize=thread -g`)**: `4/4` passed (`0.39s`) — `milestone_1_unit` (`0.11s`), `milestone_2_lru` (`0.05s`), `milestone_2_unit` (`0.10s`), `milestone_3_unit` (`0.08s`).
- **Release (`build/release`, `-O3`)**: `4/4` passed (`0.12s`) — `milestone_1_unit` (`0.02s`), `milestone_2_lru` (`0.01s`), `milestone_2_unit` (`0.01s`), `milestone_3_unit` (`0.03s`).

### 2. 32-Thread TCP Stress Test (`scripts/verify_milestone_3.sh`)
Running `tests/stress_test.py --threads 32 --ops 150` against `search_server --threads 8 --queue-size 1024 --cache-capacity 128 --cache-shards 16`:
- **Debug `search_server`**:
  ```text
  stress_test PASSED: threads=32 total_ops=28864 elapsed=3.296s throughput=8756.8 ops/s stats={'docs': 10, 'vocab': 4, 'version': 9610, 'cache_size': 128, 'cache_cap': 128, 'hits': 1491, 'misses': 8109, 'evictions': 4673, 'stale': 2968}
  ```
- **TSan `search_server` (`-fsanitize=thread -g`)**:
  ```text
  stress_test PASSED: threads=32 total_ops=28864 elapsed=3.494s throughput=8261.1 ops/s stats={'docs': 10, 'vocab': 4, 'version': 9610, 'cache_size': 128, 'cache_cap': 128, 'hits': 1406, 'misses': 8194, 'evictions': 4673, 'stale': 2929}
  [tsan] server_exit=0 stress_exit=0 (0 ThreadSanitizer warnings)
  ```

### 3. Benchmark: Sharded LRU Cache OFF vs ON (`scripts/benchmark.py`)

#### 2,000-Document Corpus (`python3 scripts/benchmark.py --bin ./build/release/search_server`)
| Workload | Ops | Elapsed | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Cache Hit Rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1T `SEARCH` (LRU Cache OFF) | 2000 | 0.490s | 4080.0 | 0.244 | 0.212 | 0.400 | 0.474 | 0.0% |
| 1T `SEARCH` (LRU Cache ON, 16 shards) | 2000 | 0.246s | 8145.3 | 0.122 | 0.120 | 0.151 | 0.188 | 99.5% |
| 16T Concurrent `SEARCH` (Cache OFF) | 6400 | 0.781s | 8190.9 | 1.907 | 1.728 | 3.827 | 4.870 | 0.0% |
| 16T Concurrent `SEARCH` (Cache ON, 16 shards) | 6400 | 0.765s | 8362.5 | 1.860 | 1.659 | 3.852 | 5.181 | 99.8% |
| 16T Mixed (`12R/4W`, Cache ON) | 4000 | 0.502s | 7968.9 | 1.927 | 1.741 | 3.927 | 5.131 | 16.4% |

- `Speedup (Cache ON vs OFF)`: **2.00x** (1T), **1.02x** (16T TCP loopback-bound at ~8.3k ops/s) | Mixed `stale_evictions=1952`.

#### 10,000-Document Corpus (`python3 scripts/benchmark.py --bin ./build/release/search_server --docs 10000 --seq-ops 1000 --conc-ops 200`)
| Workload | Ops | Elapsed | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Cache Hit Rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1T `SEARCH` (LRU Cache OFF) | 1000 | 0.829s | 1206.7 | 0.827 | 0.569 | 1.997 | 3.141 | 0.0% |
| 1T `SEARCH` (LRU Cache ON, 16 shards) | 1000 | 0.121s | 8235.8 | 0.121 | 0.119 | 0.146 | 0.174 | 99.0% |
| 16T Concurrent `SEARCH` (Cache OFF) | 3200 | 0.639s | 5011.7 | 3.075 | 2.393 | 6.882 | 13.302 | 0.0% |
| 16T Concurrent `SEARCH` (Cache ON, 16 shards) | 3200 | 0.421s | 7595.8 | 2.031 | 1.818 | 4.242 | 6.030 | 99.4% |
| 16T Mixed (`12R/4W`, Cache ON) | 4000 | 0.579s | 6912.8 | 2.059 | 1.593 | 5.249 | 10.285 | 48.1% |

- `Speedup (Cache ON vs OFF)`: **6.83x** (1T, p99 `3.141ms` → `0.174ms`), **1.52x** (16T, p99 `13.302ms` → `6.030ms`) | Mixed `stale_evictions=937`.
