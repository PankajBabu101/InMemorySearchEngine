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
|  |  - 16 shards (SplitMix64 hash -> per-shard mutex & stats counters) |  |
|  |  - std::list + std::unordered_map O(1) get/put/eviction           |  |
|  |  - Monotonic version guard on put() + lazy O(1) stale eviction    |  |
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

### Architecture Flow (Mermaid)

#### 1. Layered System & Query Pipeline

```mermaid
flowchart TB
    Client["Client TCP :8080 - PING, INDEX, GET, DELETE, SEARCH, STATS, QUIT"]

    subgraph NetTier["Network and Worker Tier - include/server.hpp, thread_pool.hpp, protocol.hpp"]
        Reactor["SearchServer Reactor - poll loop, wake_pipe, per-conn in_flight guard"]
        Pool["ThreadPool - 8 workers, bounded queue max 1024"]
        Busy["ERR BUSY - queue-full backpressure"]
        Proto["protocol.hpp - parse_command and execute_command"]
    end

    subgraph CacheTier["Query Normalization and Sharded LRU Cache - include/search_engine.hpp, tokenizer.hpp, lru_cache.hpp"]
        Facade["SearchEngine Facade"]
        Tok["Tokenizer - lowercase, stop-word filter, canonical_query_key"]
        Cache["LRUCache - 16 shards, per-shard std::mutex, std::list and map"]
        Stale["Local Stale Erasure inside LRUCache::get - version mismatch erase + stale++"]
    end

    subgraph IndexTier["Thread-Safe Inverted Index and Ranking - include/inverted_index.hpp"]
        Index["InvertedIndex - std::shared_mutex and atomic version_"]
        Postings["Postings Store - term to doc_id, tf pairs and raw text"]
        Rank["Smooth IDF ln((N+1)/(df+1)) + 1.0 and Min-Heap Top-K"]
    end

    Client -->|"TCP request line"| Reactor
    Reactor -->|"try_enqueue line"| Pool
    Pool -.->|"queue full"| Busy
    Busy -.->|"ERR BUSY reply"| Client
    Pool --> Proto

    Proto -->|"INDEX, DELETE, GET, STATS, SEARCH"| Facade
    Proto -.->|"send_all (incl. PING/PONG, QUIT/BYE) and wake_pipe"| Client

    Facade -->|"SEARCH: canonical_query_key()"| Tok
    Facade -->|"SEARCH: cache_.get(key, version_)"| Cache
    Cache -.->|"version mismatch: local shard erase"| Stale
    Facade -->|"STATS: cache_stats()"| Cache
    Facade -.->|"populate on miss if version_ unchanged"| Cache

    Facade -->|"SEARCH miss: search_with_version() (shared_lock)"| Index
    Facade -->|"INDEX or DELETE (unique_lock): bump version_"| Index
    Facade -->|"GET (shared_lock text) or STATS (counts, version_)"| Index
    Index -->|"shared_lock postings scan"| Postings
    Postings --> Rank

    classDef client fill:#dbeafe,stroke:#2563eb,stroke-width:1.5px,color:#0f172a
    classDef net fill:#e0e7ff,stroke:#4f46e5,stroke-width:1.5px,color:#0f172a
    classDef route fill:#fef3c7,stroke:#d97706,stroke-width:1.5px,color:#0f172a
    classDef store fill:#dcfce7,stroke:#16a34a,stroke-width:1.5px,color:#0f172a
    classDef warn fill:#fee2e2,stroke:#dc2626,stroke-width:1.5px,color:#0f172a

    class Client client
    class Reactor,Pool,Proto net
    class Facade,Tok,Cache route
    class Index,Postings,Rank store
    class Busy,Stale warn
```

#### 2. Read/Write Synchronization & Version-Tag Race Guard

```mermaid
sequenceDiagram
    autonumber
    participant R as SearchServer Reactor
    participant W as ThreadPool Worker
    participant C as LRUCache Shard
    participant I as InvertedIndex

    Note over R,W: in_flight flag ensures one active request at a time per connection
    R->>W: try_enqueue request line

    alt SEARCH k query with valid cache hit
        W->>I: Load atomic version_ V1
        W->>C: get canonical key + k expecting V1
        C-->>W: HIT - O(1) splice to MRU front under shard std::mutex
    else SEARCH k query on miss or stale entry
        W->>I: Load atomic version_ V2
        W->>C: get canonical key + k expecting V2
        C-->>W: MISS - if cached version differs, erase and increment stale_evictions
        W->>I: shared_lock search_with_version returning VersionedResults at V2
        alt Index version_ still equals V2
            W->>C: put canonical key + k with V2 under shard std::mutex
        else Concurrent write bumped version_ to V3
            Note over W,C: Race guard skips cache put so stale results are never cached
        end
    else INDEX or DELETE write operation
        W->>I: unique_lock mutate postings and documents, increment version_ to V3
    end

    W->>R: send_all reply to client fd and signal wake_pipe
    R->>R: reclaim_completed clears in_flight and dispatches next buffered line
```

## Quick Start

### Build & Verify (Ubuntu / WSL2)
```bash
make test-debug                    # Debug (-O0 -g) build + CTest unit/concurrency suites
make test-tsan                     # ThreadSanitizer (-fsanitize=thread -g) build + CTest
make release                       # Release (-O3 -DNDEBUG) binaries
ctest --test-dir build/release --output-on-failure

bash scripts/verify_milestone_4.sh # Full Debug, TSan, Release + 32-thread stress + C++ benchmark
./build/release/benchmark        # In-process C++ Release benchmark (5k docs, 8k queries)
python3 scripts/benchmark.py     # TCP wire benchmark (LRU Cache OFF vs ON)
```

How `Makefile` targets map to CMake/CTest:
- `make test-debug` configures `build/debug` (`-DCMAKE_BUILD_TYPE=Debug`), compiles `search_server`, `benchmark`, and all 4 test binaries (`test_unit`, `test_lru`, `test_milestone_2`, `test_milestone_3`), then runs `ctest --test-dir build/debug --output-on-failure` (executing CTest suites `milestone_1_unit`, `milestone_2_lru`, `milestone_2_unit`, and `milestone_3_unit`).
- `make test-tsan` configures `build/tsan` with `-DENABLE_TSAN=ON` (`-fsanitize=thread -g -O1`), builds all targets, and runs `ctest` with `TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1"`.

### Run `search_server` Locally
```bash
./build/release/search_server --host 127.0.0.1 --port 8080 \
  --threads 8 --queue-size 1024 --cache-capacity 1024 --cache-shards 16 \
  --max-line-bytes 1048576
```

### Example `nc 127.0.0.1 8080` Session
```text
$ nc 127.0.0.1 8080
INDEX d1 distributed search engine
OK
INDEX d2 search lru cache
OK
SEARCH 5 search engine
RESULTS 2
HIT d1 2.405465108108
HIT d2 1.000000000000
END_RESULTS
GET d1
DOC distributed search engine
STATS
STATS docs=2 vocab=5 version=2 cache_size=1 cache_cap=1024 hits=0 misses=1 evictions=0 stale=0
QUIT
BYE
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

## Repository Structure

```text
InMemorySearchEngine/
├── .github/workflows/ci.yml   # GitHub Actions CI: Debug, TSan, Release + 32-thread stress
├── CMakeLists.txt             # C++20 targets, -Wall -Wextra -Wpedantic, ENABLE_TSAN option
├── Makefile                   # Convenience wrappers (debug, release, tsan, test-debug, test-tsan)
├── LICENSE                    # MIT License
├── README.md                  # Architecture, usage, trade-offs, and measured results
├── include/
│   ├── inverted_index.hpp     # std::shared_mutex postings index, smooth IDF, min-heap top-K
│   ├── lru_cache.hpp          # 16-shard O(1) LRU cache, per-shard stats, monotonic version guard
│   ├── net.hpp                # POSIX non-blocking TCP sockets, pipes, send_all (MSG_NOSIGNAL) / recv
│   ├── protocol.hpp           # Line protocol parser & command executor
│   ├── search_engine.hpp      # SearchEngine facade pairing Tokenizer, LRUCache, InvertedIndex
│   ├── server.hpp             # poll() + wake_pipe reactor dispatching to ThreadPool
│   ├── thread_pool.hpp        # Bounded queue + fixed worker pool (ERR BUSY backpressure)
│   └── tokenizer.hpp          # Lowercasing, stop-word removal, canonical_query_key()
├── src/
│   ├── benchmark.cpp          # In-process C++ Release benchmark (5k docs, 8k queries)
│   ├── server.cpp             # search_server CLI entrypoint & signal-pipe shutdown
│   └── tcp_benchmark.cpp      # Lightweight multi-threaded C++ TCP load client (no Python GIL)
├── tests/
│   ├── test_unit.cpp          # Tokenizer & InvertedIndex unit tests
│   ├── test_lru.cpp           # Sharded LRUCache & version invalidation unit tests
│   ├── test_milestone_2.cpp   # Multi-threaded concurrent read/write & cache tests
│   ├── test_milestone_3.cpp   # TCP server reactor, backpressure & protocol integration tests
│   └── stress_test.py         # 32-thread mixed SEARCH/INDEX/DELETE TCP stress test
└── scripts/
    ├── benchmark.py           # End-to-end TCP wire benchmark (2k & 10k docs)
    ├── verify_milestone_3.sh  # Debug/TSan build + unit tests + server verification
    └── verify_milestone_4.sh  # Debug/TSan 32-thread stress + C++ Release benchmark
```

---

## Known Limitations & Trade-offs

- **In-memory only (no persistence):** Documents and postings live exclusively in RAM (`InvertedIndex`); restarting `search_server` starts empty. Persistence would require adding an append-only WAL or periodic snapshot/restore.
- **Global index version invalidation:** `LRUCache` stamps entries with a single global `InvertedIndex::version_` counter incremented on every `INDEX` or `DELETE`. Any mutation lazily invalidates all cached `SEARCH` entries on next read (visible in `stale=1234` and `4805` under periodic updates) instead of tracking per-term dependency sets.
- **Blocking socket writes inside worker threads:** `SearchServer::dispatch_next_line()` invokes `net::send_all(fd, result.response)` synchronously inside the `ThreadPool` worker before returning the descriptor to `completed_` and signaling `wake_pipe_`. Slow or stalled TCP readers can occupy worker threads, though the bounded queue (`ERR BUSY`) caps queued work.
- **`poll()` reactor & per-connection serialization:** `SearchServer::run()` scans client `pollfd` entries linearly (`O(N)` per wakeup rather than `epoll`/`kqueue`), and `conn.in_flight` limits each TCP socket to one active command at a time to preserve in-order responses instead of out-of-order pipelining.

---

## Measured Results (Real Observed Outputs)

> **Environment & Hardware:** `Ubuntu 26.04.1 LTS` on WSL2 (`g++ 15.2.0`, `-std=c++20 -Wall -Wextra -Wpedantic`, `CMake 4.2.3`) · **CPU:** `AMD Ryzen 7 5800HS with Radeon Graphics` (**8 physical cores / 16 SMT threads**, 1 socket) · **RAM:** `3.5 GiB` assigned to WSL2 (`1.0 GiB` swap).

### 1. Unit, Concurrency & ThreadSanitizer Tests (`ctest`)
All 4 test suites (including monotonic version guard, protocol/line-length bounds, index overwrite non-duplication, and abrupt disconnect tests) passed with **0 compiler warnings** and **0 data races**:
- **Debug (`build/debug`)**: `4/4` passed (`0.20s`) — `milestone_1_unit` (`0.04s`), `milestone_2_lru` (`0.01s`), `milestone_2_unit` (`0.04s`), `milestone_3_unit` (`0.05s`).
- **ThreadSanitizer (`build/tsan`, `-fsanitize=thread -g`)**: `4/4` passed (`0.37s`) — `milestone_1_unit` (`0.08s`), `milestone_2_lru` (`0.05s`), `milestone_2_unit` (`0.10s`), `milestone_3_unit` (`0.09s`).
- **Release (`build/release`, `-O3`)**: `4/4` passed (`0.13s`) — `milestone_1_unit` (`0.01s`), `milestone_2_lru` (`0.01s`), `milestone_2_unit` (`0.01s`), `milestone_3_unit` (`0.04s`).

### 2. 32-Thread Mixed TCP Stress Test (`scripts/verify_milestone_4.sh`)
Running `tests/stress_test.py` (`32` threads × `200` ops mixing `70% SEARCH`, `20% INDEX`, `10% DELETE` against `search_server --threads 8 --queue-size 1024 --cache-capacity 256 --cache-shards 16`):
- **Debug `search_server` (`port 18080`)**:
  ```text
  stress_test PASSED (./build/debug/search_server): threads=32 total_ops=6464 elapsed=0.836s throughput=7727.6 ops/s stats={'docs': 294, 'vocab': 204, 'version': 1692, 'cache_size': 9, 'cache_cap': 256, 'hits': 1186, 'misses': 3294, 'evictions': 0, 'stale': 2163}
  ```
- **TSan `search_server` (`port 18081`, `-fsanitize=thread -g`)**:
  ```text
  stress_test PASSED (./build/tsan/search_server): threads=32 total_ops=6464 elapsed=0.768s throughput=8421.3 ops/s stats={'docs': 294, 'vocab': 204, 'version': 1692, 'cache_size': 11, 'cache_cap': 256, 'hits': 1074, 'misses': 3406, 'evictions': 0, 'stale': 1972}
  ```
  Clean `SIGTERM` exit (`0`) with **0 ThreadSanitizer warnings**.

### 3. C++ In-Process Release Benchmark (`./build/release/benchmark`)
Corpus: `5,000` docs (`25`–`40` tokens/doc, `600`-term vocab, `300` topic buckets), `8,000` queries/run (`top_k=10`, `cache_cap=1024`, `cache_shards=16`):

#### Single-Thread LRU ON vs OFF (80/20 hot/cold)
| Workload | QPS | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | hit% | evictions | stale_evictions |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `1T LRU OFF (cap=0)` | 11654.0 | 0.0857 | 0.0985 | 0.1074 | 0.1307 | 0.00% | 0 | 0 |
| `1T LRU ON (cap=1024, shards=16)` | 168870.1 | 0.0059 | 0.0006 | 0.0226 | 0.0613 | 79.60% | 608 | 0 |

- **1T Speedup (`LRU ON` vs `OFF`)**: **14.49x**

#### `ThreadPool` Scaling (`1`, `4`, `8`, `16` workers, 80/20 hot/cold)
| Workload | QPS | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | hit% | evictions | stale_evictions |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `1T Pool LRU OFF` | 11398.6 | 0.0876 | 0.1007 | 0.1097 | 0.1299 | 0.00% | 0 | 0 |
| `4T Pool LRU OFF` | 45437.4 | 0.0878 | 0.1007 | 0.1111 | 0.1352 | 0.00% | 0 | 0 |
| `8T Pool LRU OFF` | 74096.9 | 0.1075 | 0.1067 | 0.1664 | 0.1817 | 0.00% | 0 | 0 |
| `16T Pool LRU OFF` | 101386.3 | 0.1556 | 0.1709 | 0.1922 | 0.2556 | 0.00% | 0 | 0 |
| `1T Pool LRU ON` | 164951.7 | 0.0060 | 0.0005 | 0.0225 | 0.0639 | 79.60% | 608 | 0 |
| `4T Pool LRU ON` | 585133.4 | 0.0066 | 0.0006 | 0.0250 | 0.0718 | 79.49% | 608 | 0 |
| `8T Pool LRU ON` | 1041400.8 | 0.0072 | 0.0007 | 0.0296 | 0.0754 | 79.36% | 608 | 0 |
| `16T Pool LRU ON` | 1209517.1 | 0.0117 | 0.0011 | 0.0476 | 0.1362 | 79.19% | 608 | 0 |

> **Hardware scaling note (`8T → 16T`):** Because the host CPU has **8 physical cores / 16 SMT threads**, `1T → 4T → 8T` scales across dedicated physical cores (`165.0k → 585.1k → 1,041.4k QPS`, **6.31×**), while `8T → 16T` hits physical core saturation and adds only SMT headroom (`+16%` QPS, avg latency rising from `0.0072 ms` to `0.0117 ms`). Moving cache stats counters into aligned per-shard fields cut cross-core cache-line bouncing on `4T` (`542.6k → 585.1k`) and `8T` (`993.9k → 1,041.4k`).

#### Cold Unique vs Warm 80/20 vs Periodic Document Updates
| Workload | QPS | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | hit% | evictions | stale_evictions |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Cold unique queries | 42766.9 | 0.0233 | 0.0187 | 0.0576 | 0.0621 | 0.00% | 6976 | 0 |
| Warm 80/20 queries | 166351.4 | 0.0060 | 0.0006 | 0.0233 | 0.0618 | 79.60% | 608 | 0 |
| Mixed 80/20 + update every 200 | 43559.6 | 0.0227 | 0.0006 | 0.1083 | 0.1155 | 64.18% | 608 | 1234 |
| Mixed 80/20 + update every 25 | 13025.7 | 0.0753 | 0.1099 | 0.1228 | 0.1426 | 19.54% | 608 | 4805 |

> **Benchmark note — Cold unique (`42,766.9 QPS`) vs `1T LRU OFF` (`11,654.0 QPS`):** Both achieve `0%` hits, but `1T LRU OFF` runs the `80/20` query set whose hot queries always pair **two** heavy biased common terms (`term0..59`, selected at `20%` bias plus uniform baseline in `src/benchmark.cpp`) with a `topic` bucket, scanning large posting lists per query. `Cold unique` pairs an absent `uniqueq<i>` token (`0` postings) with a **single** uniformly sampled term (`term0..599`, 90% in the sparser `60..599` range) and a `topic` term, scanning much shorter posting lists.

### 4. TCP Wire Benchmark (`scripts/benchmark.py`)

#### 2,000-Document Corpus (`python3 scripts/benchmark.py --bin ./build/release/search_server`)
| Workload | Ops | Elapsed | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Cache Hit Rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1T `SEARCH` (LRU Cache OFF) | 2000 | 0.490s | 4080.0 | 0.244 | 0.212 | 0.400 | 0.474 | 0.0% |
| 1T `SEARCH` (LRU Cache ON, 16 shards) | 2000 | 0.246s | 8145.3 | 0.122 | 0.120 | 0.151 | 0.188 | 99.5% |
| 16T Concurrent `SEARCH` (Cache OFF) | 6400 | 0.781s | 8190.9 | 1.907 | 1.728 | 3.827 | 4.870 | 0.0% |
| 16T Concurrent `SEARCH` (Cache ON, 16 shards) | 6400 | 0.765s | 8362.5 | 1.860 | 1.659 | 3.852 | 5.181 | 99.8% |
| 16T Mixed (`12R/4W`, Cache ON) | 4000 | 0.502s | 7968.9 | 1.927 | 1.741 | 3.927 | 5.131 | 16.4% |

- `Speedup (Cache ON vs OFF)`: **2.00x** (1T), **1.02x** (16T) | Mixed `stale_evictions=1952`.
- **Loopback / harness floor note:** On 2,000 docs, `1T` cached (`8,145.3 ops/s`, `p50=0.120 ms`) and `16T` cached (`8,362.5 ops/s`) flatten against a **`~0.12 ms` WSL2 loopback and Python socket/GIL synchronous round-trip floor** (`SearchClient.search()`). At `10,000` docs below, larger index scans expose the real server concurrency speedup (**6.83×** on `1T`, **1.52×** on `16T`).

#### 10,000-Document Corpus (`python3 scripts/benchmark.py --bin ./build/release/search_server --docs 10000 --seq-ops 1000 --conc-ops 200`)
| Workload | Ops | Elapsed | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Cache Hit Rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1T `SEARCH` (LRU Cache OFF) | 1000 | 0.829s | 1206.7 | 0.827 | 0.569 | 1.997 | 3.141 | 0.0% |
| 1T `SEARCH` (LRU Cache ON, 16 shards) | 1000 | 0.121s | 8235.8 | 0.121 | 0.119 | 0.146 | 0.174 | 99.0% |
| 16T Concurrent `SEARCH` (Cache OFF) | 3200 | 0.639s | 5011.7 | 3.075 | 2.393 | 6.882 | 13.302 | 0.0% |
| 16T Concurrent `SEARCH` (Cache ON, 16 shards) | 3200 | 0.421s | 7595.8 | 2.031 | 1.818 | 4.242 | 6.030 | 99.4% |
| 16T Mixed (`12R/4W`, Cache ON) | 4000 | 0.579s | 6912.8 | 2.059 | 1.593 | 5.249 | 10.285 | 48.1% |

- `Speedup (Cache ON vs OFF)`: **6.83x** (1T, p99 `3.141ms` → `0.174ms`), **1.52x** (16T, p99 `13.302ms` → `6.030ms`) | Mixed `stale_evictions=937`.

### 5. C++ TCP Load Client (`./build/release/tcp_benchmark`)
Isolates TCP server throughput from Python thread/GIL overhead (`2,000`-doc corpus, `search_server --threads 8 --queue-size 1024 --cache-capacity 1024 --cache-shards 16`):

```text
tcp_benchmark (search, threads=1, ops=2000): elapsed=0.170s throughput=11733.0 ops/s avg=0.085ms p50=0.080ms p95=0.113ms p99=0.142ms
tcp_benchmark (search, threads=16, ops=16000): elapsed=0.248s throughput=64617.8 ops/s avg=0.223ms p50=0.219ms p95=0.362ms p99=0.441ms
tcp_benchmark (mixed, threads=16, ops=8000): elapsed=0.161s throughput=49669.4 ops/s avg=0.284ms p50=0.243ms p95=0.601ms p99=0.895ms
```
