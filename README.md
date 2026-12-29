# InMemorySearchEngine

A thread-safe C++20 in-memory Okapi BM25 search engine built from scratch using only the C++20 STL and POSIX APIs (`poll`, sockets, pipes).

## Architecture

```text
                         Clients / Stress Test / Benchmarks
                                         │
                             TCP :8080   ▼
+-------------------------------------------------------------------------+
|  SearchServer (include/server.hpp, src/server.cpp)                      |
|  PollLoop (POLLIN / POLLOUT + wake_pipe) <-> Bounded ThreadPool         |
+----------------------------------------+--------------------------------+
                                         │
                                         ▼
+-------------------------------------------------------------------------+
|  SearchEngine (include/search_engine.hpp)                               |
|                                                                         |
|  1. Normalize once: Tokenizer::unique_terms() -> key "<key>#<k>"        |
|  2. Cache check: per-term epoch signature validated under shard mutex   |
|                                                                         |
|  +-------------------------------------------------------------------+  |
|  |  LRUCache (include/lru_cache.hpp)                                 |  |
|  |  - 16 shards (SplitMix64 hash -> per-shard mutex & counters)      |  |
|  |  - std::list + std::unordered_map O(1) get_if_fresh/put_versioned |  |
|  |  - Monotonic version guard + opportunistic tail stale pruning     |  |
|  +----------------------------------+--------------------------------+  |
|                                     │ miss / term epoch mismatch        |
|                                     ▼                                   |
|  +-------------------------------------------------------------------+  |
|  |  InvertedIndex (include/inverted_index.hpp) + Optional WAL        |  |
|  |  - std::shared_mutex (parallel shared_lock search, unique_lock    |  |
|  |    add_document / remove_document, version_ + 8192 term epochs)   |  |
|  |  - Optional POSIX WAL (include/wal.hpp): CRC32 + fsync + compact  |  |
|  |  - term -> postings ({doc_id, tf, doc_len}) + incremental avg_dl  |  |
|  |  - Okapi BM25 (k1=1.2, b=0.75) + smooth positive BM25 IDF         |  |
|  |  - Min-heap top-K extraction, deterministic doc_id tie-break      |  |
|  +-------------------------------------------------------------------+  |
+-------------------------------------------------------------------------+
```

### Architecture Flow (Mermaid)

#### 1. Layered System & Query Pipeline

```mermaid
flowchart TB
    Client["Client TCP :8080 - PING, INDEX, GET, DELETE, SEARCH, STATS, QUIT"]

    subgraph NetTier["Non-Blocking Reactor & Worker Tier - server.hpp, net.hpp, thread_pool.hpp, protocol.hpp"]
        Reactor["SearchServer Reactor - PollLoop (POLLIN/POLLOUT), wake_pipe, write_buf"]
        Pool["ThreadPool - 8 workers, bounded queue max 1024 (CPU only)"]
        Busy["ERR BUSY - queue-full backpressure"]
        Proto["protocol.hpp - parse_command and execute_command"]
    end

    subgraph CacheTier["Single-Pass Normalization and Term-Epoch LRU Cache - search_engine.hpp, lru_cache.hpp"]
        Facade["SearchEngine Facade"]
        Tok["Tokenizer - unique_terms() + join_canonical()"]
        Cache["LRUCache - 16 shards, per-shard mutex/counters, term-epoch signatures"]
        Stale["Local Stale Erasure & Tail Prune - epoch mismatch inside shard mutex"]
    end

    subgraph IndexTier["Thread-Safe BM25 Index, Term Epochs & Optional WAL - inverted_index.hpp, wal.hpp"]
        Index["InvertedIndex - shared_mutex, version_, 8192 term epochs, avg_doc_len"]
        WAL["Optional POSIX WAL - CRC32 append under unique_lock, snapshot compaction"]
        Postings["Postings Store - term to (doc_id, tf, doc_len) and documents"]
        Rank["Okapi BM25 (k1=1.2, b=0.75) + Min-Heap Top-K"]
    end

    Client -->|"TCP request line (POLLIN)"| Reactor
    Reactor -->|"try_enqueue line"| Pool
    Pool -.->|"queue full -> reactor write_buf"| Busy
    Busy -.->|"POLLOUT non-blocking send"| Client
    Pool --> Proto

    Proto -->|"INDEX, DELETE, GET, STATS, SEARCH"| Facade
    Proto -.->|"completed_ + wake_pipe -> reactor write_buf"| Reactor
    Reactor -.->|"non-blocking send / POLLOUT drain (incl. PONG, BYE)"| Client

    Facade -->|"SEARCH: single-pass unique_terms()"| Tok
    Facade -->|"SEARCH: cache_.get_if_fresh(key, epochs_match)"| Cache
    Cache -.->|"term epoch mismatch or dead tail (local erase)"| Stale
    Facade -->|"STATS: cache_stats()"| Cache
    Facade -.->|"SEARCH miss: put_versioned if epochs still match"| Cache

    Facade -->|"SEARCH miss: search_with_epochs() (shared_lock)"| Index
    Facade -->|"INDEX or DELETE (unique_lock): WAL log -> mutate -> epochs + version_"| Index
    Index -.->|"if --wal-dir set: append CRC32 frame before map update"| WAL
    Facade -->|"GET (shared_lock text) or STATS (counts, version_)"| Index
    Index -->|"shared_lock postings scan + doc_len norm"| Postings
    Postings --> Rank

    classDef client fill:#dbeafe,stroke:#2563eb,stroke-width:1.5px,color:#0f172a
    classDef net fill:#e0e7ff,stroke:#4f46e5,stroke-width:1.5px,color:#0f172a
    classDef route fill:#fef3c7,stroke:#d97706,stroke-width:1.5px,color:#0f172a
    classDef store fill:#dcfce7,stroke:#16a34a,stroke-width:1.5px,color:#0f172a
    classDef warn fill:#fee2e2,stroke:#dc2626,stroke-width:1.5px,color:#0f172a

    class Client client
    class Reactor,Pool,Proto net
    class Facade,Tok,Cache route
    class Index,WAL,Postings,Rank store
    class Busy,Stale warn
```

#### 2. Read/Write Synchronization & Per-Term Epoch Validation

```mermaid
sequenceDiagram
    autonumber
    participant R as SearchServer Reactor
    participant W as ThreadPool Worker
    participant C as LRUCache Shard
    participant I as InvertedIndex

    Note over R,W: in_flight flag ensures one active request at a time per connection
    R->>W: try_enqueue request line

    alt SEARCH k query with valid per-term epoch hit
        W->>C: get_if_fresh(key) checks cached term epochs against atomic buckets in I
        I-->>C: All query term buckets unchanged (unrelated writes ignored)
        C-->>W: HIT - O(1) splice to MRU front under shard mutex
    else SEARCH k query on miss or affected term epoch change
        W->>C: get_if_fresh(key) detects bucket epoch mismatch, erases locally, stale++
        C-->>W: MISS
        W->>I: shared_lock search_with_epochs() -> BM25 VersionedResults + epochs E1
        alt Index term buckets still equal E1
            W->>C: put_versioned(key, results, version, E1) + prune up to 4 dead tail nodes
        else Concurrent write touched a query term bucket
            Note over W,C: Race guard skips cache put so stale results are never cached
        end
    else INDEX or DELETE write operation
        W->>I: unique_lock optional WAL append -> update postings & avg_doc_len, bump term epochs + version_
    end

    W->>R: push serialized reply to completed_ + notify wake_pipe (never blocks worker on I/O)
    R->>R: reclaim_completed enqueues reply to Conn write_buf + drains non-blockingly via POLLOUT
```

## Quick Start

### Build & Verify (Ubuntu / WSL2)
```bash
make test-debug                    # Debug (-O0 -g) build + CTest unit/concurrency suites
make test-tsan                     # ThreadSanitizer (-fsanitize=thread -g) build + CTest
make release                       # Release (-O3 -DNDEBUG) binaries
ctest --test-dir build/release --output-on-failure

bash scripts/verify_milestone_4.sh # Full Debug, TSan, Release + 32-thread stress + C++ benchmark
./build/release/benchmark          # In-process C++ Release benchmark (5k docs, 8k queries)
python3 scripts/benchmark.py       # TCP wire benchmark (LRU Cache OFF vs ON)
```

How `Makefile` targets map to CMake/CTest:
- `make test-debug` configures `build/debug` (`-DCMAKE_BUILD_TYPE=Debug`), compiles `search_server`, `benchmark`, and all 5 test binaries (`test_unit`, `test_lru`, `test_milestone_2`, `test_milestone_3`, `test_milestone_4`), then runs `ctest --test-dir build/debug --output-on-failure` (executing CTest suites `milestone_1_unit`, `milestone_2_lru`, `milestone_2_unit`, `milestone_3_unit`, and `milestone_4_unit`).
- `make test-tsan` configures `build/tsan` with `-DENABLE_TSAN=ON` (`-fsanitize=thread -g -O1`), builds all targets, and runs `ctest` with `TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1"`.

### Run `search_server` Locally
```bash
# Pure in-memory mode (default):
./build/release/search_server --host 127.0.0.1 --port 8080 \
  --threads 8 --queue-size 1024 --cache-capacity 1024 --cache-shards 16 \
  --max-line-bytes 1048576

# Durable mode with append-only CRC32 WAL + periodic snapshot compaction:
./build/release/search_server --host 127.0.0.1 --port 8080 \
  --threads 8 --queue-size 1024 --cache-capacity 1024 --cache-shards 16 \
  --wal-dir ./data/wal --wal-compact-bytes 4194304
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
HIT d1 0.875468737354
HIT d2 0.182321556794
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
│   ├── inverted_index.hpp     # std::shared_mutex BM25 index, avg_doc_len, 8192 term-epoch buckets
│   ├── lru_cache.hpp          # 16-shard O(1) LRU cache, per-shard stats, monotonic guard, tail prune
│   ├── net.hpp                # POSIX non-blocking TCP sockets, pipes, send_all (MSG_NOSIGNAL) / recv
│   ├── protocol.hpp           # Line protocol parser & command executor
│   ├── search_engine.hpp      # SearchEngine facade pairing Tokenizer, LRUCache, InvertedIndex
│   ├── server.hpp             # Non-blocking PollLoop (POLLIN/POLLOUT) + wake_pipe reactor
│   ├── thread_pool.hpp        # Bounded queue + fixed worker pool (ERR BUSY backpressure)
│   ├── tokenizer.hpp          # Lowercasing, stop-word removal, single-pass canonical key helpers
│   └── wal.hpp                # Optional CRC32 WAL + atomic snapshot compaction & torn-tail replay
├── src/
│   ├── benchmark.cpp          # In-process C++ Release benchmark (5k docs, 8k queries)
│   ├── server.cpp             # search_server CLI entrypoint & signal-pipe shutdown
│   └── tcp_benchmark.cpp      # Lightweight multi-threaded C++ TCP load client (no Python GIL)
├── tests/
│   ├── test_unit.cpp          # Tokenizer, InvertedIndex & BM25 unit tests
│   ├── test_lru.cpp           # Sharded LRUCache, monotonic guard & tail-pruning tests
│   ├── test_milestone_2.cpp   # Multi-threaded concurrent read/write & per-term epoch tests
│   ├── test_milestone_3.cpp   # TCP server reactor, backpressure & protocol integration tests
│   ├── test_milestone_4.cpp   # Slow tiny-SO_RCVBUF POLLOUT isolation & WAL compaction/tail replay tests
│   ├── stress_test.py         # 32-thread mixed SEARCH/INDEX/DELETE TCP stress test
│   └── wal_recovery_test.py   # Subprocess SIGKILL + truncated-tail WAL recovery test
└── scripts/
    ├── benchmark.py           # End-to-end TCP wire benchmark (2k & 10k docs)
    ├── verify_milestone_3.sh  # Debug/TSan build + unit tests + server verification
    └── verify_milestone_4.sh  # Debug/TSan 32-thread stress + C++ Release benchmark
```

---

## Design Trade-offs & Portability Notes

- **Optional WAL durability (`--wal-dir`):** By default `search_server` runs pure in-memory with zero disk overhead; passing `--wal-dir` enables CRC32 append-only logging (`INDEX`/`DELETE` under `InvertedIndex`'s `unique_lock`) + atomic `wal.snapshot` compaction once `wal.log` reaches `--wal-compact-bytes`, with `--no-fsync` available for non-durable throughput tests.
- **Non-blocking `POLLOUT` reactor isolation:** Workers compute responses strictly in CPU/memory and hand serialized replies back to the reactor via `completed_` + `wake_pipe_`, where `PollLoop` drains `write_buf` asynchronously on `POLLOUT`. Because `dispatch_next_line` pauses the next request on a connection while `write_buf` or `in_flight` is pending, a stalled reader holds at most one pending reply without pinning any worker thread or growing outbound memory unboundedly.
- **Portable `PollLoop` boundary (`poll()`):** Readiness multiplexing is abstracted behind `net::PollLoop` (`include/net.hpp`). It uses POSIX `poll()` for cross-Unix portability (Linux/macOS/BSD) instead of `epoll`/`kqueue`; `O(N)` descriptor scanning is fast for hundreds of connections, and swapping in `epoll`/`kqueue` past ~1,000+ concurrent connections requires replacing only `net::PollLoop`.
- **Hashed 8,192-bucket term epochs & BM25 `avg_doc_len` drift:** Per-term epochs bound metadata to a constant `64 KB` array (`FNV-1a & 8191`) so unrelated document writes do not invalidate cached queries. Rare hash-bucket collisions (`<0.02%`) can conservatively invalidate an unrelated term, and slight corpus-wide `N`/`avg_doc_len` drift from unrelated writes takes effect once a cached query's own term epochs next bump.
- **Lazy invalidation & bounded tail pruning (`STATS` accounting):** `put_versioned()` opportunistically checks and prunes up to `4` stale entries from the shard's LRU tail before admitting new misses or evicting live items (counted in `stale=`). Dead entries sitting behind live items remain counted in `cache_size=` until either accessed on read (`stale++`) or rotated out through the tail.

---

## Measured Results (Real Observed Outputs)

> **Environment & Hardware:** `Ubuntu 26.04.1 LTS` on WSL2 (`g++ 15.2.0`, `-std=c++20 -Wall -Wextra -Wpedantic`, `CMake 4.2.3`) · **CPU:** `AMD Ryzen 7 5800HS with Radeon Graphics` (**8 physical cores / 16 SMT threads**, 1 socket) · **RAM:** `3.5 GiB` assigned to WSL2 (`1.0 GiB` swap).

### 1. Unit, Concurrency & Fault-Injection Tests (`ctest`)
All 5 test suites (BM25 length normalization & `avg_doc_len`, per-term epoch isolation, monotonic `put` guard & tail pruning, protocol bounds, slow tiny-`SO_RCVBUF` stalled-client isolation under `POLLOUT`, and WAL snapshot compaction/torn-tail replay) passed with **0 compiler warnings** and **0 data races**:
- **Debug (`build/debug`)**: `5/5` passed (`0.42s`) — `milestone_1_unit` (`0.06s`), `milestone_2_lru` (`0.02s`), `milestone_2_unit` (`0.06s`), `milestone_3_unit` (`0.10s`), `milestone_4_unit` (`0.11s`).
- **ThreadSanitizer (`build/tsan`, `-fsanitize=thread -g`)**: `5/5` passed (`0.74s`) — `milestone_1_unit` (`0.15s`), `milestone_2_lru` (`0.06s`), `milestone_2_unit` (`0.10s`), `milestone_3_unit` (`0.15s`), `milestone_4_unit` (`0.21s`).
- **Release (`build/release`, `-O3`)**: `5/5` passed (`0.35s`) — `milestone_1_unit` (`0.02s`), `milestone_2_lru` (`0.01s`), `milestone_2_unit` (`0.02s`), `milestone_3_unit` (`0.09s`), `milestone_4_unit` (`0.12s`).
- **Fault-injection direct output (`./build/release/test_milestone_4`)**: `4` stalled unread clients (`SO_RCVBUF=1024`, ~440 KB pending `POLLOUT` responses) vs `200` healthy client `SEARCH 5` requests on a 2-worker server: `healthy p99=0.228 ms`, `max=1.039 ms`.

### 2. 32-Thread Mixed TCP Stress & `SIGKILL` WAL Recovery (`scripts/verify_milestone_4.sh`)
Running `tests/stress_test.py` (`32` threads × `200` ops) and `tests/wal_recovery_test.py` (`SIGKILL` + truncated-tail replay with `--wal-dir` & `--wal-compact-bytes 1024`):
- **Debug `search_server` (`port 18080` / `18090`)**:
  ```text
  stress_test PASSED (./build/debug/search_server): threads=32 total_ops=6464 elapsed=1.002s throughput=6449.9 ops/s stats={'docs': 294, 'vocab': 204, 'version': 1692, 'cache_size': 10, 'cache_cap': 256, 'hits': 1661, 'misses': 2819, 'evictions': 0, 'stale': 1758}
  wal_recovery_test PASSED (./build/debug/search_server): docs=48 vocab=13
  ```
- **TSan `search_server` (`port 18081` / `18091`, `-fsanitize=thread -g`)**:
  ```text
  stress_test PASSED (./build/tsan/search_server): threads=32 total_ops=6464 elapsed=0.964s throughput=6704.9 ops/s stats={'docs': 294, 'vocab': 204, 'version': 1692, 'cache_size': 7, 'cache_cap': 256, 'hits': 1493, 'misses': 2987, 'evictions': 0, 'stale': 1588}
  wal_recovery_test PASSED (./build/tsan/search_server): docs=48 vocab=13
  ```
  Clean `SIGTERM` exit (`0`) with **0 ThreadSanitizer warnings**.

### 3. C++ In-Process Release Benchmark (`./build/release/benchmark`)
Corpus: `5,000` docs (`25`–`40` tokens/doc, `600`-term vocab, `300` topic buckets), `8,000` queries/run (`top_k=10`, `cache_cap=1024`, `cache_shards=16`):

#### Single-Thread LRU ON vs OFF (80/20 hot/cold)
| Workload | QPS | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | hit% | evictions | stale_evictions |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `1T LRU OFF (cap=0)` | 11772.1 | 0.0849 | 0.0983 | 0.1068 | 0.1253 | 0.00% | 0 | 0 |
| `1T LRU ON (cap=1024, shards=16)` | 186974.8 | 0.0053 | 0.0006 | 0.0199 | 0.0552 | 79.60% | 608 | 0 |

- **1T Speedup (`LRU ON` vs `OFF`)**: **15.88x**

#### `ThreadPool` Scaling (`1`, `4`, `8`, `16` workers, 80/20 hot/cold)
| Workload | QPS | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | hit% | evictions | stale_evictions |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `1T Pool LRU OFF` | 11566.8 | 0.0863 | 0.0985 | 0.1082 | 0.1388 | 0.00% | 0 | 0 |
| `4T Pool LRU OFF` | 40391.6 | 0.0987 | 0.1024 | 0.1654 | 0.1838 | 0.00% | 0 | 0 |
| `8T Pool LRU OFF` | 62286.5 | 0.1278 | 0.1294 | 0.1912 | 0.2486 | 0.00% | 0 | 0 |
| `16T Pool LRU OFF` | 88210.2 | 0.1781 | 0.1869 | 0.2226 | 0.6791 | 0.00% | 0 | 0 |
| `1T Pool LRU ON` | 170831.7 | 0.0057 | 0.0006 | 0.0210 | 0.0593 | 79.60% | 608 | 0 |
| `4T Pool LRU ON` | 630941.3 | 0.0061 | 0.0007 | 0.0220 | 0.0697 | 79.51% | 608 | 0 |
| `8T Pool LRU ON` | 1039059.0 | 0.0072 | 0.0008 | 0.0310 | 0.0886 | 79.36% | 608 | 0 |
| `16T Pool LRU ON` | 1181552.1 | 0.0116 | 0.0011 | 0.0409 | 0.1488 | 79.19% | 608 | 0 |

> **Hardware scaling note (`8T → 16T`):** Because the host CPU has **8 physical cores / 16 SMT threads**, `1T → 4T → 8T` scales across dedicated physical cores (`170.8k → 630.9k → 1,039.1k QPS`, **6.08×**), while `8T → 16T` hits physical core saturation and adds only SMT headroom (`+14%` QPS, avg latency rising from `0.0072 ms` to `0.0116 ms`). Moving cache stats counters into aligned per-shard fields cut cross-core cache-line bouncing on `4T` and `8T`.

#### Cold Unique vs Warm 80/20 vs Periodic Document Updates
| Workload | QPS | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | hit% | evictions | stale_evictions |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Cold unique queries | 44003.0 | 0.0227 | 0.0184 | 0.0558 | 0.0626 | 0.00% | 6976 | 0 |
| Warm 80/20 queries | 186790.1 | 0.0053 | 0.0006 | 0.0198 | 0.0557 | 79.60% | 608 | 0 |
| Mixed 80/20 + update every 200 | 91817.5 | 0.0106 | 0.0006 | 0.0990 | 0.1098 | 75.02% | 214 | 777 |
| Mixed 80/20 + update every 25 | 23512.1 | 0.0405 | 0.0176 | 0.1188 | 0.1387 | 49.71% | 0 | 3649 |

> **Benchmark note — Cold unique (`44,003.0 QPS`) vs `1T LRU OFF` (`11,772.1 QPS`):** Both achieve `0%` hits, but `1T LRU OFF` runs the `80/20` query set whose hot queries always pair **two** heavy biased common terms (`term0..59`, selected at `20%` bias plus uniform baseline in `src/benchmark.cpp`) with a `topic` bucket, scanning large posting lists per query. `Cold unique` pairs an absent `uniqueq<i>` token (`0` postings) with a **single** uniformly sampled term (`term0..599`, 90% in the sparser `60..599` range) and a `topic` term, scanning much shorter posting lists. Note also that BM25 + single-pass tokenization improved `Cold unique` throughput (`43,137.9 → 44,003.0 QPS`) with zero regression.

### 4. TCP Wire Benchmark (`scripts/benchmark.py`)

#### 2,000-Document Corpus (`python3 scripts/benchmark.py --bin ./build/release/search_server`)
| Workload | Ops | Elapsed | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Cache Hit Rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1T `SEARCH` (LRU Cache OFF) | 2000 | 0.486s | 4117.3 | 0.242 | 0.207 | 0.401 | 0.491 | 0.0% |
| 1T `SEARCH` (LRU Cache ON, 16 shards) | 2000 | 0.241s | 8302.2 | 0.120 | 0.116 | 0.146 | 0.168 | 99.5% |
| 16T Concurrent `SEARCH` (Cache OFF) | 6400 | 0.728s | 8791.2 | 1.769 | 1.612 | 3.458 | 4.512 | 0.0% |
| 16T Concurrent `SEARCH` (Cache ON, 16 shards) | 6400 | 0.665s | 9627.8 | 1.615 | 1.499 | 3.158 | 4.237 | 99.8% |
| 16T Mixed (`12R/4W`, Cache ON) | 4000 | 0.433s | 9241.5 | 1.670 | 1.530 | 3.290 | 4.333 | 60.0% |

- `Speedup (Cache ON vs OFF)`: **2.02x** (1T), **1.10x** (16T) | Mixed `stale_evictions=938`.
- **Loopback / harness floor note:** On 2,000 docs, `1T` cached (`8,302.2 ops/s`, `p50=0.116 ms`) and `16T` cached (`9,627.8 ops/s`) flatten against the WSL2 loopback and Python synchronous `SearchClient.search()` round-trip/GIL floor. At `10,000` docs below, larger index scans expose a bigger cache speedup (**6.29×** on `1T`, **1.30×** on `16T`).

#### 10,000-Document Corpus (`python3 scripts/benchmark.py --bin ./build/release/search_server --docs 10000 --seq-ops 1000 --conc-ops 200`)
| Workload | Ops | Elapsed | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Cache Hit Rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1T `SEARCH` (LRU Cache OFF) | 1000 | 0.760s | 1315.5 | 0.759 | 0.532 | 1.810 | 2.364 | 0.0% |
| 1T `SEARCH` (LRU Cache ON, 16 shards) | 1000 | 0.121s | 8271.3 | 0.120 | 0.117 | 0.151 | 0.175 | 99.0% |
| 16T Concurrent `SEARCH` (Cache OFF) | 3200 | 0.420s | 7620.3 | 1.998 | 1.795 | 3.773 | 4.670 | 0.0% |
| 16T Concurrent `SEARCH` (Cache ON, 16 shards) | 3200 | 0.323s | 9921.8 | 1.533 | 1.437 | 2.976 | 3.776 | 99.5% |
| 16T Mixed (`12R/4W`, Cache ON) | 4000 | 0.420s | 9523.4 | 1.560 | 1.452 | 3.212 | 4.181 | 63.9% |

- `Speedup (Cache ON vs OFF)`: **6.29x** (1T, p99 `2.364ms` → `0.175ms`), **1.30x** (16T, p99 `4.670ms` → `3.776ms`) | Mixed `stale_evictions=555`.

### 5. C++ TCP Load Client (`./build/release/tcp_benchmark`)
Isolates TCP server throughput from Python thread/GIL overhead (`2,000`-doc corpus, `search_server --threads 8 --queue-size 1024 --cache-capacity 1024 --cache-shards 16`):

```text
tcp_benchmark (search, threads=1, ops=2000): elapsed=0.161s throughput=12390.9 ops/s avg=0.080ms p50=0.075ms p95=0.110ms p99=0.147ms
tcp_benchmark (search, threads=16, ops=16000): elapsed=0.236s throughput=67762.1 ops/s avg=0.212ms p50=0.210ms p95=0.343ms p99=0.404ms
tcp_benchmark (mixed, threads=16, ops=8000): elapsed=0.142s throughput=56400.9 ops/s avg=0.266ms p50=0.240ms p95=0.509ms p99=0.815ms
```

### 6. Milestone 4 Baseline vs Phase 3 Comparison (Global Invalidation + TF-IDF vs Per-Term Epochs + BM25)
| Benchmark / Workload | Milestone 4 Baseline | Phase 3 (Per-Term Epochs + BM25) | Delta |
|---|---:|---:|---:|
| In-process `Cold unique` QPS | 43,137.9 QPS (avg `0.0231 ms`) | **44,003.0 QPS** (avg `0.0227 ms`) | `+2.0%` (zero regression) |
| In-process `Mixed update every 200` hit% / QPS | 64.18% / 43,030.6 QPS (`p99=0.1170 ms`) | **75.02%** / **91,817.5 QPS** (`p99=0.1098 ms`) | **+10.84 pts**, **2.13× QPS** |
| In-process `Mixed update every 25` hit% / QPS | 19.54% / 13,036.3 QPS (`p99=0.1432 ms`) | **49.71%** / **23,512.1 QPS** (`p99=0.1387 ms`) | **+30.17 pts**, **1.80× QPS** |
| TCP `2k` `16T Mixed (12R/4W)` hit% / `p99` | 16.4% / `5.131 ms` (`7,968.9 ops/s`) | **60.0%** / **`4.333 ms`** (`9,241.5 ops/s`) | **+43.6 pts**, **-15.6% p99** |
| TCP `10k` `16T Mixed (12R/4W)` hit% / `p99` | 48.1% / `10.285 ms` (`6,912.8 ops/s`) | **63.9%** / **`4.181 ms`** (`9,523.4 ops/s`) | **+15.8 pts**, **-59.3% p99** |
| C++ `tcp_benchmark` `16T mixed` QPS / `p99` | 49,669.4 ops/s / `0.895 ms` (`stale=1555`) | **56,400.9 ops/s** / **`0.815 ms`** (`stale=645`) | **+13.6% QPS**, **-58.5% stale** |
