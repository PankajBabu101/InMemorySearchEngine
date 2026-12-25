#!/usr/bin/env python3
"""Benchmark script comparing LRU Cache OFF vs ON on InMemorySearchEngine search_server."""

import argparse
import statistics
import subprocess
import sys
import threading
import time
import socket


class SearchClient:
    def __init__(self, host: str, port: int, timeout: float = 30.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("r", encoding="utf-8", newline="\n")

    def cmd(self, line: str) -> str:
        self.sock.sendall((line + "\n").encode("utf-8"))
        resp = self.reader.readline()
        if not resp:
            raise RuntimeError(f"Connection closed awaiting {line!r}")
        return resp.rstrip("\r\n")

    def pipeline_cmds(self, lines: list[str]) -> list[str]:
        payload = "".join(line + "\n" for line in lines).encode("utf-8")
        self.sock.sendall(payload)
        out = []
        for _ in lines:
            resp = self.reader.readline()
            if not resp:
                raise RuntimeError("Connection closed during pipeline")
            out.append(resp.rstrip("\r\n"))
        return out

    def search(self, k: int, query: str) -> int:
        self.sock.sendall(f"SEARCH {k} {query}\n".encode("utf-8"))
        header = self.reader.readline().rstrip("\r\n")
        if not header.startswith("RESULTS "):
            raise AssertionError(f"Expected RESULTS, got {header!r}")
        count = int(header.split(" ", 1)[1])
        for _ in range(count):
            line = self.reader.readline()
            if not line.startswith("HIT "):
                raise AssertionError(f"Expected HIT, got {line!r}")
        footer = self.reader.readline().rstrip("\r\n")
        if footer != "END_RESULTS":
            raise AssertionError(f"Expected END_RESULTS, got {footer!r}")
        return count

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.sock.close()


def parse_stats(line: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for tok in line.split():
        if "=" in tok:
            k, v = tok.split("=", 1)
            if v.isdigit():
                out[k] = int(v)
    return out


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


def start_server(bin_path: str, port: int, cache_cap: int, cache_shards: int) -> subprocess.Popen[str]:
    proc = subprocess.Popen(
        [
            bin_path,
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--threads",
            "8",
            "--queue-size",
            "1024",
            "--cache-capacity",
            str(cache_cap),
            "--cache-shards",
            str(cache_shards),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"search_server exited prematurely ({proc.returncode}):\n{out}")
        try:
            c = SearchClient("127.0.0.1", port, timeout=1.0)
            try:
                if c.cmd("PING") == "PONG":
                    return proc
            finally:
                c.close()
        except OSError:
            time.sleep(0.05)
    proc.kill()
    proc.wait()
    raise TimeoutError("Timed out waiting for search_server")


def stop_server(proc: subprocess.Popen[str]) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5.0)
    if proc.stdout:
        proc.stdout.close()


def seed_corpus(port: int, num_docs: int) -> None:
    common_groups = [
        "distributed consensus replication storage engine",
        "search inverted index tokenizer ranking",
        "network tcp socket reactor threadpool",
        "memory cache eviction sharded mutex",
    ]
    c = SearchClient("127.0.0.1", port)
    try:
        batch: list[str] = []
        for i in range(num_docs):
            grp = common_groups[i % len(common_groups)]
            topic = f"topic{i % 40}"
            sub = f"sub{i % 100}"
            text = (
                f"the {grp} and {topic} with {sub} for fast reliable query processing "
                f"engine shard{i % 8} node{i % 16}"
            )
            batch.append(f"INDEX doc_{i} {text}")
            if len(batch) == 64:
                resps = c.pipeline_cmds(batch)
                assert all(r == "OK" for r in resps)
                batch.clear()
        if batch:
            resps = c.pipeline_cmds(batch)
            assert all(r == "OK" for r in resps)
        assert c.cmd("QUIT") == "BYE"
    finally:
        c.close()


def build_hot_queries() -> list[str]:
    base = [
        "distributed consensus storage",
        "search inverted index",
        "the tcp socket reactor and threadpool",
        "sharded cache eviction mutex",
        "consensus topic3 distributed",
        "reliable query processing topic7",
        "distributed engine shard2 sub14",
        "vector search consensus topic11",
        "network reactor threadpool topic5",
        "storage replication shard4 sub22",
    ]
    # Include synonymous reorderings & stop words to exercise canonical_query_key normalization
    variants = []
    for q in base:
        words = q.split()
        variants.append(q)
        variants.append(" ".join(reversed(words)) + " and the")
    return variants


def bench_single_search(
    bin_path: str, port: int, num_docs: int, ops: int, cache_cap: int, cache_shards: int
) -> dict[str, float]:
    proc = start_server(bin_path, port, cache_cap, cache_shards)
    try:
        seed_corpus(port, num_docs)
        queries = build_hot_queries()

        c = SearchClient("127.0.0.1", port)
        lats: list[float] = []
        try:
            for q in queries:
                c.search(10, q)
            t_start = time.perf_counter()
            for i in range(ops):
                q = queries[i % len(queries)]
                t0 = time.perf_counter()
                cnt = c.search(10, q)
                assert cnt > 0
                lats.append((time.perf_counter() - t0) * 1000.0)
            elapsed = time.perf_counter() - t_start
            stats = parse_stats(c.cmd("STATS"))
            assert c.cmd("QUIT") == "BYE"
        finally:
            c.close()
    finally:
        stop_server(proc)

    lats.sort()
    total_lookups = stats["hits"] + stats["misses"]
    hit_rate = (100.0 * stats["hits"] / total_lookups) if total_lookups else 0.0
    return {
        "ops": float(ops),
        "elapsed_s": elapsed,
        "ops_per_s": ops / elapsed,
        "avg_ms": statistics.fmean(lats),
        "p50_ms": percentile(lats, 50.0),
        "p95_ms": percentile(lats, 95.0),
        "p99_ms": percentile(lats, 99.0),
        "hit_rate": hit_rate,
    }


def bench_concurrent_search(
    bin_path: str, port: int, num_docs: int, threads: int, ops_per_thread: int, cache_cap: int, cache_shards: int
) -> dict[str, float]:
    proc = start_server(bin_path, port, cache_cap, cache_shards)
    try:
        seed_corpus(port, num_docs)
        queries = build_hot_queries()
        all_lats: list[list[float]] = [[] for _ in range(threads)]
        barrier = threading.Barrier(threads)

        def worker(tid: int) -> None:
            c = SearchClient("127.0.0.1", port)
            try:
                assert c.cmd("PING") == "PONG"
                barrier.wait(timeout=15.0)
                lats: list[float] = []
                for i in range(ops_per_thread):
                    q = queries[(tid + i) % len(queries)]
                    t0 = time.perf_counter()
                    cnt = c.search(10, q)
                    assert cnt > 0
                    lats.append((time.perf_counter() - t0) * 1000.0)
                all_lats[tid] = lats
                assert c.cmd("QUIT") == "BYE"
            finally:
                c.close()

        workers = [threading.Thread(target=worker, args=(tid,)) for tid in range(threads)]
        t_start = time.perf_counter()
        for w in workers:
            w.start()
        for w in workers:
            w.join()
        elapsed = time.perf_counter() - t_start

        verifier = SearchClient("127.0.0.1", port)
        try:
            stats = parse_stats(verifier.cmd("STATS"))
            assert verifier.cmd("QUIT") == "BYE"
        finally:
            verifier.close()
    finally:
        stop_server(proc)

    merged = sorted(x for sub in all_lats for x in sub)
    total_ops = len(merged)
    total_lookups = stats["hits"] + stats["misses"]
    hit_rate = (100.0 * stats["hits"] / total_lookups) if total_lookups else 0.0
    return {
        "ops": float(total_ops),
        "elapsed_s": elapsed,
        "ops_per_s": total_ops / elapsed,
        "avg_ms": statistics.fmean(merged),
        "p50_ms": percentile(merged, 50.0),
        "p95_ms": percentile(merged, 95.0),
        "p99_ms": percentile(merged, 99.0),
        "hit_rate": hit_rate,
    }


def bench_mixed_rw(
    bin_path: str, port: int, num_docs: int, readers: int, writers: int, ops_per_thread: int
) -> dict[str, float]:
    proc = start_server(bin_path, port, cache_cap=1024, cache_shards=16)
    try:
        seed_corpus(port, num_docs)
        queries = build_hot_queries()
        total_threads = readers + writers
        all_lats: list[list[float]] = [[] for _ in range(total_threads)]
        barrier = threading.Barrier(total_threads)

        def reader_worker(idx: int) -> None:
            c = SearchClient("127.0.0.1", port)
            try:
                assert c.cmd("PING") == "PONG"
                barrier.wait(timeout=15.0)
                lats: list[float] = []
                for i in range(ops_per_thread):
                    q = queries[(idx + i) % len(queries)]
                    t0 = time.perf_counter()
                    assert c.search(10, q) > 0
                    lats.append((time.perf_counter() - t0) * 1000.0)
                all_lats[idx] = lats
                assert c.cmd("QUIT") == "BYE"
            finally:
                c.close()

        def writer_worker(idx: int, wid: int) -> None:
            c = SearchClient("127.0.0.1", port)
            try:
                assert c.cmd("PING") == "PONG"
                barrier.wait(timeout=15.0)
                lats: list[float] = []
                for i in range(ops_per_thread):
                    doc_id = f"dyn_{wid}_{i % 20}"
                    t0 = time.perf_counter()
                    assert c.cmd(f"INDEX {doc_id} distributed consensus topic{i % 10}") == "OK"
                    lats.append((time.perf_counter() - t0) * 1000.0)
                all_lats[idx] = lats
                assert c.cmd("QUIT") == "BYE"
            finally:
                c.close()

        workers = [threading.Thread(target=reader_worker, args=(i,)) for i in range(readers)]
        workers += [threading.Thread(target=writer_worker, args=(readers + w, w)) for w in range(writers)]
        t_start = time.perf_counter()
        for w in workers:
            w.start()
        for w in workers:
            w.join()
        elapsed = time.perf_counter() - t_start

        verifier = SearchClient("127.0.0.1", port)
        try:
            stats = parse_stats(verifier.cmd("STATS"))
            assert verifier.cmd("QUIT") == "BYE"
        finally:
            verifier.close()
    finally:
        stop_server(proc)

    merged = sorted(x for sub in all_lats for x in sub)
    total_ops = len(merged)
    total_lookups = stats["hits"] + stats["misses"]
    hit_rate = (100.0 * stats["hits"] / total_lookups) if total_lookups else 0.0
    return {
        "ops": float(total_ops),
        "elapsed_s": elapsed,
        "ops_per_s": total_ops / elapsed,
        "avg_ms": statistics.fmean(merged),
        "p50_ms": percentile(merged, 50.0),
        "p95_ms": percentile(merged, 95.0),
        "p99_ms": percentile(merged, 99.0),
        "hit_rate": hit_rate,
        "stale": float(stats["stale"]),
    }


def fmt(name: str, r: dict[str, float]) -> str:
    return (
        f"| {name} | {int(r['ops'])} | {r['elapsed_s']:.3f}s | {r['ops_per_s']:.1f} | "
        f"{r['avg_ms']:.3f} | {r['p50_ms']:.3f} | {r['p95_ms']:.3f} | {r['p99_ms']:.3f} | "
        f"{r['hit_rate']:.1f}% |"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark LRU Cache OFF vs ON on search_server")
    parser.add_argument("--bin", default="./build/release/search_server")
    parser.add_argument("--docs", type=int, default=2000)
    parser.add_argument("--seq-ops", type=int, default=2000)
    parser.add_argument("--conc-threads", type=int, default=16)
    parser.add_argument("--conc-ops", type=int, default=400)
    parser.add_argument("--base-port", type=int, default=18180)
    args = parser.parse_args()

    seq_off = bench_single_search(args.bin, args.base_port, args.docs, args.seq_ops, 0, 1)
    seq_on = bench_single_search(args.bin, args.base_port + 1, args.docs, args.seq_ops, 1024, 16)

    conc_off = bench_concurrent_search(
        args.bin, args.base_port + 2, args.docs, args.conc_threads, args.conc_ops, 0, 1
    )
    conc_on = bench_concurrent_search(
        args.bin, args.base_port + 3, args.docs, args.conc_threads, args.conc_ops, 1024, 16
    )

    mixed = bench_mixed_rw(args.bin, args.base_port + 4, args.docs, readers=12, writers=4, ops_per_thread=250)

    print(f"Benchmark binary: {args.bin} | Corpus: {args.docs} docs")
    print("| Workload | Ops | Elapsed | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Cache Hit Rate |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    print(fmt("1T SEARCH (LRU Cache OFF)", seq_off))
    print(fmt("1T SEARCH (LRU Cache ON, 16 shards)", seq_on))
    print(fmt(f"{args.conc_threads}T Concurrent SEARCH (Cache OFF)", conc_off))
    print(fmt(f"{args.conc_threads}T Concurrent SEARCH (Cache ON, 16 shards)", conc_on))
    print(fmt("16T Mixed (12R/4W, Cache ON)", mixed))
    print(
        f"Speedup (Cache ON vs OFF): 1T={seq_on['ops_per_s'] / seq_off['ops_per_s']:.2f}x, "
        f"{args.conc_threads}T={conc_on['ops_per_s'] / conc_off['ops_per_s']:.2f}x | "
        f"Mixed stale_evictions={int(mixed['stale'])}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
