#!/usr/bin/env python3
"""32-thread concurrent stress test launching search_server (Milestone 4)."""

import argparse
import os
import random
import socket
import subprocess
import sys
import threading
import time


class SearchClient:
    def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("r", encoding="utf-8", newline="\n")

    def cmd(self, line: str) -> str:
        self.sock.sendall((line + "\n").encode("utf-8"))
        resp = self.reader.readline()
        if not resp:
            raise RuntimeError(f"Connection closed awaiting {line!r}")
        return resp.rstrip("\r\n")

    def search(self, k: int, query: str) -> list[tuple[str, float]]:
        self.sock.sendall(f"SEARCH {k} {query}\n".encode("utf-8"))
        header = self.reader.readline().rstrip("\r\n")
        if not header.startswith("RESULTS "):
            raise AssertionError(f"Expected RESULTS, got {header!r}")
        count = int(header.split(" ", 1)[1])
        hits: list[tuple[str, float]] = []
        for _ in range(count):
            line = self.reader.readline().rstrip("\r\n")
            if not line.startswith("HIT "):
                raise AssertionError(f"Expected HIT, got {line!r}")
            _, doc_id, score_str = line.split(" ", 2)
            hits.append((doc_id, float(score_str)))
        footer = self.reader.readline().rstrip("\r\n")
        if footer != "END_RESULTS":
            raise AssertionError(f"Expected END_RESULTS, got {footer!r}")
        return hits

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.sock.close()


def parse_stats(line: str) -> dict[str, int]:
    if not line.startswith("STATS "):
        raise AssertionError(f"Expected STATS, got {line!r}")
    out: dict[str, int] = {}
    for tok in line[len("STATS "):].split():
        k, v = tok.split("=", 1)
        out[k] = int(v)
    return out


def start_server(args: argparse.Namespace) -> subprocess.Popen[str]:
    cmd = [
        args.bin,
        "--host",
        args.host,
        "--port",
        str(args.port),
        "--threads",
        str(args.server_threads),
        "--queue-size",
        str(args.queue_size),
        "--cache-capacity",
        str(args.cache_capacity),
        "--cache-shards",
        str(args.cache_shards),
    ]
    env = os.environ.copy()
    env.setdefault("TSAN_OPTIONS", "halt_on_error=1 second_deadlock_stack=1")
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
    )

    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"search_server exited prematurely ({proc.returncode}):\n{out}")
        try:
            c = SearchClient(args.host, args.port, timeout=1.0)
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


def worker(
    tid: int,
    host: str,
    port: int,
    ops: int,
    barrier: threading.Barrier,
    errors: list[str],
    op_counts: list[int],
    mutation_counts: list[int],
) -> None:
    client = None
    local_ops = 0
    local_mutations = 0
    rng = random.Random(1000 + tid)
    queries = [
        "distributed consensus engine",
        "the consensus and distributed",
        "search inverted index",
        "sharded lru cache",
        f"topic{tid % 10} distributed",
    ]
    try:
        client = SearchClient(host, port)
        assert client.cmd("PING") == "PONG"
        local_ops += 1
        barrier.wait(timeout=15.0)

        for i in range(ops):
            bucket = i % 10  # 70% SEARCH, 20% INDEX, 10% DELETE
            doc_id = f"t{tid}_d{rng.randrange(12)}"
            if bucket < 7:
                q = queries[i % len(queries)]
                hits = client.search(10, q)
                assert len(hits) <= 10
                for idx in range(1, len(hits)):
                    prev_doc, prev_sc = hits[idx - 1]
                    cur_doc, cur_sc = hits[idx]
                    assert prev_sc >= cur_sc, f"Scores not descending: {hits}"
                    if prev_sc == cur_sc:
                        assert prev_doc < cur_doc, f"Tie-break order violated: {hits}"
            elif bucket < 9:
                text = f"distributed consensus search topic{i % 10} uniq{tid}x{i % 8}"
                assert client.cmd(f"INDEX {doc_id} {text}") == "OK"
                local_mutations += 1
            else:
                del_resp = client.cmd(f"DELETE {doc_id}")
                assert del_resp in ("DELETED", "NOT_FOUND"), f"Unexpected DELETE resp: {del_resp!r}"
                if del_resp == "DELETED":
                    local_mutations += 1
            local_ops += 1

        assert client.cmd("QUIT") == "BYE"
        local_ops += 1
        op_counts[tid] = local_ops
        mutation_counts[tid] = local_mutations
    except Exception as exc:
        errors.append(f"Thread {tid} failed: {exc!r}")
    finally:
        if client is not None:
            client.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="32-thread mixed SEARCH/INDEX/DELETE stress test")
    parser.add_argument("--bin", default="./build/debug/search_server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--threads", type=int, default=32)
    parser.add_argument("--ops", type=int, default=200)
    parser.add_argument("--server-threads", type=int, default=8)
    parser.add_argument("--queue-size", type=int, default=1024)
    parser.add_argument("--cache-capacity", type=int, default=256)
    parser.add_argument("--cache-shards", type=int, default=16)
    args = parser.parse_args()

    proc = start_server(args)
    try:
        seed = SearchClient(args.host, args.port)
        seed_docs = 40
        try:
            for i in range(seed_docs):
                assert (
                    seed.cmd(
                        f"INDEX seed_{i} distributed consensus search inverted index sharded lru cache topic{i % 10}"
                    )
                    == "OK"
                )
            assert seed.cmd("QUIT") == "BYE"
        finally:
            seed.close()

        barrier = threading.Barrier(args.threads)
        errors: list[str] = []
        op_counts = [0] * args.threads
        mutation_counts = [0] * args.threads

        t0 = time.perf_counter()
        threads = [
            threading.Thread(
                target=worker,
                args=(tid, args.host, args.port, args.ops, barrier, errors, op_counts, mutation_counts),
            )
            for tid in range(args.threads)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        elapsed = time.perf_counter() - t0

        if errors:
            for err in errors:
                print(err, file=sys.stderr)
            return 1

        verifier = SearchClient(args.host, args.port)
        try:
            stats = parse_stats(verifier.cmd("STATS"))
            assert verifier.cmd("QUIT") == "BYE"
        finally:
            verifier.close()

        expected_version = seed_docs + sum(mutation_counts)
        assert stats["docs"] >= seed_docs, f"Expected >= {seed_docs} seed docs, got {stats}"
        assert stats["vocab"] > 0, f"Expected vocab > 0, got {stats}"
        assert stats["version"] == expected_version, (
            f"Expected version={expected_version}, got {stats}"
        )
        assert stats["cache_cap"] == args.cache_capacity, stats
        assert stats["cache_size"] <= stats["cache_cap"], stats
        assert stats["hits"] + stats["misses"] > 0, stats
        assert stats["stale"] >= 0, stats
    finally:
        proc.terminate()
        try:
            srv_rc = proc.wait(timeout=10.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            srv_rc = proc.wait(timeout=5.0)
        srv_out = proc.stdout.read() if proc.stdout else ""

    if "ThreadSanitizer" in srv_out or "data race" in srv_out.lower():
        print(f"ThreadSanitizer warning detected in {args.bin}:\n{srv_out}", file=sys.stderr)
        return 1
    if srv_rc != 0:
        print(f"search_server exited with non-zero code {srv_rc}:\n{srv_out}", file=sys.stderr)
        return 1

    total_ops = sum(op_counts)
    print(
        f"stress_test PASSED ({args.bin}): threads={args.threads} total_ops={total_ops} "
        f"elapsed={elapsed:.3f}s throughput={total_ops / elapsed:.1f} ops/s stats={stats}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
