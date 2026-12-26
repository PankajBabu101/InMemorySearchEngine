#!/usr/bin/env python3
"""End-to-end SIGKILL + truncated-tail WAL recovery test for search_server (Phase 4)."""

import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time


class Client:
    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("r", encoding="utf-8", newline="\n")

    def cmd(self, line: str) -> str:
        self.sock.sendall((line + "\n").encode("utf-8"))
        resp = self.reader.readline()
        if not resp:
            raise RuntimeError(f"EOF awaiting response for {line!r}")
        return resp.rstrip("\r\n")

    def search(self, k: int, query: str) -> list[tuple[str, str]]:
        self.sock.sendall(f"SEARCH {k} {query}\n".encode("utf-8"))
        hdr = self.reader.readline().rstrip("\r\n")
        assert hdr.startswith("RESULTS "), f"Unexpected SEARCH header: {hdr!r}"
        cnt = int(hdr.split(" ", 1)[1])
        hits: list[tuple[str, str]] = []
        for _ in range(cnt):
            line = self.reader.readline().rstrip("\r\n")
            _, doc_id, score = line.split(" ", 2)
            hits.append((doc_id, score))
        end = self.reader.readline().rstrip("\r\n")
        assert end == "END_RESULTS", f"Expected END_RESULTS, got {end!r}"
        return hits

    def close(self) -> None:
        try:
            self.reader.close()
        finally:
            self.sock.close()


def parse_stats(line: str) -> dict[str, int]:
    assert line.startswith("STATS "), line
    return {k: int(v) for k, v in (tok.split("=", 1) for tok in line[6:].split())}


def start_server(bin_path: str, port: int, wal_dir: str) -> subprocess.Popen[str]:
    env = os.environ.copy()
    env.setdefault("TSAN_OPTIONS", "halt_on_error=1 second_deadlock_stack=1")
    proc = subprocess.Popen(
        [
            bin_path,
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--threads",
            "4",
            "--queue-size",
            "256",
            "--cache-capacity",
            "64",
            "--cache-shards",
            "4",
            "--wal-dir",
            wal_dir,
            "--wal-compact-bytes",
            "1024",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
    )
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"search_server exited early ({proc.returncode}):\n{out}")
        try:
            c = Client("127.0.0.1", port, timeout=1.0)
            try:
                if c.cmd("PING") == "PONG":
                    return proc
            finally:
                c.close()
        except OSError:
            time.sleep(0.05)
    proc.kill()
    proc.wait()
    raise TimeoutError("Timed out starting search_server")


def main() -> int:
    parser = argparse.ArgumentParser(description="SIGKILL + truncated-tail WAL recovery test")
    parser.add_argument("--bin", default="./build/debug/search_server")
    parser.add_argument("--port", type=int, default=18090)
    args = parser.parse_args()

    wal_dir = tempfile.mkdtemp(prefix="search_wal_sigkill_")
    try:
        proc1 = start_server(args.bin, args.port, wal_dir)
        c = Client("127.0.0.1", args.port)
        try:
            for i in range(60):
                assert c.cmd(f"INDEX d{i} distributed consensus bm25 topic{i % 6} v1") == "OK"
            for i in range(10):
                assert c.cmd(f"INDEX d{i} concise durable match bm25") == "OK"
            for i in range(45, 57):
                assert c.cmd(f"DELETE d{i}") == "DELETED"

            st1 = parse_stats(c.cmd("STATS"))
            q1_before = c.search(10, "concise durable bm25")
            q2_before = c.search(10, "distributed consensus topic2")
            doc5_before = c.cmd("GET d5")
            doc50_before = c.cmd("GET d50")
            assert st1["docs"] == 48, st1
            assert doc5_before == "DOC concise durable match bm25"
            assert doc50_before == "NOT_FOUND"
        finally:
            c.close()

        # Abrupt SIGKILL crash + corrupt torn WAL tail
        proc1.kill()
        proc1.wait(timeout=5.0)
        out1 = proc1.stdout.read() if proc1.stdout else ""
        if proc1.stdout:
            proc1.stdout.close()
        assert "ThreadSanitizer" not in out1, out1

        log_path = os.path.join(wal_dir, "wal.log")
        with open(log_path, "ab") as f:
            f.write(b"\x10\x00\x00\x00\xde\xad\xbe\xefpartial_corrupt")

        proc2 = start_server(args.bin, args.port, wal_dir)
        try:
            c2 = Client("127.0.0.1", args.port)
            try:
                st2 = parse_stats(c2.cmd("STATS"))
                assert st2["docs"] == st1["docs"], f"docs mismatch: {st2} vs {st1}"
                assert st2["vocab"] == st1["vocab"], f"vocab mismatch: {st2} vs {st1}"
                assert c2.cmd("GET d5") == doc5_before
                assert c2.cmd("GET d50") == doc50_before
                assert c2.search(10, "concise durable bm25") == q1_before
                assert c2.search(10, "distributed consensus topic2") == q2_before
                assert c2.cmd("QUIT") == "BYE"
            finally:
                c2.close()
        finally:
            proc2.terminate()
            rc2 = proc2.wait(timeout=5.0)
            out2 = proc2.stdout.read() if proc2.stdout else ""
            if proc2.stdout:
                proc2.stdout.close()
            assert rc2 == 0, f"Restarted server exit {rc2}:\n{out2}"
            assert "ThreadSanitizer" not in out2, out2

        print(f"wal_recovery_test PASSED ({args.bin}): docs={st2['docs']} vocab={st2['vocab']}")
        return 0
    finally:
        shutil.rmtree(wal_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
