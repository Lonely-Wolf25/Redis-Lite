"""Throughput benchmark: starts the server in a separate process, then hammers it.

    python benchmark.py                      # 50 clients x 2000 requests each
    python benchmark.py --clients 100 --requests 1000 --pipeline 20

--pipeline N sends N commands before waiting for replies (like redis-benchmark -P).
The numbers go on your resume: run this on YOUR machine and quote what you see.
"""
import argparse
import asyncio
import os
import random
import subprocess
import sys
import time


async def client(port, n_requests, pipeline, keyspace):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    done = 0
    while done < n_requests:
        batch = min(pipeline, n_requests - done)
        cmds = []
        for _ in range(batch):
            k = f"key:{random.randrange(keyspace)}"
            cmds.append(f"SET {k} value".encode() if random.random() < 0.3 else f"GET {k}".encode())
        writer.write(b"\r\n".join(cmds) + b"\r\n")
        await writer.drain()
        for cmd in cmds:
            line = await reader.readline()
            if line.startswith(b"$") and line != b"$-1\r\n":
                await reader.readline()
        done += batch
    writer.close()


async def bench(port, clients, requests, pipeline, keyspace):
    start = time.perf_counter()
    await asyncio.gather(*(client(port, requests, pipeline, keyspace) for _ in range(clients)))
    elapsed = time.perf_counter() - start
    total = clients * requests
    return total, elapsed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--clients", type=int, default=50)
    ap.add_argument("--requests", type=int, default=2000)
    ap.add_argument("--pipeline", type=int, default=1)
    ap.add_argument("--keyspace", type=int, default=5000)
    ap.add_argument("--aof", action="store_true", help="benchmark with persistence enabled")
    ap.add_argument("--port", type=int, default=6391)
    args = ap.parse_args()

    cmd = [sys.executable, "-m", "redis_lite", "--port", str(args.port), "--capacity", "100000"]
    if args.aof:
        cmd += ["--aof", "bench.aof"]
    server = subprocess.Popen(cmd, cwd=os.path.dirname(os.path.abspath(__file__)),
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(0.7)
        total, elapsed = asyncio.run(bench(args.port, args.clients, args.requests, args.pipeline, args.keyspace))
        print(f"{args.clients} clients, pipeline={args.pipeline}, aof={'on' if args.aof else 'off'}: "
              f"{total:,} ops in {elapsed:.2f}s = {total / elapsed / 1000:.1f}K ops/s")
    finally:
        server.terminate()
        server.wait()
        if args.aof and os.path.exists("bench.aof"):
            os.remove("bench.aof")


if __name__ == "__main__":
    main()
