"""asyncio TCP server: one coroutine per client + one background expiry sweeper."""
import argparse
import asyncio
import logging

from .db import CommandError, Database
from .protocol import ProtocolError, encode, read_command

log = logging.getLogger("redis_lite")


async def handle_client(reader, writer, db: Database) -> None:
    try:
        while True:
            try:
                args = await read_command(reader)
            except ProtocolError as exc:
                writer.write(b"-ERR " + str(exc).encode() + b"\r\n")
                await writer.drain()
                break
            if args is None:
                break
            if not args:
                continue
            if args[0].upper() == "QUIT":
                writer.write(b"+OK\r\n")
                await writer.drain()
                break
            try:
                reply = db.execute(args)
            except CommandError as exc:
                reply = exc
            writer.write(encode(reply))
            await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass


async def sweeper(db: Database, interval: float) -> None:
    """Active expiry: delete dead keys even if nobody reads them."""
    while True:
        await asyncio.sleep(interval)
        db.store.purge_expired()


async def start_server(db: Database, host="127.0.0.1", port=6380, sweep_interval=0.1):
    server = await asyncio.start_server(lambda r, w: handle_client(r, w, db), host, port)
    task = asyncio.create_task(sweeper(db, sweep_interval))
    return server, task


async def run(host: str, port: int, db: Database) -> None:
    server, task = await start_server(db, host, port)
    addr = server.sockets[0].getsockname()
    log.info("redis-lite listening on %s:%s", addr[0], addr[1])
    try:
        async with server:
            await server.serve_forever()
    finally:
        task.cancel()
        db.shutdown()


def main() -> None:
    parser = argparse.ArgumentParser(description="Redis-Lite server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("--capacity", type=int, default=10_000, help="max keys before LRU eviction")
    parser.add_argument("--aof", default=None, help="path of the append-only file (enables persistence)")
    parser.add_argument("--fsync", action="store_true", help="fsync after every write (slower, safer)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    db = Database(args.capacity, args.aof, fsync=args.fsync)
    try:
        asyncio.run(run(args.host, args.port, db))
    except KeyboardInterrupt:
        log.info("bye")


if __name__ == "__main__":
    main()
