import asyncio

from redis_lite import Database
from redis_lite.server import start_server


async def start(db=None, sweep=0.02):
    db = db or Database()
    server, task = await start_server(db, "127.0.0.1", 0, sweep_interval=sweep)
    port = server.sockets[0].getsockname()[1]
    return server, task, port


async def stop(server, task):
    task.cancel()
    server.close()
    await server.wait_closed()


async def ask(reader, writer, text):
    writer.write(text if isinstance(text, bytes) else text.encode() + b"\r\n")
    await writer.drain()
    first = await reader.readline()
    if first.startswith(b"$") and first != b"$-1\r\n":
        first += await reader.readline()
    return first


def test_inline_commands_and_replies():
    async def main():
        server, task, port = await start()
        r, w = await asyncio.open_connection("127.0.0.1", port)
        assert await ask(r, w, "PING") == b"+PONG\r\n"
        assert await ask(r, w, 'SET name "Ada Lovelace"') == b"+OK\r\n"
        assert await ask(r, w, "GET name") == b"$12\r\nAda Lovelace\r\n"
        assert await ask(r, w, "GET nothing") == b"$-1\r\n"
        assert await ask(r, w, "DBSIZE") == b":1\r\n"
        assert (await ask(r, w, "BOGUS")).startswith(b"-ERR unknown command")
        assert await ask(r, w, "QUIT") == b"+OK\r\n"
        assert await r.read() == b""              # server closed the connection
        w.close()
        await stop(server, task)
    asyncio.run(main())


def test_resp_array_requests_like_redis_cli():
    async def main():
        server, task, port = await start()
        r, w = await asyncio.open_connection("127.0.0.1", port)
        assert await ask(r, w, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n") == b"+OK\r\n"
        assert await ask(r, w, b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n") == b"$5\r\nhello\r\n"
        w.close()
        await stop(server, task)
    asyncio.run(main())


def test_garbage_gets_error_not_crash():
    async def main():
        server, task, port = await start()
        r, w = await asyncio.open_connection("127.0.0.1", port)
        assert (await ask(r, w, b"*abc\r\n")).startswith(b"-ERR protocol error")
        r2, w2 = await asyncio.open_connection("127.0.0.1", port)   # server still alive
        assert await ask(r2, w2, "PING") == b"+PONG\r\n"
        assert (await ask(r2, w2, 'SET a "unterminated')).startswith(b"-ERR")
        w.close(); w2.close()
        await stop(server, task)
    asyncio.run(main())


def test_background_sweeper_removes_untouched_keys():
    async def main():
        db = Database()
        server, task, port = await start(db, sweep=0.02)
        r, w = await asyncio.open_connection("127.0.0.1", port)
        await ask(r, w, "SET temp x EX 1")
        assert len(db.store) == 1
        await asyncio.sleep(1.2)                  # nobody GETs it...
        assert len(db.store) == 0                 # ...but the sweeper still freed it
        w.close()
        await stop(server, task)
    asyncio.run(main())


def test_many_concurrent_clients_see_consistent_counts():
    async def client(port, i):
        r, w = await asyncio.open_connection("127.0.0.1", port)
        for j in range(20):
            assert await ask(r, w, f"SET c{i}:{j} {i * j}") == b"+OK\r\n"
        for j in range(20):
            got = await ask(r, w, f"GET c{i}:{j}")
            assert got == f"${len(str(i * j))}\r\n{i * j}\r\n".encode()
        w.close()

    async def main():
        server, task, port = await start(Database(capacity=100_000))
        await asyncio.gather(*(client(port, i) for i in range(100)))
        r, w = await asyncio.open_connection("127.0.0.1", port)
        assert await ask(r, w, "DBSIZE") == b":2000\r\n"
        w.close()
        await stop(server, task)
    asyncio.run(main())


def test_persistence_across_server_restart(tmp_path):
    path = str(tmp_path / "x.aof")

    async def main():
        db = Database(aof_path=path)
        server, task, port = await start(db)
        r, w = await asyncio.open_connection("127.0.0.1", port)
        await ask(r, w, "SET persisted yes")
        w.close()
        await stop(server, task)
        db.close()

        db2 = Database(aof_path=path)
        server, task, port = await start(db2)
        r, w = await asyncio.open_connection("127.0.0.1", port)
        assert await ask(r, w, "GET persisted") == b"$3\r\nyes\r\n"
        w.close()
        await stop(server, task)
    asyncio.run(main())
