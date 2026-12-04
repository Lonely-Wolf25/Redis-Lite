"""Wire protocol.

Replies use Redis' RESP format, and requests can be either
  * inline text:   SET name "Ada Lovelace" EX 10\r\n   (easy to type into `nc`)
  * RESP arrays:   *3\r\n$3\r\nSET\r\n...              (what redis-cli / client libraries send)
so the real `redis-cli` can talk to this server.
"""
import asyncio
import shlex
from typing import List, Optional

from .db import CommandError, Simple

MAX_BULK = 1024 * 1024  # 1 MiB per argument
MAX_ARGS = 1024


class ProtocolError(Exception):
    pass


def encode(reply) -> bytes:
    if isinstance(reply, CommandError):
        return b"-ERR " + str(reply).encode() + b"\r\n"
    if isinstance(reply, Simple):
        return b"+" + str(reply).encode() + b"\r\n"
    if reply is None:
        return b"$-1\r\n"
    if isinstance(reply, int):
        return b":" + str(reply).encode() + b"\r\n"
    data = str(reply).encode()
    return b"$" + str(len(data)).encode() + b"\r\n" + data + b"\r\n"


async def read_command(reader: asyncio.StreamReader) -> Optional[List[str]]:
    """Return the next command as a list of strings, [] for a blank line, None on EOF."""
    try:
        line = await reader.readline()
    except ValueError:
        raise ProtocolError("request line too long")
    if not line:
        return None
    line = line.rstrip(b"\r\n")
    if not line:
        return []
    try:
        if line.startswith(b"*"):
            count = int(line[1:])
            if not 0 <= count <= MAX_ARGS:
                raise ProtocolError("invalid multibulk length")
            args = []
            for _ in range(count):
                header = await reader.readline()
                if not header.startswith(b"$"):
                    raise ProtocolError("expected '$'")
                length = int(header[1:])
                if not 0 <= length <= MAX_BULK:
                    raise ProtocolError("invalid bulk length")
                data = await reader.readexactly(length + 2)
                args.append(data[:-2].decode())
            return args
        return shlex.split(line.decode())
    except (ValueError, UnicodeDecodeError) as exc:
        raise ProtocolError(f"protocol error: {exc}")
