"""Command layer: turns ``["SET", "k", "v", "EX", "10"]`` into store operations + AOF entries.

This class does no I/O of its own except the AOF, so it is easy to unit-test.
Commands run synchronously (no ``await`` inside), which makes each one atomic
with respect to every other client: no locks needed.
"""
import time
from typing import Callable, List, Optional

from .aof import AppendOnlyLog
from .store import LRUStore


class Simple(str):
    """A 'simple string' reply such as OK or PONG."""


class CommandError(Exception):
    """A user-facing error (wrong args, unknown command...)."""


class Database:
    def __init__(self, capacity: int = 1024, aof_path: Optional[str] = None,
                 clock: Callable[[], float] = time.time, fsync: bool = False):
        self.clock = clock
        self.store = LRUStore(capacity, clock)
        self._aof: Optional[AppendOnlyLog] = None
        if aof_path:
            self._aof = AppendOnlyLog(aof_path, fsync=fsync)
            self._replay()
            self._aof.rewrite(self._snapshot())  # compact on startup

        # name -> (handler, min_args, max_args)  (args exclude the command name)
        self._commands = {
            "PING": (self._ping, 0, 1),
            "SET": (self._set, 2, 4),
            "GET": (self._get, 1, 1),
            "DEL": (self._del, 1, None),
            "EXISTS": (self._exists, 1, 1),
            "EXPIRE": (self._expire, 2, 2),
            "TTL": (self._ttl, 1, 1),
            "DBSIZE": (self._dbsize, 0, 0),
            "STATS": (self._stats, 0, 0),
        }

    # ---- persistence -----------------------------------------------------------
    def _replay(self) -> None:
        now = self.clock()
        for cmd in self._aof.load():
            try:
                op = cmd[0]
                if op == "SET":
                    _, key, value, expires_at = cmd
                    if expires_at is None or expires_at > now:
                        self.store.set(key, value, expires_at)
                    else:
                        self.store.delete(key)
                elif op == "DEL":
                    self.store.delete(cmd[1])
                elif op == "EXPIREAT":
                    _, key, expires_at = cmd
                    self.store.set_expiry(key, expires_at)
            except (ValueError, IndexError, TypeError):
                break  # malformed entry: stop replaying

    def _snapshot(self):
        """Smallest command list that recreates the current state (LRU -> MRU order)."""
        now = self.clock()
        for key, value, expires_at in self.store.items_lru_first():
            if expires_at is None or expires_at > now:
                yield ["SET", key, value, expires_at]

    def _log(self, *cmd) -> None:
        if self._aof:
            self._aof.append(list(cmd))

    def close(self) -> None:
        """Close the log file as-is (what a crash would leave behind)."""
        if self._aof:
            self._aof.close()

    def shutdown(self) -> None:
        """Clean shutdown: compact the log in LRU order, so recency survives a restart.

        Reads (GET) are never written to the log, so after a *crash* the recency order
        is only approximate (write order). Data is never lost either way.
        """
        if self._aof:
            self._aof.rewrite(self._snapshot())
            self._aof.close()

    # ---- dispatcher -------------------------------------------------------------
    def execute(self, args: List[str]):
        if not args:
            raise CommandError("empty command")
        name = args[0].upper()
        entry = self._commands.get(name)
        if entry is None:
            raise CommandError(f"unknown command '{args[0]}'")
        handler, lo, hi = entry
        n = len(args) - 1
        if n < lo or (hi is not None and n > hi):
            raise CommandError(f"wrong number of arguments for '{name}'")
        return handler(*args[1:])

    # ---- commands -----------------------------------------------------------------
    @staticmethod
    def _parse_seconds(text: str) -> int:
        try:
            seconds = int(text)
        except ValueError:
            raise CommandError("value is not an integer or out of range")
        if seconds <= 0:
            raise CommandError("invalid expire time")
        return seconds

    def _ping(self, message: Optional[str] = None):
        return message if message is not None else Simple("PONG")

    def _set(self, key, value, *options):
        expires_at = None
        if options:
            if len(options) != 2 or options[0].upper() != "EX":
                raise CommandError("syntax error")
            expires_at = self.clock() + self._parse_seconds(options[1])
        self.store.set(key, value, expires_at)
        self._log("SET", key, value, expires_at)
        return Simple("OK")

    def _get(self, key):
        return self.store.get(key)

    def _del(self, *keys):
        count = 0
        for key in keys:
            if self.store.delete(key):
                count += 1
                self._log("DEL", key)
        return count

    def _exists(self, key):
        return 1 if self.store.exists(key) else 0

    def _expire(self, key, seconds):
        expires_at = self.clock() + self._parse_seconds(seconds)
        if not self.store.set_expiry(key, expires_at):
            return 0
        self._log("EXPIREAT", key, expires_at)
        return 1

    def _ttl(self, key):
        return self.store.ttl(key)

    def _dbsize(self):
        return len(self.store)

    def _stats(self):
        s = self.store
        return f"keys:{len(s)} capacity:{s.capacity} evictions:{s.evictions} expired:{s.expired}"
