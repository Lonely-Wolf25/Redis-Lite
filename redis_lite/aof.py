"""Append-only file (AOF): every write command is appended as one JSON line.

On startup we replay the file to rebuild memory. A crash can leave a half-written
last line; we simply stop at the first line that does not parse.
"""
import json
import os
from typing import Iterable, Iterator, List


class AppendOnlyLog:
    def __init__(self, path: str, fsync: bool = False):
        self.path = path
        self.fsync = fsync  # True = survive power loss, but slower
        self._fh = None

    def load(self) -> Iterator[List]:
        if not os.path.exists(self.path):
            return
        with open(self.path, "r", encoding="utf-8") as fh:
            for line in fh:
                if not line.endswith("\n"):
                    return  # torn write at the end of the file
                try:
                    yield json.loads(line)
                except ValueError:
                    return  # corrupt tail: ignore the rest

    def _open(self):
        if self._fh is None:
            self._fh = open(self.path, "a", encoding="utf-8")
        return self._fh

    def append(self, command: List) -> None:
        fh = self._open()
        fh.write(json.dumps(command, separators=(",", ":")) + "\n")
        fh.flush()
        if self.fsync:
            os.fsync(fh.fileno())

    def rewrite(self, commands: Iterable[List]) -> None:
        """Compact the log: write a minimal set of commands, then atomically swap."""
        self.close()
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            for cmd in commands:
                fh.write(json.dumps(cmd, separators=(",", ":")) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.path)

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None
