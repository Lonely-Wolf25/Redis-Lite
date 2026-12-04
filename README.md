# Redis-Lite

A small in-memory key-value store written in Python (`asyncio`, standard library only).

- **O(1) LRU eviction** — hash map + doubly linked list with sentinel nodes
- **TTL expiry** — lazy deletion on access *plus* a background sweeper backed by a min-heap
- **Crash recovery** — append-only log (AOF), replayed on startup, compacted on startup/shutdown, tolerant of a half-written last line
- **TCP server** — handles many concurrent clients; speaks the Redis wire protocol (RESP), so the real `redis-cli` works too

## Run it

```bash
python -m redis_lite --port 6380 --capacity 10000 --aof data.aof
```

Talk to it with `nc localhost 6380` (or `redis-cli -p 6380` if you have it installed):

```
SET name "Ada Lovelace"
GET name
SET session abc EX 60      # expires in 60 s
TTL session
EXPIRE name 30
DEL name
EXISTS name
DBSIZE
STATS
QUIT
```

| Command | Reply |
|---|---|
| `SET key value [EX seconds]` | `OK` |
| `GET key` | value, or nil |
| `DEL key [key ...]` | number of keys deleted |
| `EXISTS key` | 1 / 0 |
| `EXPIRE key seconds` | 1 if set, 0 if key missing |
| `TTL key` | seconds left, `-1` no expiry, `-2` no such key |
| `DBSIZE`, `STATS`, `PING [msg]`, `QUIT` | |

## Tests and benchmark

```bash
pip install -r requirements-dev.txt
pytest -v                       # 39 tests
python benchmark.py             # 50 clients x 2000 requests
python benchmark.py --pipeline 20 --aof
```

## Layout

```
redis_lite/
  store.py     LRUStore: dict + linked list + expiry heap (the data-structure core)
  aof.py       AppendOnlyLog: JSON-lines log, replay, atomic compaction
  db.py        Database: command parsing/validation, writes to the log
  protocol.py  RESP encoding + inline/array request parsing
  server.py    asyncio server, per-client handler, background sweeper
tests/         store, command/AOF, and real-socket server tests
benchmark.py   load generator
```

## Design decisions (good interview material)

**Why O(1) LRU needs two structures.** The dict finds a node in O(1); the linked list moves it to the front or evicts the tail in O(1). A dict alone can't order by recency; a list alone can't find a key quickly. Sentinel head/tail nodes remove every "is this the first/last node?" special case.

**Why TTL needs both lazy and active expiry.** Lazy-only: a key nobody reads is never deleted, so memory leaks. Active-only: between sweeps a client could read a dead key. Together: reads are always correct and memory is reclaimed. The sweeper uses a min-heap, so each pass costs O(k log n) for the k keys that actually expired instead of scanning everything. Heap entries can go stale (key overwritten or deleted), so on pop we check the key still carries that exact expiry time.

**Why no locks.** asyncio is single-threaded and `Database.execute` never `await`s, so each command runs to completion before another starts. Commands are atomic by construction. The trade-off: one slow command blocks everyone (same as real Redis), and you only use one core.

**Persistence.** Each write appends one JSON line. Expiry times are stored as *absolute* timestamps, so a key with 10 s left does not get a fresh 10 s after a restart, and keys that expired while the server was down are dropped on replay. A crash can tear the last line, so replay stops at the first unparsable line. On startup the log is rewritten to a minimal form (write temp file → `fsync` → atomic `os.replace`).

**Known limits (say these before the interviewer does).**
- Reads aren't logged, so after a hard crash LRU order is approximate (data is never lost). A clean shutdown rewrites the log in LRU order.
- `--fsync` trades throughput for durability; default flushes to the OS only.
- Values are strings; no lists/hashes/pub-sub. Single process, single core.
- The Python GIL and a Python client mean benchmark numbers are far below real Redis; the point is correctness and design.

## Ideas to extend it (pick one and make it yours)
- `INCR`, `MGET`/`MSET`, `KEYS pattern`, `PERSIST`
- Snapshot (RDB-style) persistence in addition to the AOF
- A tiny client library with a connection pool
- Replace the JSON log with a binary format and measure the difference
- Memory-based eviction instead of key-count based
