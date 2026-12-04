import json

import pytest

from conftest import FakeClock
from redis_lite import CommandError, Database, Simple


def run(db, line):
    return db.execute(line.split())


def test_basic_commands():
    db = Database()
    assert run(db, "PING") == "PONG" and isinstance(run(db, "ping"), Simple)
    assert run(db, "PING hello") == "hello"
    assert run(db, "SET a 1") == "OK"
    assert run(db, "GET a") == "1"
    assert run(db, "EXISTS a") == 1
    assert run(db, "DBSIZE") == 1
    assert run(db, "DEL a b") == 1
    assert run(db, "GET a") is None
    assert run(db, "EXISTS a") == 0


def test_set_ex_and_ttl_and_expire():
    clock = FakeClock()
    db = Database(clock=clock)
    run(db, "SET k v EX 10")
    assert run(db, "TTL k") == 10
    clock.advance(11)
    assert run(db, "GET k") is None
    assert run(db, "TTL k") == -2
    run(db, "SET p v")
    assert run(db, "TTL p") == -1
    assert run(db, "EXPIRE p 5") == 1
    assert run(db, "TTL p") == 5
    assert run(db, "EXPIRE nope 5") == 0


@pytest.mark.parametrize("line", [
    "", "NOPE", "GET", "GET a b", "SET a", "SET a 1 EX", "SET a 1 PX 5",
    "SET a 1 EX abc", "SET a 1 EX 0", "SET a 1 EX -3", "EXPIRE a x",
])
def test_errors(line):
    db = Database()
    with pytest.raises(CommandError):
        run(db, line)


def test_lru_through_commands():
    db = Database(capacity=2)
    run(db, "SET a 1")
    run(db, "SET b 2")
    run(db, "GET a")
    run(db, "SET c 3")
    assert run(db, "GET b") is None
    assert "evictions:1" in run(db, "STATS")


def test_aof_restores_state(tmp_path):
    path = str(tmp_path / "a.aof")
    clock = FakeClock()
    db = Database(aof_path=path, clock=clock)
    run(db, "SET a 1")
    run(db, "SET b 2")
    run(db, "SET c 3 EX 100")
    run(db, "DEL b")
    run(db, "SET d 4")
    run(db, "EXPIRE d 50")
    db.close()                                    # "crash"

    db2 = Database(aof_path=path, clock=clock)
    assert run(db2, "GET a") == "1"
    assert run(db2, "GET b") is None
    assert run(db2, "TTL c") == 100
    assert run(db2, "TTL d") == 50
    assert run(db2, "DBSIZE") == 3


def test_aof_drops_keys_that_expired_while_down(tmp_path):
    path = str(tmp_path / "a.aof")
    clock = FakeClock()
    db = Database(aof_path=path, clock=clock)
    run(db, "SET short v EX 5")
    run(db, "SET long v EX 500")
    db.close()
    clock.advance(60)
    db2 = Database(aof_path=path, clock=clock)
    assert run(db2, "GET short") is None
    assert run(db2, "GET long") == "v"


def test_aof_survives_torn_last_write(tmp_path):
    path = tmp_path / "a.aof"
    db = Database(aof_path=str(path))
    run(db, "SET a 1")
    run(db, "SET b 2")
    db.close()
    with open(path, "a") as fh:
        fh.write('["SET","c","3"')                # crash mid-write: no closing, no newline
    db2 = Database(aof_path=str(path))
    assert run(db2, "GET a") == "1" and run(db2, "GET b") == "2"
    assert run(db2, "GET c") is None


def test_aof_is_compacted_on_startup(tmp_path):
    path = tmp_path / "a.aof"
    db = Database(aof_path=str(path))
    for i in range(100):
        run(db, f"SET k {i}")
    db.close()
    assert len(path.read_text().splitlines()) == 100
    db2 = Database(aof_path=str(path))
    db2.close()
    lines = path.read_text().splitlines()
    assert len(lines) == 1 and json.loads(lines[0])[:3] == ["SET", "k", "99"]


def test_aof_preserves_recency_order(tmp_path):
    path = str(tmp_path / "a.aof")
    db = Database(capacity=3, aof_path=path)
    for k in "abc":
        run(db, f"SET {k} 1")
    run(db, "GET a")                              # order (old->new): b c a
    db.shutdown()                                 # clean shutdown keeps recency
    db2 = Database(capacity=3, aof_path=path)
    run(db2, "SET d 1")                           # should evict b
    assert run(db2, "GET b") is None and run(db2, "GET a") == "1"


def test_values_with_spaces_and_unicode_roundtrip(tmp_path):
    path = str(tmp_path / "a.aof")
    db = Database(aof_path=path)
    db.execute(["SET", "name", "Ada Lovelace — ∑"])
    db.close()
    assert Database(aof_path=path).execute(["GET", "name"]) == "Ada Lovelace — ∑"
