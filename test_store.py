import pytest

from conftest import FakeClock
from redis_lite import LRUStore


def test_set_get_overwrite_delete():
    s = LRUStore(10)
    assert s.get("a") is None
    s.set("a", "1")
    assert s.get("a") == "1"
    s.set("a", "2")
    assert s.get("a") == "2" and len(s) == 1
    assert s.delete("a") is True
    assert s.delete("a") is False
    assert s.get("a") is None


def test_evicts_least_recently_used():
    s = LRUStore(3)
    for k in "abc":
        s.set(k, k)
    s.get("a")            # a is now most recent; b is the oldest
    s.set("d", "d")       # over capacity -> evict b
    assert s.get("b") is None
    assert [s.get(k) for k in "acd"] == ["a", "c", "d"]
    assert s.evictions == 1


def test_overwrite_counts_as_use():
    s = LRUStore(2)
    s.set("a", "1")
    s.set("b", "2")
    s.set("a", "1b")      # refresh a
    s.set("c", "3")       # evicts b
    assert s.get("b") is None and s.get("a") == "1b"


def test_recency_order():
    s = LRUStore(5)
    for k in "abc":
        s.set(k, k)
    s.get("a")
    assert list(s.keys_mru_first()) == ["a", "c", "b"]
    assert [k for k, _, _ in s.items_lru_first()] == ["b", "c", "a"]


def test_capacity_one():
    s = LRUStore(1)
    s.set("a", "1")
    s.set("b", "2")
    assert s.get("a") is None and s.get("b") == "2"


def test_bad_capacity():
    with pytest.raises(ValueError):
        LRUStore(0)


def test_lazy_expiry():
    clock = FakeClock()
    s = LRUStore(10, clock)
    s.set("k", "v", expires_at=clock() + 5)
    assert s.get("k") == "v"
    clock.advance(4.9)
    assert s.get("k") == "v"
    clock.advance(0.2)
    assert s.get("k") is None
    assert len(s) == 0 and s.expired == 1


def test_active_expiry_removes_untouched_keys():
    clock = FakeClock()
    s = LRUStore(10, clock)
    s.set("a", "1", clock() + 1)
    s.set("b", "2", clock() + 2)
    s.set("c", "3")                      # no expiry
    assert s.purge_expired() == 0
    clock.advance(1.5)
    assert s.purge_expired() == 1 and len(s) == 2
    clock.advance(5)
    assert s.purge_expired() == 1 and len(s) == 1
    assert s.get("c") == "3"


def test_stale_heap_entries_do_not_delete_updated_keys():
    clock = FakeClock()
    s = LRUStore(10, clock)
    s.set("k", "v", clock() + 1)
    s.set("k", "v2")                     # overwritten, expiry cleared
    clock.advance(10)
    assert s.purge_expired() == 0
    assert s.get("k") == "v2"


def test_extending_expiry():
    clock = FakeClock()
    s = LRUStore(10, clock)
    s.set("k", "v", clock() + 1)
    s.set_expiry("k", clock() + 100)
    clock.advance(10)
    assert s.purge_expired() == 0 and s.get("k") == "v"


def test_ttl_values():
    clock = FakeClock()
    s = LRUStore(10, clock)
    assert s.ttl("missing") == -2
    s.set("a", "1")
    assert s.ttl("a") == -1
    s.set("b", "2", clock() + 10)
    assert s.ttl("b") == 10
    clock.advance(3.5)
    assert s.ttl("b") == 7


def test_expired_key_is_not_evicted_instead_of_live_one():
    clock = FakeClock()
    s = LRUStore(2, clock)
    s.set("a", "1", clock() + 1)
    s.set("b", "2")
    clock.advance(2)
    s.set("a", "again")                  # revives a as a fresh key
    s.set("c", "3")                      # evicts LRU = b
    assert s.get("a") == "again" and s.get("c") == "3" and s.get("b") is None


def test_heap_compaction_keeps_things_correct():
    clock = FakeClock()
    s = LRUStore(10, clock)
    for i in range(1000):
        s.set("k", str(i), clock() + 100 + i)   # leaves many stale heap entries
    assert len(s._heap) < 1000
    clock.advance(10_000)
    assert s.purge_expired() == 1
