from datetime import UTC, datetime, timedelta

from openaq_mcp.cache import ResponseCache


def test_cache_reuses_a_response(tmp_path) -> None:
    cache = ResponseCache(tmp_path / "cache.sqlite3")
    calls = 0

    def load() -> dict[str, object]:
        nonlocal calls
        calls += 1
        return {"results": [{"id": 1}]}

    first, first_hit = cache.get_or_set("key", timedelta(hours=1), load)
    second, second_hit = cache.get_or_set("key", timedelta(hours=1), load)

    assert first == second
    assert not first_hit
    assert second_hit
    assert calls == 1


def test_expired_response_is_removed(tmp_path) -> None:
    cache = ResponseCache(tmp_path / "cache.sqlite3")
    created = datetime(2026, 1, 1, tzinfo=UTC)
    cache.put("key", {"value": 1}, timedelta(minutes=5), now=created)
    assert cache.get("key", now=created + timedelta(minutes=6)) is None


def test_prune_expired_deletes_only_stale_entries(tmp_path) -> None:
    cache = ResponseCache(tmp_path / "cache.sqlite3")
    created = datetime(2026, 1, 1, tzinfo=UTC)
    cache.put("old", {"value": 1}, timedelta(minutes=5), now=created)
    cache.put("fresh", {"value": 2}, timedelta(hours=1), now=created)
    removed = cache.prune_expired(now=created + timedelta(minutes=10))
    assert removed == 1
    assert cache.get("old", now=created + timedelta(minutes=10)) is None
    assert cache.get("fresh", now=created + timedelta(minutes=10)) == {"value": 2}
