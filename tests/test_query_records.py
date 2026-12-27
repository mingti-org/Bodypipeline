import pytest

from pipeline.shared.core import DomainError, Store


def test_file_store_query_records_matches_all_ordering_and_filters(tmp_path):
    store = Store(tmp_path / "state")
    store.put(
        "check",
        "old-queued",
        {"state": "QUEUED", "job_id": "job-a", "created_at": 1},
    )
    store.put(
        "check",
        "new-running",
        {"state": "RUNNING", "job_id": "job-a", "created_at": 3},
    )
    store.put(
        "check",
        "other-queued",
        {"state": "QUEUED", "job_id": "job-b", "created_at": 2},
    )
    rows = store.query_records("check", equals={"job_id": "job-a"})
    assert [row["state"] for row in rows] == ["RUNNING", "QUEUED"]
    active = store.query_records(
        "check", equals={"job_id": "job-a"}, states={"QUEUED"}, limit=1
    )
    assert [row["state"] for row in active] == ["QUEUED"]
    unfinished = store.query_records(
        "check", exclude_states={"RUNNING"}
    )
    assert [row["state"] for row in unfinished] == ["QUEUED", "QUEUED"]
    assert store.query_records("check", states=set()) == []
    assert store.count_by("check", "state") == {"RUNNING": 1, "QUEUED": 2}
    assert store.count_by(
        "check", "state", equals={"job_id": "job-a"}
    ) == {"RUNNING": 1, "QUEUED": 1}
    with pytest.raises(DomainError):
        store.query_records("check", limit=-1)


def test_file_store_query_records_time_window_uses_activity_timestamp(tmp_path):
    store = Store(tmp_path / "state")
    store.put(
        "analysis",
        "finished-recent",
        {"created_at": 100, "finished_at": 500, "state": "COMPLETED"},
    )
    store.put(
        "analysis",
        "open-recent",
        {"created_at": 400, "state": "RUNNING"},
    )
    store.put(
        "analysis",
        "old-finished-zero",
        {"created_at": 100, "finished_at": 0, "state": "QUEUED"},
    )
    recent = store.query_records("analysis", since=300)
    assert [row["state"] for row in recent] == ["RUNNING", "COMPLETED"]
    assert [row["state"] for row in store.query_records("analysis", since=500)] == [
        "COMPLETED"
    ]
    assert store.query_records("analysis", since=501) == []
    for invalid in (float("nan"), float("inf"), "300", True):
        with pytest.raises(DomainError):
            store.query_records("analysis", since=invalid)


def test_file_store_query_records_number_filters_and_invalid_values(tmp_path):
    store = Store(tmp_path / "state")
    store.put("preview", "low", {"id": "low", "created_at": 1, "expires_at": 100})
    store.put("preview", "high", {"id": "high", "created_at": 3, "expires_at": 200})
    store.put(
        "preview", "text", {"id": "text", "created_at": 4, "expires_at": "300"}
    )
    store.put("preview", "bool", {"id": "bool", "created_at": 5, "expires_at": True})
    store.put("preview", "missing", {"id": "missing", "created_at": 6})

    assert [
        row["id"]
        for row in store.query_records(
            "preview", number_gte={"expires_at": 150}
        )
    ] == ["high"]
    assert [
        row["id"]
        for row in store.query_records(
            "preview", number_lt={"expires_at": 150}
        )
    ] == ["low"]
    assert [
        row["id"]
        for row in store.query_records(
            "preview", non_numeric={"expires_at"}
        )
    ] == ["missing", "bool", "text"]
    assert store.query_records(
        "preview",
        number_gte={"expires_at": 0},
        non_numeric={"expires_at"},
    ) == []
    assert [
        row["id"]
        for row in store.query_records(
            "preview", number_gte={"expires_at": 0}, limit=1
        )
    ] == ["high"]
    for kwargs in (
        {"number_gte": {"expires_at": float("nan")}},
        {"number_lt": {"expires_at": True}},
        {"number_gte": {"": 1}},
        {"number_lt": "invalid"},
        {"non_numeric": "expires_at"},
        {"non_numeric": [""]},
    ):
        with pytest.raises(DomainError):
            store.query_records("preview", **kwargs)
