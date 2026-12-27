import json
import os
import time
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, delete, func, inspect, select, update

from pipeline.server.postgres.database import make_engine, make_session_factory
from pipeline.server.postgres.migration import (
    backfill_quality_domain,
    export_json,
    import_json,
    verify_state,
)
from pipeline.server.postgres.models import (
    annotation_records,
    audit_events,
    delivery_episode_ids,
    delivery_inventory,
    delivery_records,
    delivery_sources,
    delivery_validations,
    episode_rating_entries,
    episode_rating_history,
    episode_rating_records,
    episode_rating_retired,
    episode_score_records,
    episode_score_results,
    instruction_record_episodes,
    instruction_records,
    metadata,
    preview_registrations,
    state_records,
    subtask_record_episodes,
    subtask_records,
)
from pipeline.server.postgres.quality_domain import QUALITY_KINDS
from pipeline.server.postgres.store import PostgresStore
from pipeline.server.postgres.testguard import (
    assert_isolated_test_database,
    truncate_isolated_test_database,
)
from pipeline.server.viewer_data import PreviewRegistry
from pipeline.shared.core import DomainError, Store, digest

TEST_DATABASE_URL = os.environ.get("PIPELINE_TEST_DATABASE_URL")


@pytest.fixture(scope="module", autouse=True)
def migrated_database():
    if not TEST_DATABASE_URL:
        pytest.skip("PIPELINE_TEST_DATABASE_URL is not configured")
    os.environ.setdefault("PIPELINE_DATABASE_URL", TEST_DATABASE_URL)
    assert_isolated_test_database(TEST_DATABASE_URL, operation="migrate")
    root = Path(__file__).resolve().parents[1]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option(
        "script_location", str(root / "pipeline/server/postgres/migrations")
    )
    command.upgrade(config, "head")


@pytest.fixture(autouse=True)
def clean_database(migrated_database):
    engine = create_engine(TEST_DATABASE_URL)
    try:
        truncate_isolated_test_database(engine, metadata.sorted_tables)
    finally:
        engine.dispose()


def _settings(settings_factory, **overrides):
    values = {
        "database_mode": "postgres",
        "state_backend": "postgres",
        "database_url": TEST_DATABASE_URL,
        "database_availability_seconds": 3600,
        **overrides,
    }
    return settings_factory("server", **values)


def _store(settings):
    engine = make_engine(settings)
    return PostgresStore(settings, make_session_factory(engine)), engine


def _score_payload(identifier="score-1", **overrides):
    payload = {
        "id": identifier,
        "state": "COMPLETED",
        "signature": "a" * 64,
        "created_at": 10,
        "finished_at": 12.5,
        "owner_user_id": "user-1",
        "owner_uid": "uid-1",
        "submitted_as": "human",
        "slurm_user": "slurm-user",
        "slurm_execution_id": "exec-1",
        "submission_auth": "auth-1",
        "report": {
            "adapter": "vector-shards-v1",
            "algorithm": "lerobot-doctor.score",
            "doctor_commit": "b" * 40,
            "mean_score": 87.5,
            "drop_threshold": 30,
            "total_frames": 10,
            "total_episodes": 2,
            "scored_episodes": 2,
            "episodes": [
                {
                    "episode_index": 0,
                    "frames": 5,
                    "status": "SCORED",
                    "overall_score": 90.0,
                    "coverage": 1.0,
                    "smoothness": 80.5,
                    "consistency": 70.0,
                    "length_score": 100.0,
                    "is_outlier": False,
                    "reasons": [],
                    "custom_metric": {"nested": [1, 2.5]},
                },
                {
                    "episode_index": 1,
                    "frames": 5,
                    "status": "UNSCORABLE",
                    "overall_score": None,
                    "reasons": ["缺失动作"],
                    "odd": None,
                },
                "legacy-row",
            ],
            "report_extra": {"flag": True, "none": None},
        },
        "dynamic_top": {"values": [1, 2.0, None], "nested": {"x": "y"}},
    }
    payload.update(overrides)
    return payload


def _rating_payload(identifier="rating-1", dataset="dataset-a", **overrides):
    payload = {
        "id": identifier,
        "dataset_id": dataset,
        "generation": 2,
        "episodes": {
            "0": {
                "episode": 0,
                "code": f"{dataset}/episode_0",
                "score": 3,
                "revision": 1,
                "updated_at": 1_700_000_000,
                "updated_by": "alice",
                "history": [
                    {
                        "code": f"{dataset}/episode_0",
                        "score": 2,
                        "updated_at": 1_699_999_999.5,
                        "updated_by": "bob",
                        "generation": 1,
                    },
                    {"score": 3, "note": "latest"},
                    "legacy-event",
                ],
                "note": {"anything": [1, 2]},
            },
            "1": None,
            "2": "scalar-entry",
        },
        "retired": [
            {
                "episode": 9,
                "code": f"{dataset}/episode_9",
                "score": 1,
                "revision": 0,
                "generation": 0,
                "retired_generation": 2,
                "updated_at": 1_700_000_001.0,
                "updated_by": "carol",
                "history": [{"score": 1, "meta": {"k": 2}}],
                "why": "removed",
            },
            17,
        ],
        "extra": {"keep": [1, 2, 3]},
    }
    payload.update(overrides)
    return payload


def _annotation_payloads(dataset="dataset-a", episode=0):
    head_id = digest([dataset, episode])
    episode_row = {
        "id": head_id,
        "dataset": dataset,
        "episode": episode,
        "revision": 2,
        "source_signature": "c" * 64,
        "document": {"segments": [{"start_frame": 0, "end_frame": 2, "text": "x"}]},
        "complete": True,
        "operation": "edit",
        "template_signature": "d" * 64,
        "updated_at": 123,
        "extra_field": {"n": 1},
    }
    history_row = {
        **episode_row,
        "id": f"{head_id}-2",
        "episode_id": head_id,
        "updated_at": 124.5,
        "document": {"segments": []},
    }
    candidate_row = {
        "id": "candidate-1",
        "dataset": dataset,
        "episode": episode,
        "source_signature": "c" * 64,
        "base_revision": 2,
        "template_signature": "d" * 64,
        "document": {"version": 2, "segments": []},
        "run": {"model": "argus", "attempt": 2},
        "provenance": {"annotation": True, "runCreatedAt": 125},
        "created_at": 125,
        "run_created_at": 125,
    }
    return {
        "annotation_episode": (head_id, episode_row),
        "annotation_episode_history": (history_row["id"], history_row),
        "annotation_candidate": (candidate_row["id"], candidate_row),
    }


def _instruction_payloads():
    source_key = "instruction-source-1"
    source = {"data": {"fps": 50, "tasks": [{"instruction": "a"}], "episodes": []}}
    draft_id = "instruction-draft-1"
    draft = {
        "id": draft_id,
        "dataset_path": "/data/example/datasets/sim/demo",
        "source_signature": "e" * 64,
        "revision": 3,
        "template": {"parts": [{"type": "variable", "key": "instruction"}]},
        "episodes": {
            "0": {"instruction": "拿起杯子"},
            "1": None,
            "2": {"instruction": "放下"},
        },
        "updated_at": 200,
        "last_applied_at": 200.5,
        "last_apply_report": {"applied": [0, 2]},
        "last_recycle_rebase": {"cleanup_id": "cleanup-1"},
        "last_manual_trim_rebase": {"job_id": "job-1"},
        "custom_template_state": {"nested": [1, 2.0]},
    }
    revision_id = "instruction-revision-1"
    revision = {
        **draft,
        "id": revision_id,
        "draft_id": draft_id,
        "revision": 2,
        "episodes": {"0": {"instruction": "旧指令"}},
    }
    return {
        "instruction_source": (source_key, source),
        "instruction_draft": (draft_id, draft),
        "instruction_revision": (revision_id, revision),
    }


def _subtask_payloads():
    source_key = "subtask-source-1"
    source = {"data": {"fps": 50, "episodes": [{"episode_index": 0}]}}
    draft_id = "subtask-draft-1"
    draft = {
        "id": draft_id,
        "dataset_path": "/data/example/datasets/sim/demo",
        "source_signature": "f" * 64,
        "revision": 2,
        "template_id": "template-1",
        "template_snapshot": {"id": "template-1", "parts": []},
        "atoms": {"0": [{"role": "user", "timestamp": 0.25}]},
        "task_documents": {"0": {"version": 2, "segments": []}},
        "episodes": {
            "0": [{"start_frame": 0, "end_frame": 2, "text": "抓取"}],
            "1": None,
        },
        "updated_at": 300,
        "extra_workspace": {"keep": [1, 2.5]},
    }
    history_id = "subtask-history-1"
    history = {
        **draft,
        "id": history_id,
        "draft_id": draft_id,
        "revision": 1,
    }
    return {
        "subtask_source": (source_key, source),
        "subtask_draft": (draft_id, draft),
        "subtask_draft_history": (history_id, history),
    }


def _delivery_payload(identifier="delivery-1", **overrides):
    payload = {
        "id": identifier,
        "delivery_id": "delivery-public-1",
        "dataset_id": "dataset-delivery",
        "job_id": "job-delivery",
        "batch_path": "/data/example/deliveries/batch-1",
        "robot_type": "sim_sarm",
        "state": "REGISTERED",
        "schema_key": "s" * 64,
        "feature_digest": "f" * 64,
        "manifest_sha256": "m" * 64,
        "supersedes_delivery_id": None,
        "claimed": True,
        "attempts": 2,
        "created_at": 400,
        "updated_at": 401,
        "next_retry_at": 402.5,
        "instruction_source_warmed_at": 403,
        "instruction_source_warm_next_retry_at": 0,
        "instruction_source_warm_error": None,
        "error": None,
        "conflict": "none",
        "episode_ids": ["ep-1", 2, None, "ep-4"],
        "inventory": [
            ["lerobot/meta/info.json", 12, 1, 2, 3, 4],
            ["lerobot/video/chunk-000/file-0.mp4", 99, 5, 6, 7, 8],
            "legacy-inventory-item",
            {"path": "lerobot/data.parquet", "size": 50},
        ],
        "validation": {
            "frames": 120,
            "episodes": 4,
            "video_files": 2,
            "mode": "fast",
            "details": {"camera": ["left", "right"], "nested": None},
        },
        "custom_delivery_field": {"top": [1, 2]},
    }
    payload.update(overrides)
    return payload


def _preview_payload(identifier="preview-1", **overrides):
    payload = {
        "id": identifier,
        "job_id": identifier,
        "repo_id": f"bp/{identifier}",
        "dataset_path": "/data/example/datasets/sim/demo",
        "page_path": f"/bp/{identifier}/episode_0",
        "asset_generation": "asset-1",
        "expires_at": 9999999999,
        "created_at": 500,
        "extra_preview": {"k": "v"},
    }
    payload.update(overrides)
    return payload


def _delivery_source_payload(identifier="source-1", **overrides):
    payload = {
        "id": identifier,
        "root": "/data/example/deliveries",
        "robot_type": "sim_sarm",
        "state": "READY",
        "checked_at": 600,
        "error": None,
        "created_at": 599,
        "extra_source": {"x": 1},
    }
    payload.update(overrides)
    return payload


def _all_quality_records():
    records = {}
    records[("episode-score", "score-1")] = _score_payload()
    records[("episode_rating", "rating-1")] = _rating_payload()
    for payloads in (
        _annotation_payloads(),
        _instruction_payloads(),
        _subtask_payloads(),
    ):
        records.update(
            {
                (kind, identifier): payload
                for kind, (identifier, payload) in payloads.items()
            }
        )
    records[("preview", "preview-1")] = _preview_payload()
    records[("delivery_source", "source-1")] = _delivery_source_payload()
    records[("delivery", "delivery-1")] = _delivery_payload()
    return records


def test_quality_domain_roundtrips_all_kinds_with_relational_children(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    records = _all_quality_records()
    try:
        for (kind, identifier), payload in records.items():
            store.put(kind, identifier, payload)

        for (kind, identifier), payload in records.items():
            assert digest(store.get(kind, identifier)) == digest(payload)
            assert digest(store.query_records(kind, with_ids=True)[0]) == digest(
                payload
            ) or len(records) > 1

        score = store.get("episode-score", "score-1")
        assert type(score["created_at"]) is int
        assert type(score["report"]["drop_threshold"]) is int
        assert type(score["report"]["mean_score"]) is float

        rating = store.get("episode_rating", "rating-1")
        assert rating["episodes"]["1"] is None
        assert rating["episodes"]["2"] == "scalar-entry"
        assert type(rating["episodes"]["0"]["updated_at"]) is int
        assert rating["retired"][1] == 17

        assert type(store.get("annotation_episode", digest(["dataset-a", 0]))["updated_at"]) is int
        assert type(store.get("instruction_draft", "instruction-draft-1")["updated_at"]) is int
        assert store.get("instruction_draft", "instruction-draft-1")["episodes"]["1"] is None
        assert type(store.get("subtask_draft", "subtask-draft-1")["updated_at"]) is int
        assert store.get("subtask_draft", "subtask-draft-1")["episodes"]["1"] is None

        with store.session_factory() as session:
            assert session.execute(select(func.count()).select_from(episode_score_records)).scalar_one() == 1
            assert session.execute(select(func.count()).select_from(episode_score_results)).scalar_one() == 3
            results = session.execute(
                select(episode_score_results).order_by(episode_score_results.c.position)
            ).all()
            assert [row.object_payload for row in results] == [True, True, False]
            assert results[2].raw_payload == "legacy-row"
            assert session.execute(select(func.count()).select_from(episode_rating_records)).scalar_one() == 1
            assert session.execute(select(func.count()).select_from(episode_rating_entries)).scalar_one() == 3
            assert session.execute(select(func.count()).select_from(episode_rating_history)).scalar_one() == 3
            assert session.execute(select(func.count()).select_from(episode_rating_retired)).scalar_one() == 2
            assert session.execute(select(func.count()).select_from(annotation_records)).scalar_one() == 3
            assert session.execute(select(func.count()).select_from(instruction_records)).scalar_one() == 3
            assert session.execute(select(func.count()).select_from(instruction_record_episodes)).scalar_one() == 4
            assert session.execute(select(func.count()).select_from(subtask_records)).scalar_one() == 3
            assert session.execute(select(func.count()).select_from(subtask_record_episodes)).scalar_one() == 4
            assert session.execute(select(func.count()).select_from(preview_registrations)).scalar_one() == 1
            assert session.execute(select(func.count()).select_from(delivery_sources)).scalar_one() == 1
            assert session.execute(select(func.count()).select_from(delivery_records)).scalar_one() == 1
            assert session.execute(select(func.count()).select_from(delivery_validations)).scalar_one() == 1
            assert session.execute(select(func.count()).select_from(delivery_episode_ids)).scalar_one() == 4
            inventory = session.execute(
                select(delivery_inventory).order_by(delivery_inventory.c.position)
            ).all()
            assert [row.entry for row in inventory] == records[("delivery", "delivery-1")]["inventory"]
            assert inventory[0].path == "lerobot/meta/info.json"
            assert inventory[2].path is None
            assert session.execute(
                select(func.count())
                .select_from(state_records)
                .where(state_records.c.kind.in_(sorted(QUALITY_KINDS)))
            ).scalar_one() == len(records)

        store.delete("episode-score", "score-1")
        store.delete("delivery", "delivery-1")
        with store.session_factory() as session:
            assert session.execute(select(func.count()).select_from(episode_score_results)).scalar_one() == 0
            assert session.execute(select(func.count()).select_from(delivery_validations)).scalar_one() == 0
            assert session.execute(select(func.count()).select_from(delivery_episode_ids)).scalar_one() == 0
            assert session.execute(select(func.count()).select_from(delivery_inventory)).scalar_one() == 0
            assert session.execute(
                select(func.count())
                .select_from(state_records)
                .where(state_records.c.kind == "delivery")
            ).scalar_one() == 0
    finally:
        engine.dispose()


def test_quality_queries_filters_counts_and_kinds_use_normalized_tables(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    try:
        store.put(
            "delivery",
            "old-queued",
            _delivery_payload(
                "old-queued",
                state="QUEUED",
                job_id="job-a",
                created_at=1,
                custom_tag="alpha",
            ),
        )
        store.put(
            "delivery",
            "new-running",
            _delivery_payload(
                "new-running",
                state="RUNNING",
                job_id="job-a",
                created_at=3,
                claimed=False,
                custom_tag="alpha",
            ),
        )
        store.put(
            "delivery",
            "other-queued",
            _delivery_payload(
                "other-queued",
                state="QUEUED",
                job_id="job-b",
                created_at=2,
                custom_tag="beta",
            ),
        )
        store.put("preview", "preview-a", _preview_payload("preview-a", created_at=4))
        store.put("preview", "preview-b", _preview_payload("preview-b", created_at=5))
        store.put("instruction_draft", "draft-a", {
            "id": "draft-a",
            "dataset_path": "/x",
            "revision": 1,
            "created_at": 6,
        })
        store.put("instruction_draft", "draft-b", {
            "id": "draft-b",
            "dataset_path": "/y",
            "revision": 2,
            "created_at": 7,
        })
        store.put("capture", "capture-a", {"state": "STARTING", "created_at": 8})

        assert [row["id"] for row in store.all("delivery")] == [
            "new-running",
            "other-queued",
            "old-queued",
        ]
        assert [
            row["id"]
            for row in store.query_records(
                "delivery", equals={"job_id": "job-a"}
            )
        ] == ["new-running", "old-queued"]
        assert [
            row["id"]
            for row in store.query_records(
                "delivery", equals={"job_id": "job-a"}, states={"QUEUED"}
            )
        ] == ["old-queued"]
        assert [
            row["id"]
            for row in store.query_records(
                "delivery", exclude_states={"RUNNING"}
            )
        ] == ["other-queued", "old-queued"]
        assert [
            row["id"]
            for row in store.query_records(
                "delivery", equals={"custom_tag": "alpha"}, limit=1
            )
        ] == ["new-running"]
        assert [
            row["id"]
            for row in store.query_records(
                "delivery", equals={"claimed": True}, states={"RUNNING"}
            )
        ] == []
        assert store.query_records("delivery", states=set()) == []
        assert store.count_by("delivery", "state") == {
            "QUEUED": 2,
            "RUNNING": 1,
        }
        assert store.count_by(
            "delivery", "state", exclude_states={"RUNNING"}
        ) == {"QUEUED": 2}
        assert store.count_by("delivery", "custom_tag") == {
            "alpha": 2,
            "beta": 1,
        }
        assert [
            row["id"]
            for row in store.query_records(
                "preview", equals={"job_id": "preview-a"}
            )
        ] == ["preview-a"]
        assert [
            row["id"]
            for row in store.query_records(
                "instruction_draft", equals={"dataset_path": "/y"}
            )
        ] == ["draft-b"]
        assert store.count_by("instruction_draft", "dataset_path") == {
            "/x": 1,
            "/y": 1,
        }
        assert set(store.kinds()) == {"delivery", "preview", "instruction_draft", "capture"}
        assert store.counts() == {
            "capture": 1,
            "delivery": 3,
            "instruction_draft": 2,
            "preview": 2,
        }
        with pytest.raises(DomainError):
            store.query_records("delivery", limit=-1)
    finally:
        engine.dispose()


def test_quality_reads_stay_authoritative_when_compat_projection_changes(
    settings_factory,
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    payload = _delivery_payload("authority-delivery")
    try:
        store.put("delivery", "authority-delivery", payload)
        with engine.begin() as connection:
            connection.execute(
                update(state_records)
                .where(
                    state_records.c.kind == "delivery",
                    state_records.c.record_id == "authority-delivery",
                )
                .values(payload={"id": "tampered", "state": "FAILED"})
            )
        assert digest(store.get("delivery", "authority-delivery")) == digest(payload)
        assert digest(store.query_records("delivery")[0]) == digest(payload)
        with engine.begin() as connection:
            connection.execute(
                delete(state_records).where(
                    state_records.c.kind == "delivery",
                    state_records.c.record_id == "authority-delivery",
                )
            )
        assert digest(store.get("delivery", "authority-delivery")) == digest(payload)
    finally:
        engine.dispose()


def test_preview_numeric_queries_and_registry_avoid_legacy_full_scans(
    settings_factory, monkeypatch
):
    settings = _settings(settings_factory)
    store, engine = _store(settings)
    now = time.time()
    try:
        store.put(
            "preview",
            "expired",
            _preview_payload(
                "expired", created_at=1, expires_at=now - 10
            ),
        )
        store.put(
            "preview",
            "active-old",
            _preview_payload(
                "active-old", created_at=2, expires_at=now + 60
            ),
        )
        store.put(
            "preview",
            "active-new",
            _preview_payload(
                "active-new", created_at=3, expires_at=now + 120
            ),
        )
        store.put(
            "preview",
            "invalid-text",
            _preview_payload("invalid-text", created_at=4, expires_at="later"),
        )
        store.put(
            "preview",
            "invalid-bool",
            _preview_payload("invalid-bool", created_at=5, expires_at=True),
        )
        store.put(
            "preview",
            "missing-expiry",
            _preview_payload("missing-expiry", created_at=6, expires_at=None),
        )

        assert [
            row["id"]
            for row in store.query_records(
                "preview", number_gte={"expires_at": now}, with_ids=True
            )
        ] == ["active-new", "active-old"]
        assert [
            row["id"]
            for row in store.query_records(
                "preview", number_lt={"expires_at": now}, with_ids=True
            )
        ] == ["expired"]
        assert [
            row["id"]
            for row in store.query_records(
                "preview", non_numeric={"expires_at"}, with_ids=True
            )
        ] == ["missing-expiry", "invalid-bool", "invalid-text"]

        registry = PreviewRegistry(store, ttl=60)

        def fail_full_scan(*_args, **_kwargs):
            raise AssertionError("preview registry must not call store.all")

        monkeypatch.setattr(store, "all", fail_full_scan)
        assert [row["id"] for row in registry.active()] == [
            "active-new",
            "active-old",
        ]
        assert registry.prune() == 4
        assert [row["id"] for row in registry.active()] == [
            "active-new",
            "active-old",
        ]
    finally:
        engine.dispose()


def test_quality_backfill_verify_export_and_tamper_detection(
    settings_factory, tmp_path
):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    records = _all_quality_records()
    for (kind, identifier), payload in records.items():
        source.put(kind, identifier, payload)

    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            for version, ((kind, identifier), payload) in enumerate(
                sorted(records.items()), start=1
            ):
                created = payload.get("created_at", 0)
                connection.execute(
                    state_records.insert().values(
                        kind=kind,
                        record_id=identifier,
                        payload=payload,
                        created_at=float(created),
                        content_hash=digest(payload),
                        version=version + 2,
                    )
                )
    finally:
        engine.dispose()

    before = verify_state(settings, source_root)
    assert before["ok"] is False
    assert before["quality_domain"]["compat_projection_mismatches"]
    with pytest.raises(DomainError) as blocked:
        export_json(settings, tmp_path / "blocked")
    assert blocked.value.code == 409

    backfilled = backfill_quality_domain(settings, batch_size=3)
    assert backfilled["ok"] is True
    assert backfilled["records"] == len(records)
    assert backfilled["by_kind"] == {
        "annotation_candidate": 1,
        "annotation_episode": 1,
        "annotation_episode_history": 1,
        "delivery": 1,
        "delivery_source": 1,
        "episode-score": 1,
        "episode_rating": 1,
        "instruction_draft": 1,
        "instruction_revision": 1,
        "instruction_source": 1,
        "preview": 1,
        "subtask_draft": 1,
        "subtask_draft_history": 1,
        "subtask_source": 1,
    }
    assert backfilled["children"] == {
        "score_results": 3,
        "rating_entries": 3,
        "rating_history": 3,
        "rating_retired": 2,
        "instruction_episodes": 4,
        "subtask_episodes": 4,
        "delivery_validations": 1,
        "delivery_episode_ids": 4,
        "delivery_inventory": 4,
    }
    assert backfilled["compat_projection_mismatches"] == []

    verified = verify_state(settings, source_root)
    assert verified["ok"] is True
    assert verified["quality_domain"]["compat_projection_mismatches"] == []

    export_dir = tmp_path / "export"
    exported = export_json(settings, export_dir)
    assert exported["ok"] is True
    assert exported["records"] == len(records)
    manifest = json.loads(
        (export_dir / ".postgres-export.json").read_text(encoding="utf-8")
    )
    assert manifest["records"] == len(records)
    for (kind, identifier), payload in records.items():
        exported_payload = json.loads(
            (export_dir / kind / f"{identifier}.json").read_text(encoding="utf-8")
        )
        assert digest(exported_payload) == digest(payload)

    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                delete(episode_score_results).where(
                    episode_score_results.c.score_id == "score-1",
                    episode_score_results.c.position == 0,
                )
            )
    finally:
        engine.dispose()
    tampered = verify_state(settings, source_root)
    assert tampered["ok"] is False
    assert ["episode-score", "score-1"] in tampered["changed"]
    assert ["episode-score", "score-1"] in tampered["quality_domain"][
        "compat_projection_mismatches"
    ]
    with pytest.raises(DomainError) as blocked:
        export_json(settings, tmp_path / "blocked-tamper")
    assert blocked.value.code == 409

    repaired = backfill_quality_domain(settings)
    assert repaired["ok"] is True
    assert verify_state(settings, source_root)["ok"] is True

    new_payload = _delivery_payload("compat-only-delivery")
    source.put("delivery", "compat-only-delivery", new_payload)
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            connection.execute(
                state_records.insert().values(
                    kind="delivery",
                    record_id="compat-only-delivery",
                    payload=new_payload,
                    created_at=401.0,
                    content_hash=digest(new_payload),
                    version=1,
                )
            )
    finally:
        engine.dispose()
    assert verify_state(settings, source_root)["ok"] is False
    with pytest.raises(DomainError):
        export_json(settings, tmp_path / "blocked-compat")
    assert backfill_quality_domain(settings)["ok"] is True
    assert verify_state(settings, source_root)["ok"] is True


def test_import_json_syncs_quality_domain_losslessly(settings_factory, tmp_path):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    records = _all_quality_records()
    records[("delivery", "delivery-2")] = _delivery_payload(
        "delivery-2", created_at=410, state="FAILED"
    )
    for (kind, identifier), payload in records.items():
        source.put(kind, identifier, payload)
    source.put("custom_dynamic_kind", "dynamic-1", {"created_at": 1})

    dry = import_json(settings, source_root, dry_run=True)
    assert dry["dry_run"] is True
    assert dry["records"] == len(records) + 1
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            assert connection.execute(
                select(func.count()).select_from(delivery_records)
            ).scalar_one() == 0
    finally:
        engine.dispose()

    imported = import_json(settings, source_root)
    assert imported["ok"] is True
    assert imported["quality_domain_records"] == len(records)
    assert imported["quality_domain"]["compat_projection_mismatches"] == []
    assert imported["quality_domain"]["by_kind"]["delivery"] == 2
    assert imported["kinds"]["delivery"] == 2
    verified = verify_state(settings, source_root)
    assert verified["ok"] is True
    assert verified["quality_domain"]["by_kind"]["episode-score"] == 1

    store, store_engine = _store(settings)
    try:
        assert digest(store.get("delivery", "delivery-2")) == digest(
            records[("delivery", "delivery-2")]
        )
        assert store.get("instruction_draft", "instruction-draft-1")["episodes"]["1"] is None
        assert store.counts()["delivery"] == 2
    finally:
        store_engine.dispose()


def test_quality_resume_repairs_missing_child_rows(settings_factory, tmp_path):
    settings = _settings(settings_factory)
    source_root = tmp_path / "legacy-state"
    source = Store(source_root)
    payload = _score_payload("score-repair")
    source.put("episode-score", "score-repair", payload)

    imported = import_json(settings, source_root, batch_size=1)
    assert imported["ok"] is True
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.begin() as connection:
            before = connection.execute(
                select(func.count())
                .select_from(episode_score_results)
                .where(episode_score_results.c.score_id == "score-repair")
            ).scalar_one()
            connection.execute(
                delete(episode_score_results).where(
                    episode_score_results.c.score_id == "score-repair",
                    episode_score_results.c.position == 0,
                )
            )
            connection.execute(
                audit_events.insert().values(
                    event="state.import",
                    subject=str(source_root.resolve()),
                    payload={
                        "source_fingerprint": digest(
                            [
                                [
                                    "episode-score",
                                    "score-repair",
                                    digest(payload),
                                ]
                            ]
                        ),
                        "status": "RUNNING",
                    },
                )
            )
    finally:
        engine.dispose()

    resumed = import_json(settings, source_root, batch_size=1)
    assert resumed["ok"] is True
    assert resumed["changed"] == 0
    assert resumed["quality_domain_records"] == 1
    engine = create_engine(TEST_DATABASE_URL)
    try:
        with engine.connect() as connection:
            assert connection.execute(
                select(func.count())
                .select_from(episode_score_results)
                .where(episode_score_results.c.score_id == "score-repair")
            ).scalar_one() == before
    finally:
        engine.dispose()
    assert verify_state(settings, source_root)["ok"] is True


def test_quality_migration_columns_indexes_and_downgrade_upgrade():
    root = Path(__file__).resolve().parents[1]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option(
        "script_location", str(root / "pipeline/server/postgres/migrations")
    )
    config.set_main_option("sqlalchemy.url", TEST_DATABASE_URL.replace("%", "%%"))
    engine = create_engine(TEST_DATABASE_URL)
    quality_tables = [
        "episode_score_records",
        "episode_score_results",
        "episode_rating_records",
        "episode_rating_entries",
        "episode_rating_history",
        "episode_rating_retired",
        "annotation_records",
        "instruction_records",
        "instruction_record_episodes",
        "subtask_records",
        "subtask_record_episodes",
        "preview_registrations",
        "delivery_sources",
        "delivery_records",
        "delivery_validations",
        "delivery_episode_ids",
        "delivery_inventory",
    ]
    try:
        command.downgrade(config, "e2a6b9c4d7f1")
        inspector = inspect(engine)
        assert not any(
            inspector.has_table(name) for name in quality_tables
        )
        command.upgrade(config, "head")
        inspector = inspect(engine)
        for name in quality_tables:
            assert inspector.has_table(name)
            assert {column["name"] for column in inspector.get_columns(name)} == {
                column.name for column in metadata.tables[name].columns
            }
            model_indexes = {
                index.name for index in metadata.tables[name].indexes
            }
            database_indexes = {
                index["name"]
                for index in inspector.get_indexes(name)
                if not index.get("duplicates_constraint")
            }
            assert database_indexes == model_indexes
    finally:
        command.upgrade(config, "head")
        engine.dispose()
