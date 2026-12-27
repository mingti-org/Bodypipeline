"""Tests for OpenAI-compatible 2x multi-camera AI video review manager."""

from __future__ import annotations

import json
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from pipeline.server import ai_video_review as avr


def test_select_video_cameras_prioritizes_head_left_right():
    info = {
        "features": {
            "observation.state": {"dtype": "float32"},
            "observation.images.right_wrist": {"dtype": "video"},
            "observation.images.aux_cam": {"dtype": "video"},
            "observation.images.head": {"dtype": "video"},
            "observation.images.left_wrist": {"dtype": "video"},
        }
    }
    cams = avr._select_video_cameras(info, max_cams=3)
    assert cams == [
        "observation.images.head",
        "observation.images.left_wrist",
        "observation.images.right_wrist",
    ]


def test_parse_json_response_handles_fences_and_clamps():
    raw = """```json
    {
      "overall_score": 108,
      "verdict": "pass",
      "scores": {"task_completion": 5},
      "key_observations": ["00:05 clean grasp"],
      "summary": "great demo"
    }
    ```"""
    parsed = avr._parse_json_response(raw)
    assert parsed["overall_score"] == 100
    assert parsed["verdict"] == "PASS"
    assert parsed["key_observations"] == ["00:05 clean grasp"]
    assert parsed["summary"] == "great demo"


def test_ai_review_manager_runs_mocked_batch_and_sorts_lowest_first(tmp_path: Path, monkeypatch):
    # Create minimal LeRobot v3.0 dataset metadata
    ds = tmp_path / "ds"
    (ds / "meta" / "episodes" / "chunk-000").mkdir(parents=True)
    info = {
        "fps": 30,
        "total_episodes": 4,
        "features": {"observation.images.head": {"dtype": "video"}},
    }
    (ds / "meta" / "info.json").write_text(json.dumps(info), encoding="utf-8")
    ep_table = pa.table(
        {
            "episode_index": [0, 1, 2, 3],
            "length": [300, 300, 300, 300],
            "videos/observation.images.head/chunk_index": [0, 0, 0, 0],
            "videos/observation.images.head/file_index": [0, 0, 0, 0],
            "videos/observation.images.head/from_timestamp": [0.0, 10.0, 20.0, 30.0],
        }
    )
    pq.write_table(ep_table, ds / "meta" / "episodes" / "chunk-000" / "file-000.parquet")

    # Mock ffmpeg & clip builder so test doesn't need real MP4s
    monkeypatch.setattr(avr, "_find_ffmpeg", lambda: "/usr/bin/true")

    def fake_build_clip(*, out_path: Path, **_kwargs):
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(b"fake-mp4")
        return out_path, 10.0

    monkeypatch.setattr(avr, "build_composite_clip", fake_build_clip)

    score_map = {0: 88, 2: 55, 3: 72}

    def fake_reviewer(*, episode_index: int, **_kwargs):
        sc = score_map[episode_index]
        verdict = "PASS" if sc >= 80 else ("REJECT" if sc < 60 else "REVIEW")
        return (
            {
                "overall_score": sc,
                "verdict": verdict,
                "scores": {"task_completion": 5},
                "key_observations": [f"ep {episode_index} obs"],
                "summary": f"summary {episode_index}",
            },
            {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120},
        )

    mgr = avr.AiVideoReviewManager(tmp_path / "work", reviewer_fn=fake_reviewer)
    try:
        # Exclude episode 1 -> should review episodes 0, 2, 3
        job = mgr.start_job(
            dataset_id="demo-ds",
            dataset_root=ds,
            excluded_episodes=[1],
            prompt="检查是否成功",
            base_url="https://example.invalid/v1",
            api_key="sk-secret-do-not-leak",
            model="gemini-4-neon-medium",
            speed_factor=2.0,
            concurrency=2,
        )
        job_id = job["job_id"]
        assert "sk-secret-do-not-leak" not in json.dumps(job)

        deadline = time.time() + 5.0
        state = None
        while time.time() < deadline:
            state = mgr.get_job("demo-ds", job_id)
            if state and state["state"] == "COMPLETED":
                break
            time.sleep(0.05)

        assert state is not None
        assert state["state"] == "COMPLETED"
        assert state["completed"] == 3
        assert state["total"] == 3
        assert state["total_tokens"] == 360
        assert state["counts"] == {"pass": 1, "review": 1, "reject": 1}
        # Sorted lowest score first for human review: ep 2 (55), ep 3 (72), ep 0 (88)
        assert [r["episode_index"] for r in state["results"]] == [2, 3, 0]
        assert "sk-secret-do-not-leak" not in json.dumps(state)
    finally:
        mgr.close()


def test_public_config_never_exposes_api_key(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("BODYPIPELINE_VLM_API_KEY", "sk-super-secret")
    monkeypatch.setenv("BODYPIPELINE_VLM_BASE_URL", "https://proxy.example/v1")
    mgr = avr.AiVideoReviewManager(tmp_path)
    cfg = mgr.public_config()
    assert cfg["has_env_api_key"] is True
    assert cfg["default_base_url"] == "https://proxy.example/v1"
    assert "sk-super-secret" not in json.dumps(cfg)


def test_call_agy_video_review_subscription_and_gemini_isolated_home(tmp_path: Path, monkeypatch):
    video = tmp_path / "ep_00001.mp4"
    video.write_bytes(b"fake-mp4")
    captured = {}

    class FakeProc:
        returncode = 0
        stderr = ""
        stdout = json.dumps(
            {
                "status": "SUCCESS",
                "structured_output": {
                    "scores": {
                        "grasp_cleanliness": 26,
                        "insertion_smoothness": 25,
                        "bimanual_coordination": 22,
                        "pacing_and_hygiene": 13,
                    },
                    "redlines": {
                        "video_corrupted": False,
                        "mid_task_human_intervention": False,
                        "task_failed": False,
                    },
                    "key_observations": ["00:02 一次抓稳", "视频完整无黑帧"],
                    "summary": "高质量轨迹",
                },
                "usage": {"input_tokens": 1000, "output_tokens": 80, "total_tokens": 1080},
            }
        )

    def fake_run(cmd, *, cwd, env, capture_output, text, timeout):
        captured["cmd"] = cmd
        captured["cwd"] = cwd
        captured["home"] = env.get("HOME")
        captured["gemini_key"] = env.get("GEMINI_API_KEY")
        captured["gemini_base"] = env.get("GOOGLE_GEMINI_BASE_URL")
        gw_file = Path(env["HOME"]) / ".gemini" / "config" / "config.json"
        settings_file = Path(env["HOME"]) / ".gemini" / "antigravity-cli" / "settings.json"
        captured["gateway_json"] = json.loads(gw_file.read_text(encoding="utf-8")) if gw_file.is_file() else None
        captured["settings_json"] = json.loads(settings_file.read_text(encoding="utf-8")) if settings_file.is_file() else None
        return FakeProc()

    monkeypatch.setattr(avr.subprocess, "run", fake_run)

    # 1) Subscription mode (no GEMINI_API_KEY passed)
    parsed, usage = avr.call_agy_video_review(
        video_path=video,
        episode_index=1,
        duration_s=12.3,
        speed_factor=2.0,
        cameras=["observation.images.head"],
        prompt="检查视频完整性",
        provider="agy",
        agy_bin="/usr/bin/agy",
        model="gemini-4-neon-medium",
    )
    assert parsed["overall_score"] == 86
    assert parsed["verdict"] == "PASS"
    assert usage["total_tokens"] == 1080
    assert "--model" in captured["cmd"]
    assert "--dangerously-skip-permissions" not in captured["cmd"]
    assert "gemini-4-neon-medium" in captured["cmd"]
    assert captured["gemini_key"] is None

    # 2) AGY + custom Gemini gateway (e.g. micuapi.ai -> isolated config.json)
    parsed2, _ = avr.call_agy_video_review(
        video_path=video,
        episode_index=1,
        duration_s=12.3,
        speed_factor=2.0,
        cameras=["observation.images.head"],
        prompt="检查视频完整性",
        provider="agy_gemini",
        agy_bin="/usr/bin/agy",
        api_key="sk-gateway-secret",
        base_url="https://gateway.example.invalid",
        model="gemini-4-neon-medium",
    )
    assert parsed2["overall_score"] == 86
    assert captured["gateway_json"]["gateway"] == {
        "enabled": True,
        "url": "https://gateway.example.invalid",
        "apiKey": "sk-gateway-secret",
        "wireProtocol": "genai",
    }
    assert captured["gemini_key"] is None
    assert not Path(captured["home"]).exists()

    # 3) AGY + official Google AI Studio direct key (no base_url -> settings.json)
    parsed3, _ = avr.call_agy_video_review(
        video_path=video,
        episode_index=1,
        duration_s=12.3,
        speed_factor=2.0,
        cameras=["observation.images.head"],
        prompt="检查视频完整性",
        provider="agy_gemini",
        agy_bin="/usr/bin/agy",
        api_key="AIza-test-secret",
        base_url="",
    )
    assert parsed3["overall_score"] == 86
    assert captured["gemini_key"] == "AIza-test-secret"
    assert captured["settings_json"] == {"modelProvider": "gemini"}
    assert not Path(captured["home"]).exists()


def test_public_config_detects_agy_default_and_hides_gemini_key(monkeypatch, tmp_path: Path):
    monkeypatch.setattr(avr, "_find_agy", lambda: "/home/example/.local/bin/agy")
    monkeypatch.setenv("BODYPIPELINE_GEMINI_API_KEY", "AIza-super-secret")
    monkeypatch.delenv("BODYPIPELINE_VLM_PROVIDER", raising=False)
    mgr = avr.AiVideoReviewManager(tmp_path)
    cfg = mgr.public_config()
    assert cfg["default_provider"] == "agy"
    assert cfg["agy_available"] is True
    assert cfg["has_env_gemini_key"] is True
    assert "AIza-super-secret" not in json.dumps(cfg)


def test_ai_review_persists_across_restart_and_lists_history(tmp_path: Path, monkeypatch):
    ds = tmp_path / "ds"
    (ds / "meta" / "episodes" / "chunk-000").mkdir(parents=True)
    info = {
        "fps": 30,
        "total_episodes": 2,
        "features": {"observation.images.head": {"dtype": "video"}},
    }
    (ds / "meta" / "info.json").write_text(json.dumps(info), encoding="utf-8")
    ep_table = pa.table(
        {
            "episode_index": [0, 1],
            "length": [300, 300],
            "videos/observation.images.head/chunk_index": [0, 0],
            "videos/observation.images.head/file_index": [0, 0],
            "videos/observation.images.head/from_timestamp": [0.0, 10.0],
            "videos/observation.images.head/to_timestamp": [10.0, 20.0],
        }
    )
    pq.write_table(ep_table, ds / "meta" / "episodes" / "chunk-000" / "file-000.parquet")

    monkeypatch.setattr(avr, "_find_ffmpeg", lambda: "/usr/bin/ffmpeg")

    def fake_clip(*, out_path: Path, **kwargs):
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(b"mp4")
        return out_path, 10.0

    monkeypatch.setattr(avr, "build_composite_clip", fake_clip)

    def fake_reviewer(**kwargs):
        eid = kwargs["episode_index"]
        sc = 45 if eid == 0 else 92
        verdict = "REJECT" if sc < 60 else "PASS"
        return (
            {
                "overall_score": sc,
                "verdict": verdict,
                "scores": {"task_completion": 2 if sc < 60 else 5},
                "key_observations": [f"ep {eid} checked"],
                "summary": f"summary {eid}",
            },
            {"total_tokens": 500},
        )

    state_root = tmp_path / "persisted_state"
    mgr1 = avr.AiVideoReviewManager(tmp_path / "work1", state_root=state_root, reviewer_fn=fake_reviewer)
    started = mgr1.start_job(
        dataset_id="ds-persist",
        dataset_root=ds,
        excluded_episodes=[],
        prompt="检查是否有中途人工干预",
        provider="openai",
        base_url="https://example.invalid/v1",
        api_key="sk-never-persist-this-secret",
        model="gemini-4-neon-medium",
        speed_factor=2.0,
        concurrency=2,
    )
    job_id = started["job_id"]
    deadline = time.time() + 5.0
    while time.time() < deadline:
        rec = mgr1.get_job("ds-persist", job_id)
        assert rec is not None
        if rec["state"] == "COMPLETED":
            break
        time.sleep(0.05)
    assert mgr1.get_job("ds-persist", job_id)["state"] == "COMPLETED"

    # Verify disk file exists and never leaks API key
    saved_file = state_root / "ds-persist" / f"{job_id}.json"
    assert saved_file.is_file()
    raw_disk = saved_file.read_text(encoding="utf-8")
    assert "sk-never-persist-this-secret" not in raw_disk
    assert "检查是否有中途人工干预" in raw_disk

    # Simulate fresh process / server restart with brand-new manager
    mgr2 = avr.AiVideoReviewManager(tmp_path / "work2", state_root=state_root, reviewer_fn=fake_reviewer)
    recovered = mgr2.get_job("ds-persist", job_id)
    assert recovered is not None
    assert recovered["state"] == "COMPLETED"
    assert recovered["prompt"] == "检查是否有中途人工干预"
    assert [r["episode_index"] for r in recovered["results"]] == [0, 1]
    assert recovered["counts"] == {"pass": 1, "review": 0, "reject": 1}
    assert recovered["total_tokens"] == 1000

    listed = mgr2.list_jobs("ds-persist")
    assert listed["latest"] is not None
    assert listed["latest"]["job_id"] == job_id
    assert len(listed["latest"]["results"]) == 2
    assert len(listed["history"]) == 1
    assert "results" not in listed["history"][0]

    # Other dataset and traversal job_id must not leak
    assert mgr2.list_jobs("other-ds") == {"latest": None, "history": []}
    assert mgr2.get_job("ds-persist", "../escape") is None


def test_ai_review_settles_stale_running_job_from_dead_pid(tmp_path: Path, monkeypatch):
    state_root = tmp_path / "state"
    ds_dir = state_root / "ds-stale"
    ds_dir.mkdir(parents=True)
    stale = {
        "job_id": "deadjob12345",
        "dataset_id": "ds-stale",
        "provider": "agy_gemini",
        "model": "gemini-4-neon-medium",
        "speed_factor": 2.0,
        "prompt": "旧提示词",
        "state": "RUNNING",
        "total": 10,
        "completed": 1,
        "failed": 0,
        "created_at": 1700000000.0,
        "updated_at": 1700000010.0,
        "total_tokens": 25000,
        "owner_pid": 999999,
        "results": [
            {
                "episode_index": 3,
                "overall_score": 88,
                "verdict": "PASS",
                "scores": {},
                "key_observations": [],
                "summary": "ok",
                "tokens": 25000,
                "error": None,
            }
        ],
    }
    (ds_dir / "deadjob12345.json").write_text(json.dumps(stale), encoding="utf-8")
    monkeypatch.setattr(avr, "_pid_alive", lambda pid: False)

    mgr = avr.AiVideoReviewManager(tmp_path / "work", state_root=state_root)
    listed = mgr.list_jobs("ds-stale")
    assert listed["latest"] is not None
    assert listed["latest"]["state"] == "CANCELLED"
    assert "服务已重启" in (listed["latest"]["error"] or "")
    assert len(listed["latest"]["results"]) == 1
    assert listed["latest"]["results"][0]["episode_index"] == 3


def test_ai_review_reuses_cached_results_across_relaxed_filter_and_retries_failed(tmp_path: Path, monkeypatch):
    ds = tmp_path / "ds"
    (ds / "meta" / "episodes" / "chunk-000").mkdir(parents=True)
    info = {
        "fps": 30,
        "total_episodes": 4,
        "features": {"observation.images.head": {"dtype": "video"}},
    }
    (ds / "meta" / "info.json").write_text(json.dumps(info), encoding="utf-8")
    ep_table = pa.table(
        {
            "episode_index": [0, 1, 2, 3],
            "length": [300, 300, 300, 300],
            "videos/observation.images.head/chunk_index": [0, 0, 0, 0],
            "videos/observation.images.head/file_index": [0, 0, 0, 0],
            "videos/observation.images.head/from_timestamp": [0.0, 10.0, 20.0, 30.0],
            "videos/observation.images.head/to_timestamp": [10.0, 20.0, 30.0, 40.0],
        }
    )
    pq.write_table(ep_table, ds / "meta" / "episodes" / "chunk-000" / "file-000.parquet")

    monkeypatch.setattr(avr, "_find_ffmpeg", lambda: "/usr/bin/ffmpeg")

    def fake_clip(*, out_path: Path, **kwargs):
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(b"mp4")
        return out_path, 10.0

    monkeypatch.setattr(avr, "build_composite_clip", fake_clip)

    called_ids: list[int] = []
    fail_ep1_once = {"flag": True}

    def fake_reviewer(**kwargs):
        eid = kwargs["episode_index"]
        called_ids.append(eid)
        if eid == 1 and fail_ep1_once["flag"]:
            fail_ep1_once["flag"] = False
            raise RuntimeError("transient network error")
        sc = 50 + eid * 10
        verdict = "PASS" if sc >= 80 else ("REJECT" if sc < 60 else "REVIEW")
        return (
            {
                "overall_score": sc,
                "verdict": verdict,
                "scores": {"task_completion": 4},
                "key_observations": [f"ep {eid}"],
                "summary": f"ok {eid}",
            },
            {"total_tokens": 1000},
        )

    state_root = tmp_path / "state"
    mgr = avr.AiVideoReviewManager(tmp_path / "work", state_root=state_root, reviewer_fn=fake_reviewer)

    def wait_done(m, ds_id, jid):
        deadline = time.time() + 5.0
        while time.time() < deadline:
            rec = m.get_job(ds_id, jid)
            if rec and rec["state"] in ("COMPLETED", "CANCELLED", "FAILED"):
                return rec
            time.sleep(0.05)
        raise AssertionError("job did not finish")

    # Run 1: strict Stage-1 filter keeps only [0, 1]; ep 0 succeeds, ep 1 fails
    j1 = mgr.start_job(
        dataset_id="ds-reuse",
        dataset_root=ds,
        excluded_episodes=[2, 3],
        prompt="同一套验收标准",
        provider="openai",
        base_url="https://example.invalid/v1",
        api_key="sk-test",
        model="gemini-4-neon-medium",
        speed_factor=2.0,
        concurrency=1,
        reuse_cached=True,
    )
    r1 = wait_done(mgr, "ds-reuse", j1["job_id"])
    assert r1["state"] == "COMPLETED"
    assert r1["failed"] == 1
    assert r1["reused"] == 0
    assert sorted(called_ids) == [0, 1]

    # Run 2 (fresh manager after restart): relax Stage-1 filter -> keep ALL [0, 1, 2, 3]
    # Ep 0 must be reused from disk; ep 1 (failed) + ep 2, 3 (new) must run!
    called_ids.clear()
    mgr2 = avr.AiVideoReviewManager(tmp_path / "work2", state_root=state_root, reviewer_fn=fake_reviewer)
    j2 = mgr2.start_job(
        dataset_id="ds-reuse",
        dataset_root=ds,
        excluded_episodes=[],
        prompt="同一套验收标准",
        provider="openai",
        base_url="https://example.invalid/v1",
        api_key="sk-test",
        model="gemini-4-neon-medium",
        speed_factor=2.0,
        concurrency=2,
        reuse_cached=True,
    )
    r2 = wait_done(mgr2, "ds-reuse", j2["job_id"])
    assert r2["state"] == "COMPLETED"
    assert r2["reused"] == 1
    assert r2["total"] == 4
    assert r2["completed"] == 4
    assert r2["failed"] == 0
    assert r2["total_tokens"] == 3000  # only 3 newly reviewed episodes billed
    assert sorted(called_ids) == [1, 2, 3]
    by_ep = {item["episode_index"]: item for item in r2["results"]}
    assert by_ep[0].get("cached") is True
    assert not by_ep[2].get("cached")

    # Run 3: all target episodes already cached -> completes instantly with 0 VLM calls
    called_ids.clear()
    j3 = mgr2.start_job(
        dataset_id="ds-reuse",
        dataset_root=ds,
        excluded_episodes=[1, 3],
        prompt="同一套验收标准",
        provider="openai",
        base_url="https://example.invalid/v1",
        api_key="sk-test",
        model="gemini-4-neon-medium",
        speed_factor=2.0,
        reuse_cached=True,
    )
    assert j3["state"] == "COMPLETED"
    assert j3["reused"] == 2
    assert j3["total_tokens"] == 0
    assert called_ids == []

    # Run 4: different prompt must NOT reuse old scores
    called_ids.clear()
    j4 = mgr2.start_job(
        dataset_id="ds-reuse",
        dataset_root=ds,
        excluded_episodes=[2, 3],
        prompt="全新的验收标准",
        provider="openai",
        base_url="https://example.invalid/v1",
        api_key="sk-test",
        model="gemini-4-neon-medium",
        speed_factor=2.0,
        reuse_cached=True,
    )
    r4 = wait_done(mgr2, "ds-reuse", j4["job_id"])
    assert r4["reused"] == 0
    assert sorted(called_ids) == [0, 1]

    # Run 5: reuse_cached=False forces full re-run even with identical prompt
    called_ids.clear()
    j5 = mgr2.start_job(
        dataset_id="ds-reuse",
        dataset_root=ds,
        excluded_episodes=[2, 3],
        prompt="同一套验收标准",
        provider="openai",
        base_url="https://example.invalid/v1",
        api_key="sk-test",
        model="gemini-4-neon-medium",
        speed_factor=2.0,
        reuse_cached=False,
    )
    r5 = wait_done(mgr2, "ds-reuse", j5["job_id"])
    assert r5["reused"] == 0
    assert sorted(called_ids) == [0, 1]


def test_v2_rubric_clamps_sums_deterministically_and_enforces_redline_caps():
    # Ignores hallucinated overall_score=99 & verdict=PASS, clamps out-of-range sub-scores
    parsed = avr._normalize_review_dict(
        {
            "overall_score": 99,
            "verdict": "PASS",
            "scores": {
                "grasp_cleanliness": 45,       # clamped to 30
                "insertion_smoothness": 25,
                "bimanual_coordination": 20,
                "pacing_and_hygiene": -3,      # clamped to 0
            },
            "redlines": {
                "video_corrupted": False,
                "mid_task_human_intervention": False,
                "task_failed": False,
            },
            "key_observations": ["00:04 良好"],
            "summary": "ok",
        }
    )
    assert parsed["overall_score"] == 75
    assert parsed["verdict"] == "REVIEW"
    assert parsed["scores"] == {
        "grasp_cleanliness": 30,
        "insertion_smoothness": 25,
        "bimanual_coordination": 20,
        "pacing_and_hygiene": 0,
    }
    assert parsed["score_max"] == avr.RUBRIC_MAX_SCORES
    assert parsed["rubric_version"] == avr.RUBRIC_VERSION

    # Mid-task human intervention redline caps at <= 30 and forces REJECT even with 100 sub-scores
    veto_human = avr._normalize_review_dict(
        {
            "scores": {
                "grasp_cleanliness": 30,
                "insertion_smoothness": 30,
                "bimanual_coordination": 25,
                "pacing_and_hygiene": 15,
            },
            "redlines": {
                "video_corrupted": False,
                "mid_task_human_intervention": True,
                "task_failed": False,
            },
            "key_observations": ["00:12 人手扶稳螺丝"],
            "summary": "中途干预",
        }
    )
    assert veto_human["overall_score"] == 30
    assert veto_human["verdict"] == "REJECT"

    # task_failed redline caps at <= 40 and forces REJECT
    veto_fail = avr._normalize_review_dict(
        {
            "scores": {
                "grasp_cleanliness": 28,
                "insertion_smoothness": 25,
                "bimanual_coordination": 22,
                "pacing_and_hygiene": 14,
            },
            "redlines": {
                "video_corrupted": False,
                "mid_task_human_intervention": False,
                "task_failed": True,
            },
            "key_observations": ["00:20 工件掉落未完成"],
            "summary": "未完成",
        }
    )
    assert veto_fail["overall_score"] == 40
    assert veto_fail["verdict"] == "REJECT"


def test_task_instruction_loaded_from_dataset_and_injected_into_prompt(tmp_path: Path, monkeypatch):
    ds = tmp_path / "ds_task"
    (ds / "meta" / "episodes" / "chunk-000").mkdir(parents=True)
    info = {
        "fps": 30,
        "total_episodes": 2,
        "features": {"observation.images.head": {"dtype": "video"}},
    }
    (ds / "meta" / "info.json").write_text(json.dumps(info), encoding="utf-8")
    pq.write_table(
        pa.table({"task_index": [0], "task": ["Unscrew four screws counterclockwise and remove the white cover."]}),
        ds / "meta" / "tasks.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "episode_index": [0, 1],
                "length": [300, 300],
                "tasks": [["Episode 0 specific task prompt."], []],
                "videos/observation.images.head/chunk_index": [0, 0],
                "videos/observation.images.head/file_index": [0, 0],
                "videos/observation.images.head/from_timestamp": [0.0, 10.0],
                "videos/observation.images.head/to_timestamp": [10.0, 20.0],
            }
        ),
        ds / "meta" / "episodes" / "chunk-000" / "file-000.parquet",
    )

    monkeypatch.setattr(avr, "_find_ffmpeg", lambda: "/usr/bin/ffmpeg")

    def fake_clip(*, out_path: Path, **kwargs):
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(b"mp4")
        return out_path, 10.0

    monkeypatch.setattr(avr, "build_composite_clip", fake_clip)

    seen_tasks: dict[int, str] = {}

    def fake_reviewer(**kwargs):
        seen_tasks[kwargs["episode_index"]] = kwargs.get("task_instruction", "")
        return (
            avr._normalize_review_dict(
                {
                    "scores": {
                        "grasp_cleanliness": 27,
                        "insertion_smoothness": 26,
                        "bimanual_coordination": 23,
                        "pacing_and_hygiene": 14,
                    },
                    "redlines": {
                        "video_corrupted": False,
                        "mid_task_human_intervention": False,
                        "task_failed": False,
                    },
                    "key_observations": ["00:03 干净利落"],
                    "summary": "优秀",
                }
            ),
            {"total_tokens": 200},
        )

    mgr = avr.AiVideoReviewManager(tmp_path / "work", state_root=tmp_path / "state", reviewer_fn=fake_reviewer)
    started = mgr.start_job(
        dataset_id="ds-task",
        dataset_root=ds,
        excluded_episodes=[],
        prompt=avr.DEFAULT_REVIEW_PROMPT,
        provider="openai",
        base_url="https://example.invalid/v1",
        api_key="sk-test",
        model="gemini-4-neon-medium",
    )
    deadline = time.time() + 5.0
    while time.time() < deadline:
        rec = mgr.get_job("ds-task", started["job_id"])
        if rec and rec["state"] == "COMPLETED":
            break
        time.sleep(0.05)

    rec = mgr.get_job("ds-task", started["job_id"])
    assert rec is not None and rec["state"] == "COMPLETED"
    assert rec["dataset_tasks"] == ["Unscrew four screws counterclockwise and remove the white cover."]
    assert seen_tasks[0] == "Episode 0 specific task prompt."
    assert seen_tasks[1] == "Unscrew four screws counterclockwise and remove the white cover."
    by_ep = {r["episode_index"]: r for r in rec["results"]}
    assert by_ep[0]["overall_score"] == 90
    assert by_ep[0]["task"] == "Episode 0 specific task prompt."
    assert by_ep[1]["task"] == "Unscrew four screws counterclockwise and remove the white cover."
