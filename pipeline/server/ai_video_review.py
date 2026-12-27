"""Robot-agnostic 2x multi-camera video review via AGY CLI or OpenAI-compatible API.

Strictly read-only on source datasets: slices kept episodes into compact composite
MP4 clips inside a dedicated temporary job directory, reviews each clip via:
- `agy`: Antigravity CLI headless mode using the server's signed-in subscription account
  (gives the model full file/video reading and ffmpeg/ffprobe integrity-check tools)
- `agy_gemini`: Antigravity CLI headless mode billed to a Google Gemini API key
  (isolated temporary HOME with `modelProvider: "gemini"`, zero API key persistence)
- `openai`: Direct OpenAI-compatible `/chat/completions` multimodal HTTP endpoint

Returns structured per-episode scores, verdicts, and timestamped observations for human review.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from pipeline.shared.core import confined

logger = logging.getLogger(__name__)

DEFAULT_VLM_MODEL = "gemini-4-neon-medium"
DEFAULT_AGY_MODEL = ""
VALID_PROVIDERS = ("agy", "agy_gemini", "openai")

RUBRIC_VERSION = 2
RUBRIC_MAX_SCORES: dict[str, int] = {
    "grasp_cleanliness": 30,
    "insertion_smoothness": 30,
    "bimanual_coordination": 25,
    "pacing_and_hygiene": 15,
}
REDLINE_KEYS: tuple[str, ...] = (
    "video_corrupted",
    "mid_task_human_intervention",
    "task_failed",
)

DEFAULT_REVIEW_PROMPT = (
    "你是具身智能遥操作高质量数据审核专家。请对照本条轨迹的采集任务指令，完整观看多视角拼接视频，严格按以下 4 项分值上限（合计 100 分）与 3 条红线逐项打分（总分与最终结论由系统按分项之和及红线规则自动计算）：\n"
    "1. 抓取干脆度（grasp_cleanliness，满分 30 分）：\n"
    "   - 30 分：一次准确抓稳，无滑脱；\n"
    "   - 21–26 分：轻微微调或小幅重握后抓稳；\n"
    "   - 10–18 分：出现空抓、明显滑脱或 2 次以上反复重抓；\n"
    "   - 0–9 分：严重抓偏、掉落或多次抓取失败。\n"
    "2. 核心操作流畅度（insertion_smoothness，满分 30 分）：\n"
    "   - 30 分：关键精细操作（对准、拧/插、拆装、放置等）干脆顺畅，无卡顿硬顶；\n"
    "   - 21–26 分：有轻度对准试探但迅速修正；\n"
    "   - 10–18 分：多次试探、明显卡顿或歪斜顶撞；\n"
    "   - 0–9 分：长时间卡死、严重硬顶或动作失控。\n"
    "3. 协同与稳定性（bimanual_coordination，满分 25 分）：\n"
    "   - 25 分：机械臂/夹爪配合自然稳定，无碰翻或干涉碰撞；\n"
    "   - 17–21 分：轻微碰晃但不影响工件位置；\n"
    "   - 8–15 分：碰歪工件、明显抖动或双臂轻微干涉；\n"
    "   - 0–7 分：碰翻工件、严重碰撞或失稳。\n"
    "4. 节奏紧凑度（pacing_and_hygiene，满分 15 分）：\n"
    "   - 15 分：全程紧凑利落，无无效发呆；\n"
    "   - 10–12 分：短暂犹豫（1–2 秒）或收尾略慢；\n"
    "   - 4–8 分：明显长停顿（>3 秒发呆）或较多冗余晃动；\n"
    "   - 0–3 分：大段无效停滞。\n"
    "【3 条一票否决红线（布尔判定，由系统硬封顶）】\n"
    "- video_corrupted：视频无法正常解码、严重花屏、长时间黑帧或严重截断（true → 总分封顶 ≤ 30，判 REJECT）；\n"
    "- mid_task_human_intervention：仅当任务执行中途出现人工干预机械臂，或裸手直接接触/协助/替代完成任务（如帮拧、扶稳、代为摆放工件或工具）时填 true（true → 总分封顶 ≤ 30，判 REJECT）；\n"
    "- task_failed：兜底极少数漏删的任务半途失败、工件掉落未恢复或未完成任务指令目标（true → 总分封顶 ≤ 40，判 REJECT）。\n"
    "【重要豁免规则（以下情况红线必须填 false 且不要扣分）】\n"
    "- 手持夹爪手柄入镜及操作员手臂在头视角造成的常规遮挡属于正常遥操作构型，不要扣分；\n"
    "- 远端背景路人或旁观人员（未进入操作区、未触碰工件或工具）不要扣分；\n"
    "- 工件初始摆放朝向允许变化，不要因朝向不同而扣分；\n"
    "- 视频尾部若出现裸手协助数采员重新复位工作台，只要不影响机械臂执行和任务完成度，mid_task_human_intervention 必须填 false 且不要扣分。"
)

_REVIEW_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "scores": {
            "type": "object",
            "properties": {
                "grasp_cleanliness": {"type": "integer", "minimum": 0, "maximum": 30},
                "insertion_smoothness": {"type": "integer", "minimum": 0, "maximum": 30},
                "bimanual_coordination": {"type": "integer", "minimum": 0, "maximum": 25},
                "pacing_and_hygiene": {"type": "integer", "minimum": 0, "maximum": 15},
            },
            "required": [
                "grasp_cleanliness",
                "insertion_smoothness",
                "bimanual_coordination",
                "pacing_and_hygiene",
            ],
        },
        "redlines": {
            "type": "object",
            "properties": {
                "video_corrupted": {"type": "boolean"},
                "mid_task_human_intervention": {"type": "boolean"},
                "task_failed": {"type": "boolean"},
            },
            "required": [
                "video_corrupted",
                "mid_task_human_intervention",
                "task_failed",
            ],
        },
        "key_observations": {
            "type": "array",
            "items": {"type": "string"},
        },
        "summary": {"type": "string"},
    },
    "required": [
        "scores",
        "redlines",
        "key_observations",
        "summary",
    ],
}

_JSON_FORMAT_SUFFIX = """

请只输出一个合法 JSON 对象（不要 markdown 代码块，不要多余文字；总分和结论由系统按你的分项得分和红线自动计算），格式如下：
{
  "scores": {
    "grasp_cleanliness": <0-30 整数>,
    "insertion_smoothness": <0-30 整数>,
    "bimanual_coordination": <0-25 整数>,
    "pacing_and_hygiene": <0-15 整数>
  },
  "redlines": {
    "video_corrupted": <true | false>,
    "mid_task_human_intervention": <true | false>,
    "task_failed": <true | false>
  },
  "key_observations": ["按具体秒数指出亮点或扣分缺陷，2-4条"],
  "summary": "一句话总结动作质量及是否值得留进高质量训练集"
}
"""


def _find_ffmpeg() -> str | None:
    for cand in (
        os.environ.get("BODYPIPELINE_FFMPEG"),
        "/data/share/bodypipeline/toolchain/bin/ffmpeg",
        shutil.which("ffmpeg"),
    ):
        if cand and Path(cand).is_file():
            return str(cand)
    return None


def _find_ffprobe() -> str | None:
    for cand in (
        os.environ.get("BODYPIPELINE_FFPROBE"),
        "/data/share/bodypipeline/toolchain/bin/ffprobe",
        shutil.which("ffprobe"),
    ):
        if cand and Path(cand).is_file():
            return str(cand)
    return None


def _find_agy() -> str | None:
    for cand in (
        os.environ.get("BODYPIPELINE_AGY_BIN"),
    ):
        if cand and Path(cand).is_file() and os.access(cand, os.X_OK):
            return str(cand)
    return None


def _select_video_cameras(info: dict[str, Any], max_cams: int = 3) -> list[str]:
    """Auto-detect video camera keys from meta/info.json (head/main first, robot-agnostic)."""
    features = info.get("features") or {}
    cams = [
        key
        for key, spec in features.items()
        if isinstance(spec, dict) and spec.get("dtype") == "video"
    ]

    def _priority(name: str) -> tuple[int, str]:
        low = name.lower()
        if any(tok in low for tok in ("head", "top", "main", "front", "global", "chest")):
            return (0, name)
        if "left" in low:
            return (1, name)
        if "right" in low:
            return (2, name)
        return (3, name)

    cams.sort(key=_priority)
    return cams[:max_cams]


def _load_episode_meta_rows(dataset_root: Path) -> dict[int, dict[str, Any]]:
    ep_dir = dataset_root / "meta" / "episodes"
    rows: dict[int, dict[str, Any]] = {}
    if not ep_dir.is_dir():
        return rows
    for p in sorted(ep_dir.rglob("*.parquet")):
        table = pq.read_table(p)
        for row in table.to_pylist():
            eid = row.get("episode_index")
            if isinstance(eid, int):
                rows[eid] = row
    return rows


def load_dataset_tasks(dataset_root: Path) -> dict[int, str]:
    """Load task_index -> task prompt mapping from LeRobot meta/tasks.parquet or tasks.jsonl."""
    tasks: dict[int, str] = {}
    meta_dir = dataset_root / "meta"
    tp = meta_dir / "tasks.parquet"
    if tp.is_file():
        try:
            tbl = pq.read_table(tp)
            py_rows = tbl.to_pylist()
            for idx, row in enumerate(py_rows):
                if not isinstance(row, dict):
                    continue
                t_idx_raw = row.get("task_index")
                try:
                    t_idx = int(t_idx_raw) if t_idx_raw is not None else idx
                except (TypeError, ValueError):
                    t_idx = idx
                text = str(row.get("task") or row.get("description") or "").strip()
                if not text:
                    # Handle pandas string-indexed parquet where task is stored in __index_level_0__
                    for k, v in row.items():
                        if k != "task_index" and isinstance(v, str) and v.strip():
                            text = v.strip()
                            break
                if text:
                    tasks[t_idx] = text
        except Exception:
            pass
    if not tasks:
        tj = meta_dir / "tasks.jsonl"
        if tj.is_file():
            try:
                for idx, line in enumerate(tj.read_text(encoding="utf-8").splitlines()):
                    line = line.strip()
                    if not line:
                        continue
                    obj = json.loads(line)
                    if not isinstance(obj, dict):
                        continue
                    t_idx = int(obj.get("task_index", idx))
                    text = str(obj.get("task") or obj.get("description") or "").strip()
                    if text:
                        tasks[t_idx] = text
            except Exception:
                pass
    return tasks


def _resolve_episode_task(ep_row: dict[str, Any], task_map: dict[int, str]) -> str:
    """Resolve the human-readable collection task prompt for a specific episode."""
    raw_tasks = ep_row.get("tasks")
    if isinstance(raw_tasks, (list, tuple)):
        seen: list[str] = []
        for item in raw_tasks:
            s = str(item or "").strip()
            if s and s not in seen:
                seen.append(s)
        if seen:
            return " / ".join(seen)
    elif isinstance(raw_tasks, str) and raw_tasks.strip():
        return raw_tasks.strip()

    raw_task = ep_row.get("task")
    if isinstance(raw_task, str) and raw_task.strip():
        return raw_task.strip()

    for key in ("task_index", "stats/task_index/min"):
        val = ep_row.get(key)
        if isinstance(val, (list, tuple)) and val:
            val = val[0]
        if val is not None:
            try:
                idx = int(val)
                if idx in task_map:
                    return task_map[idx]
            except (TypeError, ValueError):
                pass

    if len(task_map) == 1:
        return next(iter(task_map.values()))
    return ""


def build_composite_clip(
    dataset_root: Path,
    ep_row: dict[str, Any],
    cameras: list[str],
    fps: float,
    speed_factor: float,
    out_path: Path,
    ffmpeg_bin: str,
) -> tuple[Path, float]:
    """Slice exact episode window from LeRobot v3.0 video shards and stitch horizontally."""
    length = int(ep_row.get("length") or 0)
    duration_s = max(0.2, length / max(1.0, fps))
    speed = max(0.5, min(4.0, float(speed_factor)))

    inputs: list[str] = []
    valid_cams: list[str] = []
    for cam in cameras:
        c_idx = ep_row.get(f"videos/{cam}/chunk_index")
        f_idx = ep_row.get(f"videos/{cam}/file_index")
        t0 = ep_row.get(f"videos/{cam}/from_timestamp")
        if c_idx is None or f_idx is None or t0 is None:
            continue
        vid = confined(dataset_root, f"videos/{cam}/chunk-{int(c_idx):03d}/file-{int(f_idx):03d}.mp4")
        if not vid.is_file():
            continue
        inputs.extend(["-ss", f"{float(t0):.3f}", "-t", f"{duration_s:.3f}", "-i", str(vid)])
        valid_cams.append(cam)

    if not valid_cams:
        raise RuntimeError("未找到可用的视频分片文件")

    pts_factor = 1.0 / speed
    filters = []
    labels = []
    for idx in range(len(valid_cams)):
        lbl = f"v{idx}"
        filters.append(f"[{idx}:v]scale=320:240,setpts={pts_factor:.4f}*PTS,fps=10[{lbl}]")
        labels.append(f"[{lbl}]")
    if len(valid_cams) == 1:
        fc = filters[0].replace("[v0]", "[outv]")
    else:
        fc = ";".join(filters) + f";{''.join(labels)}hstack=inputs={len(valid_cams)}[outv]"

    out_path.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        ffmpeg_bin,
        "-y",
        "-loglevel",
        "error",
        *inputs,
        "-filter_complex",
        fc,
        "-map",
        "[outv]",
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-crf",
        "26",
        "-pix_fmt",
        "yuv420p",
        "-movflags",
        "+faststart",
        str(out_path),
    ]
    subprocess.run(cmd, check=True, timeout=120)
    return out_path, duration_s


def _to_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return bool(val)
    if isinstance(val, str):
        return val.strip().lower() in ("true", "1", "yes", "y")
    return False


def _normalize_review_dict(data: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise ValueError("模型返回非 JSON 对象")
    obs = data.get("key_observations")
    if not isinstance(obs, list):
        obs = [str(obs)] if obs else []
    raw_scores = data.get("scores") if isinstance(data.get("scores"), dict) else {}
    raw_redlines = data.get("redlines") if isinstance(data.get("redlines"), dict) else {}

    has_v2_scores = all(k in raw_scores for k in RUBRIC_MAX_SCORES)
    if has_v2_scores:
        clamped_scores: dict[str, int] = {}
        for key, max_pts in RUBRIC_MAX_SCORES.items():
            try:
                val = int(round(float(raw_scores.get(key, 0))))
            except (TypeError, ValueError):
                val = 0
            clamped_scores[key] = max(0, min(max_pts, val))
        redlines = {k: _to_bool(raw_redlines.get(k, False)) for k in REDLINE_KEYS}
        raw_sum = sum(clamped_scores.values())
        if redlines["video_corrupted"] or redlines["mid_task_human_intervention"]:
            score = min(raw_sum, 30)
            verdict = "REJECT"
        elif redlines["task_failed"]:
            score = min(raw_sum, 40)
            verdict = "REJECT"
        else:
            score = max(0, min(100, raw_sum))
            verdict = "PASS" if score >= 80 else ("REVIEW" if score >= 60 else "REJECT")
        return {
            "overall_score": score,
            "verdict": verdict,
            "scores": clamped_scores,
            "score_max": dict(RUBRIC_MAX_SCORES),
            "redlines": redlines,
            "rubric_version": RUBRIC_VERSION,
            "key_observations": [str(x) for x in obs[:6]],
            "summary": str(data.get("summary") or ""),
        }

    # Legacy / custom response fallback when v2 sub-scores are not provided
    score = int(round(float(data.get("overall_score", 0))))
    score = max(0, min(100, score))
    verdict = str(data.get("verdict") or "REVIEW").upper()
    if verdict not in ("PASS", "REVIEW", "REJECT"):
        verdict = "PASS" if score >= 80 else ("REJECT" if score < 60 else "REVIEW")
    return {
        "overall_score": score,
        "verdict": verdict,
        "scores": raw_scores,
        "key_observations": [str(x) for x in obs[:6]],
        "summary": str(data.get("summary") or ""),
    }


def _parse_json_response(text: str) -> dict[str, Any]:
    raw = text.strip()
    fence = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", raw, flags=re.S)
    if fence:
        raw = fence.group(1).strip()
    else:
        start = raw.find("{")
        end = raw.rfind("}")
        if start != -1 and end != -1 and end > start:
            raw = raw[start : end + 1]
    data = json.loads(raw)
    return _normalize_review_dict(data)


def call_openai_video_review(
    *,
    video_path: Path,
    episode_index: int,
    duration_s: float,
    speed_factor: float,
    cameras: list[str],
    prompt: str,
    task_instruction: str = "",
    base_url: str,
    api_key: str,
    model: str,
    timeout_s: float = 180.0,
) -> tuple[dict[str, Any], dict[str, int]]:
    """Send a base64 MP4 clip to an OpenAI-compatible `/chat/completions` endpoint."""
    endpoint = base_url.rstrip("/")
    if not endpoint.endswith("/chat/completions"):
        endpoint = f"{endpoint}/chat/completions"

    b64_video = base64.b64encode(video_path.read_bytes()).decode("ascii")
    cam_desc = " | ".join(c.split(".")[-1] for c in cameras)
    task_block = ""
    if task_instruction.strip():
        task_block = (
            f"【本条轨迹的采集任务指令（Task Prompt）】\n"
            f"{task_instruction.strip()}\n"
            "请严格对照上述采集任务指令的要求（步骤顺序、左右手分工、目标部件与最终状态）评估视频质量与是否完成任务。\n\n"
        )
    user_text = (
        f"Episode #{episode_index}（原始时长 {duration_s:.1f}s，"
        f"当前视频为 {speed_factor:g}× 倍速拼接，视角顺序：{cam_desc}）。\n\n"
        f"{task_block}"
        f"{prompt.strip()}\n{_JSON_FORMAT_SUFFIX}"
    )

    payload = {
        "model": model,
        "temperature": 0.2,
        "messages": [
            {
                "role": "user",
                "content": [
                    {
                        "type": "video_url",
                        "video_url": {"url": f"data:video/mp4;base64,{b64_video}"},
                    },
                    {"type": "text", "text": user_text},
                ],
            }
        ],
    }

    req = urllib.request.Request(
        endpoint,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"VLM API HTTP {exc.code}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"无法连接 VLM API ({endpoint}): {exc.reason}") from exc

    choices = body.get("choices") or []
    if not choices:
        raise RuntimeError("VLM API 返回空 choices")
    msg_content = (choices[0].get("message") or {}).get("content") or ""
    if isinstance(msg_content, list):
        msg_content = "".join(
            part.get("text", "") for part in msg_content if isinstance(part, dict)
        )
    parsed = _parse_json_response(str(msg_content))

    raw_usage = body.get("usage") or {}
    usage = {
        "prompt_tokens": int(raw_usage.get("prompt_tokens") or 0),
        "completion_tokens": int(raw_usage.get("completion_tokens") or 0),
        "total_tokens": int(raw_usage.get("total_tokens") or 0),
    }
    return parsed, usage


def call_agy_video_review(
    *,
    video_path: Path,
    episode_index: int,
    duration_s: float,
    speed_factor: float,
    cameras: list[str],
    prompt: str,
    task_instruction: str = "",
    provider: str = "agy",
    agy_bin: str | None = None,
    base_url: str = "",
    api_key: str = "",
    model: str = "",
    timeout_s: float = 240.0,
) -> tuple[dict[str, Any], dict[str, int]]:
    """Invoke Antigravity CLI (`agy`) in headless JSON mode so the agent can inspect
    the composite video natively via `read_file` and verify integrity via `ffprobe`/`ffmpeg`."""
    resolved_bin = agy_bin or _find_agy()
    if not resolved_bin:
        raise RuntimeError("服务端未安装 agy CLI（请先安装 ~/.local/bin/agy 或设置 BODYPIPELINE_AGY_BIN）")

    cam_desc = " | ".join(c.split(".")[-1] for c in cameras)
    abs_video = str(video_path.resolve())
    ffprobe_bin = _find_ffprobe()
    ffmpeg_bin = _find_ffmpeg()
    tool_hint = (
        f"你可以使用 `read_file` 直接读取并观看视频 `{abs_video}`。"
        "你也可以使用终端工具（如 `ffprobe` / `ffmpeg`）检查该视频流的完整性、实际时长、是否存在损坏/黑帧/截断，"
        "或在关键时刻抽帧放大确认细节。注意：仅做只读检查，严禁修改或删除任何外部数据集文件。"
    )
    if ffprobe_bin or ffmpeg_bin:
        tool_hint += f"\n可用媒体工具路径：ffprobe={ffprobe_bin or 'ffprobe'}, ffmpeg={ffmpeg_bin or 'ffmpeg'}。"

    task_block = ""
    if task_instruction.strip():
        task_block = (
            f"【本条轨迹的采集任务指令（Task Prompt）】\n"
            f"{task_instruction.strip()}\n"
            "请严格对照上述采集任务指令的要求（步骤顺序、左右手分工、目标部件与最终状态）来判断本条视频的执行质量与 task_failed 红线。\n\n"
        )
    full_prompt = (
        f"请审核以下遥操作视频片段：Episode #{episode_index}（原始时长 {duration_s:.1f}s，"
        f"当前视频为 {speed_factor:g}× 倍速多视角拼接，视角顺序：{cam_desc}）。\n"
        f"视频文件路径：{abs_video}\n"
        f"{tool_hint}\n\n"
        f"{task_block}"
        f"审核标准：\n{prompt.strip()}\n\n"
        "完成观看与完整性检查后，请严格按照 JSON Schema 输出分项得分与红线判定（总分与结论将由系统自动计算）。"
    )

    cmd = [
        resolved_bin,
        "-p",
        full_prompt,
        "--output-format",
        "json",
        "--json-schema",
        json.dumps(_REVIEW_JSON_SCHEMA, ensure_ascii=False),
        "--disable-slash-commands",
        "--print-timeout",
        f"{int(max(30, timeout_s))}s",
    ]
    if model.strip():
        cmd.extend(["--model", model.strip()])

    env = {"PATH": os.environ.get("PATH", os.defpath), "LANG": "C.UTF-8"}
    extra_paths = [
        str(Path(resolved_bin).parent),
        "/data/share/bodypipeline/toolchain/bin",
    ]
    env["PATH"] = ":".join([*extra_paths, env.get("PATH", "")])

    isolated_home: Path | None = None
    try:
        if provider == "agy_gemini":
            if not api_key.strip():
                raise RuntimeError("AGY + Google API 模式未提供 API Key")
            isolated_home = Path(tempfile.mkdtemp(prefix="agy-gemini-home-"))
            env["HOME"] = str(isolated_home)
            clean_base = base_url.strip().rstrip("/")
            if clean_base:
                # Custom Gemini-native gateway (e.g. micuapi.ai): use Antigravity gateway config
                cfg_dir = isolated_home / ".gemini" / "config"
                cfg_dir.mkdir(parents=True, exist_ok=True)
                default_model_id = model.strip() or "gemini-4-neon-medium"
                model_ids = [
                    "gemini-4-neon-low",
                    "gemini-4-neon-medium",
                    "gemini-4-neon-high",
                    "gemini-4-neon-xhigh",
                    "gemini-4-hydrogen-low",
                    "gemini-4-hydrogen-medium",
                    "gemini-4-hydrogen-high",
                    "gemini-4-hydrogen-xhigh",
                    "gemini-4-carbon-low",
                    "gemini-4-carbon-medium",
                    "gemini-4-carbon-high",
                ]
                if default_model_id not in model_ids:
                    model_ids.insert(0, default_model_id)
                gw_cfg = {
                    "gateway": {
                        "enabled": True,
                        "url": clean_base,
                        "apiKey": api_key.strip(),
                        "wireProtocol": "genai",
                    },
                    "models": {
                        "defaultModelId": default_model_id,
                        "list": [{"modelId": m} for m in model_ids],
                    },
                }
                (cfg_dir / "config.json").write_text(
                    json.dumps(gw_cfg, indent=2),
                    encoding="utf-8",
                )
                env.pop("GEMINI_API_KEY", None)
                env.pop("GOOGLE_GEMINI_BASE_URL", None)
            else:
                # Official Google AI Studio direct API key
                cfg_dir = isolated_home / ".gemini" / "antigravity-cli"
                cfg_dir.mkdir(parents=True, exist_ok=True)
                (cfg_dir / "settings.json").write_text(
                    json.dumps({"modelProvider": "gemini"}),
                    encoding="utf-8",
                )
                env["GEMINI_API_KEY"] = api_key.strip()
                env.pop("GOOGLE_GEMINI_BASE_URL", None)
        else:
            env["HOME"] = os.environ.get("BODYPIPELINE_AGY_HOME") or str(video_path.parent)

        proc = subprocess.run(
            cmd,
            cwd=str(video_path.parent),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout_s + 30.0,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"agy CLI 审核超时（>{int(timeout_s)}s）") from exc
    finally:
        if isolated_home is not None:
            shutil.rmtree(isolated_home, ignore_errors=True)

    stdout = (proc.stdout or "").strip()
    stderr = (proc.stderr or "").strip()

    envelope: dict[str, Any] | None = None
    if stdout:
        try:
            envelope = json.loads(stdout)
        except json.JSONDecodeError:
            # Fallback: find last JSON line in stdout
            for line in reversed(stdout.splitlines()):
                line = line.strip()
                if line.startswith("{") and line.endswith("}"):
                    try:
                        envelope = json.loads(line)
                        break
                    except json.JSONDecodeError:
                        continue

    if proc.returncode != 0:
        err_msg = ""
        if isinstance(envelope, dict) and envelope.get("error"):
            err_msg = str(envelope["error"])
        elif stderr:
            err_msg = stderr[:400]
        elif stdout:
            err_msg = stdout[:400]
        if "authentication" in err_msg.lower() or "sign in" in err_msg.lower() or "login" in err_msg.lower():
            raise RuntimeError(
                "请为独立的 AGY 审核账号配置登录认证"
            )
        raise RuntimeError(f"agy CLI 执行失败 (rc={proc.returncode})")

    if not isinstance(envelope, dict):
        raise RuntimeError("agy CLI 未返回合法 JSON 输出")

    status = str(envelope.get("status") or "").upper()
    if status and status != "SUCCESS":
        raise RuntimeError("agy CLI 审核失败")

    structured = envelope.get("structured_output")
    if isinstance(structured, dict):
        parsed = _normalize_review_dict(structured)
    else:
        parsed = _parse_json_response(str(envelope.get("response") or ""))

    raw_usage = envelope.get("usage") or {}
    in_tok = int(raw_usage.get("input_tokens") or 0)
    out_tok = int(raw_usage.get("output_tokens") or 0)
    tot_tok = int(raw_usage.get("total_tokens") or (in_tok + out_tok))
    usage = {
        "prompt_tokens": in_tok,
        "completion_tokens": out_tok,
        "total_tokens": tot_tok,
    }
    return parsed, usage


def _safe_dataset_key(dataset_id: str) -> str:
    raw = str(dataset_id or "").strip()
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "_", raw).strip("._")
    if not cleaned or ".." in cleaned or len(cleaned) > 120:
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
        prefix = re.sub(r"[^A-Za-z0-9_-]", "", raw)[:32] or "ds"
        return f"{prefix}_{digest}"
    return cleaned


def _safe_job_id(job_id: str) -> str | None:
    raw = str(job_id or "").strip()
    if re.fullmatch(r"[A-Za-z0-9_-]{1,64}", raw):
        return raw
    return None


def _pid_alive(pid: int | None) -> bool:
    if pid is None or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except PermissionError:
        return True
    except OSError:
        return False


@dataclass
class AiReviewJob:
    job_id: str
    dataset_id: str
    provider: str
    model: str
    speed_factor: float
    total: int
    prompt: str = ""
    state: str = "QUEUED"  # QUEUED | RUNNING | COMPLETED | CANCELLED | FAILED
    completed: int = 0
    failed: int = 0
    reused: int = 0
    error: str | None = None
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    total_tokens: int = 0
    rubric_version: int = RUBRIC_VERSION
    dataset_tasks: list[str] = field(default_factory=list)
    target_ids: list[int] = field(default_factory=list)
    results: list[dict[str, Any]] = field(default_factory=list)
    owner_pid: int = field(default_factory=os.getpid)
    cancel_event: threading.Event = field(default_factory=threading.Event, repr=False)

    def to_dict(self, *, include_results: bool = True) -> dict[str, Any]:
        pass_cnt = sum(1 for r in self.results if r.get("verdict") == "PASS")
        review_cnt = sum(1 for r in self.results if r.get("verdict") == "REVIEW")
        reject_cnt = sum(1 for r in self.results if r.get("verdict") == "REJECT")
        payload: dict[str, Any] = {
            "job_id": self.job_id,
            "dataset_id": self.dataset_id,
            "provider": self.provider,
            "model": self.model,
            "speed_factor": self.speed_factor,
            "prompt": self.prompt,
            "state": self.state,
            "total": self.total,
            "completed": self.completed,
            "failed": self.failed,
            "reused": self.reused,
            "progress": round(self.completed / max(1, self.total), 4),
            "counts": {"pass": pass_cnt, "review": review_cnt, "reject": reject_cnt},
            "total_tokens": self.total_tokens,
            "rubric_version": self.rubric_version,
            "dataset_tasks": list(self.dataset_tasks),
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "error": self.error,
        }
        if include_results:
            sorted_results = sorted(
                self.results,
                key=lambda r: (
                    0 if r.get("error") is None else 1,
                    r.get("overall_score") if isinstance(r.get("overall_score"), (int, float)) else 999,
                    r.get("episode_index", 0),
                ),
            )
            payload["target_ids"] = list(self.target_ids)
            payload["results"] = sorted_results
        return payload

    def to_disk_dict(self) -> dict[str, Any]:
        payload = self.to_dict(include_results=True)
        payload["owner_pid"] = self.owner_pid
        return payload

    @classmethod
    def from_disk_dict(cls, data: dict[str, Any]) -> AiReviewJob | None:
        if not isinstance(data, dict):
            return None
        job_id = _safe_job_id(str(data.get("job_id") or ""))
        dataset_id = str(data.get("dataset_id") or "").strip()
        if not job_id or not dataset_id:
            return None
        raw_results = data.get("results")
        results = [dict(r) for r in raw_results if isinstance(r, dict)] if isinstance(raw_results, list) else []
        try:
            speed = float(data.get("speed_factor") or 2.0)
        except (TypeError, ValueError):
            speed = 2.0
        try:
            total = max(0, int(data.get("total") or len(results)))
        except (TypeError, ValueError):
            total = len(results)
        try:
            completed = max(0, int(data.get("completed") if data.get("completed") is not None else len(results)))
        except (TypeError, ValueError):
            completed = len(results)
        try:
            failed = max(0, int(data.get("failed") or 0))
        except (TypeError, ValueError):
            failed = 0
        try:
            reused = max(0, int(data.get("reused") or 0))
        except (TypeError, ValueError):
            reused = 0
        raw_targets = data.get("target_ids")
        target_ids = (
            [int(x) for x in raw_targets if isinstance(x, int) and not isinstance(x, bool)]
            if isinstance(raw_targets, list)
            else []
        )
        raw_ds_tasks = data.get("dataset_tasks")
        dataset_tasks = (
            [str(x).strip() for x in raw_ds_tasks if str(x or "").strip()]
            if isinstance(raw_ds_tasks, list)
            else []
        )
        try:
            rubric_version = int(data.get("rubric_version") or 1)
        except (TypeError, ValueError):
            rubric_version = 1
        try:
            created_at = float(data.get("created_at") or 0.0)
            updated_at = float(data.get("updated_at") or created_at)
        except (TypeError, ValueError):
            created_at = 0.0
            updated_at = 0.0
        try:
            total_tokens = max(0, int(data.get("total_tokens") or 0))
        except (TypeError, ValueError):
            total_tokens = 0
        try:
            owner_pid = int(data.get("owner_pid") or 0)
        except (TypeError, ValueError):
            owner_pid = 0
        state = str(data.get("state") or "COMPLETED").upper()
        if state not in ("QUEUED", "RUNNING", "COMPLETED", "CANCELLED", "FAILED"):
            state = "COMPLETED"
        return cls(
            job_id=job_id,
            dataset_id=dataset_id,
            provider=str(data.get("provider") or "agy"),
            model=str(data.get("model") or DEFAULT_VLM_MODEL),
            speed_factor=speed,
            total=total,
            prompt=str(data.get("prompt") or ""),
            state=state,
            completed=completed,
            failed=failed,
            reused=reused,
            error=str(data["error"]) if data.get("error") is not None else None,
            created_at=created_at,
            updated_at=updated_at,
            total_tokens=total_tokens,
            rubric_version=rubric_version,
            dataset_tasks=dataset_tasks,
            target_ids=target_ids,
            results=results,
            owner_pid=owner_pid,
        )


class AiVideoReviewManager:
    """Manages asynchronous 2x video review jobs via AGY CLI or OpenAI-compatible VLM API."""

    def __init__(
        self,
        work_root: Path,
        state_root: Path | None = None,
        reviewer_fn=None,
    ) -> None:
        self._work_root = Path(work_root)
        self._state_root = (
            Path(state_root)
            if state_root is not None
            else (self._work_root / "state")
        )
        self._reviewer_fn = reviewer_fn
        self._lock = threading.Lock()
        self._persist_lock = threading.Lock()
        self._jobs: dict[str, AiReviewJob] = {}
        self._closed = False

    def _dataset_state_dir(self, dataset_id: str) -> Path:
        return self._state_root / _safe_dataset_key(dataset_id)

    def _job_state_path(self, dataset_id: str, job_id: str) -> Path | None:
        safe_id = _safe_job_id(job_id)
        if not safe_id:
            return None
        return self._dataset_state_dir(dataset_id) / f"{safe_id}.json"

    def _persist_snapshot(self, dataset_id: str, job_id: str, payload: dict[str, Any]) -> None:
        target = self._job_state_path(dataset_id, job_id)
        if target is None:
            return
        with self._persist_lock:
            tmp_path: Path | None = None
            try:
                target.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = target.parent / f".{target.name}.{os.getpid()}.{threading.get_ident()}.tmp"
                tmp_path.write_text(
                    json.dumps(payload, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
                os.replace(tmp_path, target)
            except OSError as exc:
                logger.warning("Failed to persist AI review job %s/%s: %s", dataset_id, job_id, exc)
                if tmp_path is not None:
                    try:
                        tmp_path.unlink(missing_ok=True)
                    except OSError:
                        pass

    def _persist_job(self, job: AiReviewJob) -> None:
        with self._lock:
            snapshot = job.to_disk_dict()
            dataset_id = job.dataset_id
            job_id = job.job_id
        self._persist_snapshot(dataset_id, job_id, snapshot)

    def _load_job_from_disk(self, dataset_id: str, job_id: str) -> AiReviewJob | None:
        path = self._job_state_path(dataset_id, job_id)
        if path is None or not path.is_file():
            return None
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        job = AiReviewJob.from_disk_dict(raw)
        if job is None or job.dataset_id != dataset_id:
            return None
        if job.state in ("QUEUED", "RUNNING"):
            if job.owner_pid == os.getpid() or not _pid_alive(job.owner_pid):
                job.state = "CANCELLED"
                if not job.error:
                    job.error = "服务已重启，审核任务在完成前中断，已保留此前完成的审核结果"
                job.updated_at = time.time()
                self._persist_snapshot(job.dataset_id, job.job_id, job.to_disk_dict())
        return job

    def _collect_reusable_results(
        self,
        *,
        dataset_id: str,
        provider: str,
        prompt: str,
        model: str,
        speed_factor: float,
    ) -> dict[int, dict[str, Any]]:
        norm_prompt = prompt.strip()
        combined: dict[str, tuple[float, float, list[dict[str, Any]]]] = {}
        with self._lock:
            for j in self._jobs.values():
                if (
                    j.dataset_id == dataset_id
                    and j.provider == provider
                    and j.prompt.strip() == norm_prompt
                    and j.model == model
                    and int(j.rubric_version) == RUBRIC_VERSION
                    and abs(float(j.speed_factor) - float(speed_factor)) < 1e-3
                ):
                    combined[j.job_id] = (j.updated_at, j.created_at, [dict(r) for r in j.results])

        ds_dir = self._dataset_state_dir(dataset_id)
        if ds_dir.is_dir():
            try:
                files = sorted(
                    ds_dir.glob("*.json"),
                    key=lambda p: p.stat().st_mtime if p.exists() else 0.0,
                    reverse=True,
                )
            except OSError:
                files = []
            for p in files:
                jid = p.stem
                if jid in combined:
                    continue
                disk_job = self._load_job_from_disk(dataset_id, jid)
                if (
                    disk_job is not None
                    and disk_job.provider == provider
                    and disk_job.prompt.strip() == norm_prompt
                    and disk_job.model == model
                    and int(disk_job.rubric_version) == RUBRIC_VERSION
                    and abs(float(disk_job.speed_factor) - float(speed_factor)) < 1e-3
                ):
                    combined[disk_job.job_id] = (
                        disk_job.updated_at,
                        disk_job.created_at,
                        [dict(r) for r in disk_job.results],
                    )

        ordered = sorted(
            combined.items(),
            key=lambda kv: (kv[1][0], kv[1][1]),
            reverse=True,
        )
        reusable: dict[int, dict[str, Any]] = {}
        for source_job_id, (_, _, items) in ordered:
            for item in items:
                eid = item.get("episode_index")
                if not isinstance(eid, int) or isinstance(eid, bool) or eid in reusable:
                    continue
                if item.get("error") is not None:
                    continue
                if item.get("overall_score") is None:
                    continue
                if item.get("verdict") not in ("PASS", "REVIEW", "REJECT"):
                    continue
                cloned = dict(item)
                cloned["cached"] = True
                cloned["cached_from_job"] = item.get("cached_from_job") or source_job_id
                reusable[eid] = cloned
        return reusable

    def public_config(self) -> dict[str, Any]:
        agy_bin = _find_agy()
        env_provider = os.environ.get("BODYPIPELINE_VLM_PROVIDER", "").strip().lower()
        if env_provider in VALID_PROVIDERS:
            default_provider = env_provider
        else:
            default_provider = "agy" if agy_bin else "openai"

        has_env_gemini_key = bool(
            (os.environ.get("BODYPIPELINE_GEMINI_API_KEY") or os.environ.get("GEMINI_API_KEY") or "").strip()
        )
        default_gemini_base_url = (
            os.environ.get("BODYPIPELINE_GEMINI_BASE_URL")
            or os.environ.get("GOOGLE_GEMINI_BASE_URL")
            or ""
        ).strip()

        return {
            "default_provider": default_provider,
            "agy_available": bool(agy_bin),
            "default_agy_model": os.environ.get("BODYPIPELINE_AGY_MODEL", DEFAULT_AGY_MODEL),
            "has_env_gemini_key": has_env_gemini_key,
            "default_gemini_base_url": default_gemini_base_url,
            "default_base_url": os.environ.get("BODYPIPELINE_VLM_BASE_URL", "https://api.openai.com/v1"),
            "default_model": os.environ.get("BODYPIPELINE_VLM_MODEL", DEFAULT_VLM_MODEL),
            "has_env_api_key": bool(os.environ.get("BODYPIPELINE_VLM_API_KEY", "").strip()),
            "default_speed_factor": 2.0,
            "default_prompt": DEFAULT_REVIEW_PROMPT,
        }

    def start_job(
        self,
        *,
        dataset_id: str,
        dataset_root: Path,
        excluded_episodes: list[int],
        prompt: str,
        provider: str | None = None,
        base_url: str | None = None,
        api_key: str | None = None,
        model: str | None = None,
        speed_factor: float = 2.0,
        max_episodes: int | None = None,
        concurrency: int = 2,
        reuse_cached: bool = True,
        target_episodes: list[int] | None = None,
    ) -> dict[str, Any]:
        raw_provider = (provider or "").strip().lower()
        if not raw_provider:
            env_provider = os.environ.get("BODYPIPELINE_VLM_PROVIDER", "").strip().lower()
            if env_provider in VALID_PROVIDERS:
                raw_provider = env_provider
            elif (base_url or "").strip() or (api_key or "").strip():
                raw_provider = "openai"
            elif _find_agy():
                raw_provider = "agy"
            else:
                raw_provider = "openai"

        if raw_provider not in VALID_PROVIDERS:
            raise ValueError(f"不支持的审核后端 provider={raw_provider!r}，可选: {', '.join(VALID_PROVIDERS)}")

        if not prompt.strip():
            raise ValueError("审核提示词不能为空")

        if raw_provider == "openai":
            resolved_base = (base_url or os.environ.get("BODYPIPELINE_VLM_BASE_URL") or "").strip()
            resolved_key = (api_key or os.environ.get("BODYPIPELINE_VLM_API_KEY") or "").strip()
            resolved_model = (model or os.environ.get("BODYPIPELINE_VLM_MODEL") or DEFAULT_VLM_MODEL).strip()
            if not resolved_base:
                raise ValueError("未配置 VLM API Base URL（请在界面填写或设置 BODYPIPELINE_VLM_BASE_URL）")
            if not resolved_key:
                raise ValueError("未配置 VLM API Key（请在界面填写或设置 BODYPIPELINE_VLM_API_KEY）")
        elif raw_provider == "agy_gemini":
            if self._reviewer_fn is None and not _find_agy():
                raise ValueError("服务端未安装 agy CLI，无法使用 AGY + Google API 模式")
            resolved_base = (
                base_url
                or os.environ.get("BODYPIPELINE_GEMINI_BASE_URL")
                or os.environ.get("GOOGLE_GEMINI_BASE_URL")
                or ""
            ).strip()
            resolved_key = (
                api_key
                or os.environ.get("BODYPIPELINE_GEMINI_API_KEY")
                or os.environ.get("GEMINI_API_KEY")
                or ""
            ).strip()
            resolved_model = ((model or "").strip() or os.environ.get("BODYPIPELINE_AGY_MODEL", DEFAULT_AGY_MODEL)).strip()
            if not resolved_key:
                raise ValueError("未配置 Google Gemini API Key（请在界面填写或设置 BODYPIPELINE_GEMINI_API_KEY）")
        else:  # agy subscription
            if self._reviewer_fn is None and not _find_agy():
                raise ValueError("服务端未安装 agy CLI，请先安装并登录 agy")
            resolved_base = ""
            resolved_key = ""
            resolved_model = ((model or "").strip() or os.environ.get("BODYPIPELINE_AGY_MODEL", DEFAULT_AGY_MODEL)).strip()

        info_path = dataset_root / "meta" / "info.json"
        if not info_path.is_file():
            raise ValueError("数据集缺少 meta/info.json")
        info = json.loads(info_path.read_text(encoding="utf-8"))
        total_eps = int(info.get("total_episodes", 0))
        fps = float(info.get("fps") or 30.0)
        cameras = _select_video_cameras(info)
        if not cameras:
            raise ValueError("数据集未检测到可用的视频视角通道")

        if target_episodes is not None and len(target_episodes) > 0:
            seen: set[int] = set()
            target_ids = []
            for x in target_episodes:
                if isinstance(x, int) and not isinstance(x, bool) and 0 <= x < total_eps and x not in seen:
                    seen.add(x)
                    target_ids.append(x)
        else:
            excluded_set = {int(x) for x in excluded_episodes if isinstance(x, int) and not isinstance(x, bool)}
            target_ids = [i for i in range(total_eps) if i not in excluded_set]
            if max_episodes is not None and max_episodes > 0 and len(target_ids) > max_episodes:
                step = len(target_ids) / max_episodes
                target_ids = [target_ids[min(len(target_ids) - 1, int(i * step))] for i in range(max_episodes)]

        if not target_ids:
            raise ValueError("当前没有可供 AI 审核的保留轨迹")

        effective_model = resolved_model or ("agy-default" if raw_provider.startswith("agy") else DEFAULT_VLM_MODEL)
        clamped_speed = max(0.5, min(4.0, float(speed_factor)))
        norm_prompt = prompt.strip()

        reused_items: list[dict[str, Any]] = []
        pending_ids: list[int] = list(target_ids)
        if reuse_cached:
            cached_map = self._collect_reusable_results(
                dataset_id=dataset_id,
                provider=raw_provider,
                prompt=norm_prompt,
                model=effective_model,
                speed_factor=clamped_speed,
            )
            reused_items = [cached_map[eid] for eid in target_ids if eid in cached_map]
            pending_ids = [eid for eid in target_ids if eid not in cached_map]

        ffmpeg_bin = _find_ffmpeg()
        if pending_ids and not ffmpeg_bin:
            raise ValueError("服务端未找到 ffmpeg，无法生成 2× 拼接视频")

        max_conc = 10
        effective_conc = max(1, min(max_conc, int(concurrency)))

        task_map = load_dataset_tasks(dataset_root)
        dataset_tasks = list(dict.fromkeys(task_map.values()))

        job_id = uuid.uuid4().hex[:12]
        job = AiReviewJob(
            job_id=job_id,
            dataset_id=dataset_id,
            provider=raw_provider,
            model=effective_model,
            speed_factor=clamped_speed,
            total=len(target_ids),
            prompt=norm_prompt,
            state="COMPLETED" if not pending_ids else "QUEUED",
            completed=len(reused_items),
            reused=len(reused_items),
            rubric_version=RUBRIC_VERSION,
            dataset_tasks=dataset_tasks,
            target_ids=list(target_ids),
            results=reused_items,
        )
        with self._lock:
            self._jobs[job_id] = job
            initial_snapshot = job.to_disk_dict()
        self._persist_snapshot(dataset_id, job_id, initial_snapshot)

        if not pending_ids:
            return job.to_dict()

        worker = threading.Thread(
            target=self._run_job,
            kwargs={
                "job": job,
                "dataset_root": dataset_root,
                "target_ids": pending_ids,
                "cameras": cameras,
                "fps": fps,
                "prompt": norm_prompt,
                "provider": raw_provider,
                "base_url": resolved_base,
                "api_key": resolved_key,
                "model": resolved_model,
                "concurrency": effective_conc,
                "ffmpeg_bin": ffmpeg_bin or "ffmpeg",
                "task_map": task_map,
            },
            daemon=True,
        )
        worker.start()
        return job.to_dict()

    def _run_job(
        self,
        *,
        job: AiReviewJob,
        dataset_root: Path,
        target_ids: list[int],
        cameras: list[str],
        fps: float,
        prompt: str,
        provider: str,
        base_url: str,
        api_key: str,
        model: str,
        concurrency: int,
        ffmpeg_bin: str,
        task_map: dict[int, str] | None = None,
    ) -> None:
        job_dir = self._work_root / f"review-{job.job_id}"
        try:
            with self._lock:
                job.state = "RUNNING"
                job.updated_at = time.time()
            self._persist_job(job)
            ep_rows = _load_episode_meta_rows(dataset_root)

            def _eval_one(eid: int) -> dict[str, Any]:
                if job.cancel_event.is_set() or self._closed:
                    return {"episode_index": eid, "cancelled": True}
                row = ep_rows.get(eid)
                if not row:
                    return {
                        "episode_index": eid,
                        "overall_score": None,
                        "verdict": "ERROR",
                        "error": "缺少 episode 视频元数据",
                    }
                ep_work_dir = job_dir / f"ep_{eid:05d}"
                clip_path = ep_work_dir / f"ep_{eid:05d}.mp4"
                try:
                    _, dur_s = build_composite_clip(
                        dataset_root=dataset_root,
                        ep_row=row,
                        cameras=cameras,
                        fps=fps,
                        speed_factor=job.speed_factor,
                        out_path=clip_path,
                        ffmpeg_bin=ffmpeg_bin,
                    )
                    task_instruction = _resolve_episode_task(row, task_map or {})
                    if self._reviewer_fn is not None:
                        parsed, usage = self._reviewer_fn(
                            video_path=clip_path,
                            episode_index=eid,
                            duration_s=dur_s,
                            speed_factor=job.speed_factor,
                            cameras=cameras,
                            prompt=prompt,
                            task_instruction=task_instruction,
                            provider=provider,
                            base_url=base_url,
                            api_key=api_key,
                            model=model,
                        )
                    elif provider in ("agy", "agy_gemini"):
                        parsed, usage = call_agy_video_review(
                            video_path=clip_path,
                            episode_index=eid,
                            duration_s=dur_s,
                            speed_factor=job.speed_factor,
                            cameras=cameras,
                            prompt=prompt,
                            task_instruction=task_instruction,
                            provider=provider,
                            base_url=base_url,
                            api_key=api_key,
                            model=model,
                        )
                    else:
                        parsed, usage = call_openai_video_review(
                            video_path=clip_path,
                            episode_index=eid,
                            duration_s=dur_s,
                            speed_factor=job.speed_factor,
                            cameras=cameras,
                            prompt=prompt,
                            task_instruction=task_instruction,
                            base_url=base_url,
                            api_key=api_key,
                            model=model,
                        )
                    item_out: dict[str, Any] = {
                        "episode_index": eid,
                        "duration_s": round(dur_s, 1),
                        "overall_score": parsed["overall_score"],
                        "verdict": parsed["verdict"],
                        "scores": parsed["scores"],
                        "key_observations": parsed["key_observations"],
                        "summary": parsed["summary"],
                        "tokens": usage.get("total_tokens", 0),
                        "error": None,
                    }
                    if task_instruction:
                        item_out["task"] = task_instruction
                    if "score_max" in parsed:
                        item_out["score_max"] = parsed["score_max"]
                    if "redlines" in parsed:
                        item_out["redlines"] = parsed["redlines"]
                    if "rubric_version" in parsed:
                        item_out["rubric_version"] = parsed["rubric_version"]
                    return item_out
                except Exception as exc:
                    return {
                        "episode_index": eid,
                        "overall_score": None,
                        "verdict": "ERROR",
                        "scores": {},
                        "key_observations": [],
                        "summary": "",
                        "tokens": 0,
                        "error": str(exc),
                    }
                finally:
                    shutil.rmtree(ep_work_dir, ignore_errors=True)

            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                futures = [pool.submit(_eval_one, eid) for eid in target_ids]
                for fut in futures:
                    item = fut.result()
                    if item.get("cancelled"):
                        continue
                    with self._lock:
                        job.results.append(item)
                        job.completed += 1
                        if item.get("error"):
                            job.failed += 1
                        job.total_tokens += int(item.get("tokens") or 0)
                        job.updated_at = time.time()
                    self._persist_job(job)

            with self._lock:
                job.state = "CANCELLED" if job.cancel_event.is_set() else "COMPLETED"
                job.updated_at = time.time()
            self._persist_job(job)
        except Exception as exc:
            with self._lock:
                job.state = "FAILED"
                job.error = str(exc)
                job.updated_at = time.time()
            self._persist_job(job)
        finally:
            shutil.rmtree(job_dir, ignore_errors=True)

    def get_job(self, dataset_id: str, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is not None and job.dataset_id == dataset_id:
                return job.to_dict(include_results=True)
        disk_job = self._load_job_from_disk(dataset_id, job_id)
        if disk_job is None:
            return None
        return disk_job.to_dict(include_results=True)

    def list_jobs(self, dataset_id: str, *, limit: int = 25) -> dict[str, Any]:
        combined: dict[str, AiReviewJob] = {}
        with self._lock:
            for j in self._jobs.values():
                if j.dataset_id == dataset_id:
                    combined[j.job_id] = j

        ds_dir = self._dataset_state_dir(dataset_id)
        if ds_dir.is_dir():
            try:
                entries = sorted(
                    ds_dir.glob("*.json"),
                    key=lambda p: p.stat().st_mtime if p.exists() else 0.0,
                    reverse=True,
                )
            except OSError:
                entries = []
            for p in entries:
                jid = p.stem
                if jid in combined:
                    continue
                disk_job = self._load_job_from_disk(dataset_id, jid)
                if disk_job is not None:
                    combined[disk_job.job_id] = disk_job

        ordered = sorted(
            combined.values(),
            key=lambda j: (j.created_at, j.updated_at),
            reverse=True,
        )[: max(1, int(limit))]

        with self._lock:
            latest = ordered[0].to_dict(include_results=True) if ordered else None
            history = [j.to_dict(include_results=False) for j in ordered]
        return {"latest": latest, "history": history}

    def cancel_job(self, dataset_id: str, job_id: str) -> dict[str, Any] | None:
        snapshot: dict[str, Any] | None = None
        result: dict[str, Any] | None = None
        with self._lock:
            job = self._jobs.get(job_id)
            if job is not None and job.dataset_id == dataset_id:
                job.cancel_event.set()
                if job.state in ("QUEUED", "RUNNING"):
                    job.state = "CANCELLED"
                    job.updated_at = time.time()
                snapshot = job.to_disk_dict()
                result = job.to_dict(include_results=True)
        if snapshot is not None:
            self._persist_snapshot(dataset_id, job_id, snapshot)
            return result
        disk_job = self._load_job_from_disk(dataset_id, job_id)
        if disk_job is None:
            return None
        return disk_job.to_dict(include_results=True)

    def close(self) -> None:
        self._closed = True
        snapshots: list[tuple[str, str, dict[str, Any]]] = []
        with self._lock:
            for job in self._jobs.values():
                job.cancel_event.set()
                if job.state in ("QUEUED", "RUNNING"):
                    job.state = "CANCELLED"
                    if not job.error:
                        job.error = "服务关闭，审核任务已停止并保存已完成结果"
                    job.updated_at = time.time()
                    snapshots.append((job.dataset_id, job.job_id, job.to_disk_dict()))
        for dataset_id, job_id, snap in snapshots:
            self._persist_snapshot(dataset_id, job_id, snap)
