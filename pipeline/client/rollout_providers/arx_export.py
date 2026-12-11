"""Export ARX observations and align selected VLA targets to recorded frames."""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import tempfile
from pathlib import Path

import h5py
import numpy as np

from pipeline.client.capture_sources.arx_raw import convert_raw
from pipeline.client.trace_sources.enactive_arx import finite, vector
from pipeline.shared.arx import DIMENSIONS, ROLLOUT_VLA_ACTION, validate_capture
from pipeline.shared.core import DomainError, ProcessLock, atomic_json, digest, fsync_dir


def apply_vla_actions(handle, timeline, journal, episode, segments):
    """Use selected VLA targets only during their acknowledged execution."""
    actions = handle["action"][:]
    valid = np.zeros(len(timeline), dtype=bool)
    excluded = np.zeros(len(timeline), dtype=bool)
    for segment in segments:
        if segment["boundary_source"] == "executor_control_applied" and segment["mode"] != "policy":
            excluded[segment["frame_from"]:segment["frame_to_exclusive"]] = True
    start = episode["started_monotonic"]
    end = episode["segments"][-1]["ended_monotonic"] if episode.get("segments") else timeline[-1]
    previous_end = start
    if journal.is_file() and journal.resolve() == journal:
        with journal.open("rb") as stream:
            for line in stream:
                item = json.loads(line)
                event = item["event"]
                if event["kind"] != "action_executed" or (item.get("runtime") or {}).get("rlt_leased"):
                    continue
                execution = event.get("execution") or {}
                target = vector(event.get("target"), DIMENSIONS)
                first, last = execution.get("started_at"), execution.get("completed_at")
                if (target is None or execution.get("ok") is not True
                        or execution.get("executed_steps") != 1
                        or target != vector(execution.get("last_joint_target"), DIMENSIONS)
                        or not finite(first) or not finite(last)
                        or not start <= first < last <= end or first < previous_end):
                    continue
                a, b = np.searchsorted(timeline, (first, last), side="left")
                actions[a:b] = target
                valid[a:b] = True
                previous_end = last
    valid &= ~excluded
    actions[~valid] = handle["observations/qpos"][:][~valid]
    handle["action"][:] = actions
    handle.create_dataset("action_valid", data=valid)
    handle.attrs["rollout_action_source"] = ROLLOUT_VLA_ACTION


def export_hdf5(source, candidate, episode, capture_id, metadata, frames, fresh):
    profile = episode["profile"]
    if fresh:
        convert_raw(source, candidate, profile, destination_metadata={
            "session_id": capture_id, "instruction": episode["prompt"],
        })
    with h5py.File(candidate, "r+" if fresh else "r") as handle:
        if handle.attrs["session_id"] != capture_id or handle.attrs["task"] != episode["prompt"]:
            raise DomainError("转换输出与目标采集会话不匹配")
        timeline = np.asarray(handle["timestamps/monotonic"], dtype=np.float64)
        segments = []
        for segment in episode.get("segments", []):
            start, end = segment["started_monotonic"], segment["ended_monotonic"]
            if end is None or end < start:
                raise DomainError("已封存 Rollout 的控制来源边界无效")
            a, b = np.searchsorted(timeline, (start, end), side="left")
            segments.append({**segment, "frame_from": int(a), "frame_to_exclusive": int(b)})
        if fresh:
            handle.attrs["rollout_operation"] = str(episode.get("operation", "start"))
            handle.attrs["control_source_segments"] = json.dumps(segments, ensure_ascii=False)
            handle.attrs["full_trajectory"] = True
            if metadata.get("rollout_vla_journal"):
                journal = source.with_name("executor-events.jsonl")
                apply_vla_actions(handle, timeline, journal, episode, segments)
        validated = validate_capture(handle, profile)
        if validated["frames"] != frames:
            raise DomainError("转换未保留全部主相机帧")
        return segments, json.loads(handle.attrs["raw_alignment_report"]), validated.get("action_valid")


def export(request):
    source, output = Path(request["source"]), Path(request["output"])
    if source.resolve() != source or output.resolve() != output:
        raise DomainError("Rollout 转换不接受符号链接")
    with sqlite3.connect(f"{source.as_uri()}?mode=ro", uri=True) as connection:
        metadata = {k: json.loads(v) for k, v in connection.execute("SELECT key,value FROM metadata")}
        frames = connection.execute("SELECT COUNT(*) FROM samples WHERE stream='head'").fetchone()[0]
    episode = request["episode"]
    profile = episode["profile"]
    if (metadata.get("episode_id") != episode["id"] or not metadata.get("complete")
            or metadata.get("error") or digest(metadata.get("profile")) != digest(profile)):
        raise DomainError("Rollout 原始记录未完整结束或与会话/Profile 不匹配")
    output.parent.mkdir(parents=True, exist_ok=True)
    lock = ProcessLock(output.parent / "rollout-conversion.lock")
    try:
        with tempfile.TemporaryDirectory(prefix=f".{output.name}.", dir=output.parent) as staging:
            fresh = not output.exists()
            candidate = Path(staging) / output.name if fresh else output
            segments, alignment, action_valid = export_hdf5(
                source, candidate, episode, request["capture_id"], metadata, frames, fresh,
            )
            if fresh:
                with candidate.open("rb") as stream:
                    os.fsync(stream.fileno())
                os.replace(candidate, output)
                fsync_dir(output.parent)
        provenance = {"schema": "bodypipeline.rollout.provenance.v1", "episode_id": episode["id"],
                      "operation": episode.get("operation", "start"),
                      "checkpoint": episode.get("checkpoint_path"), "backend": episode.get("backend"),
                      "instruction": episode["prompt"], "execution_horizon": episode.get("execution_horizon"),
                      "inference_rtc": episode.get("inference_rtc", False),
                      "training_rtc": episode.get("training_rtc", False),
                      "rtc_mode": episode.get("rtc_mode", "inference_guidance" if episode.get("inference_rtc") else "off"),
                      "result_at_export": episode.get("result", "unknown"), "assisted": episode.get("assisted", False),
                      "segments": segments, "frames": frames, "full_trajectory": True,
                      "action_definition": (ROLLOUT_VLA_ACTION if action_valid is not None
                                            else "capture_profile_direct_teaching_measured_position"),
                      "filtered_frames": 0}
        if action_valid is not None:
            provenance["action_valid_frames"] = int(action_valid.sum())
        result = {"complete": True, "capture_id": request["capture_id"], "rollout_id": episode["id"],
                  "frames": frames, "size_bytes": output.stat().st_size,
                  "alignment": alignment, "rollout_metadata": provenance}
        atomic_json(Path(request["result_path"]), result)
        return result
    finally:
        lock.release()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("request")
    args = parser.parse_args()
    os.nice(10)
    export(json.loads(Path(args.request).read_text()))


if __name__ == "__main__":
    main()
