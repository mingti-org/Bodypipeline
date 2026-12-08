"""Report conversion work completed by the pinned LeTools backends."""

from __future__ import annotations

import json
import runpy
import sys
import threading
from pathlib import Path

PREFIX = b"BODYPIPELINE_CONVERT_PROGRESS "

STAGES = {
    "source": "读取源数据",
    "data": "写入数据",
    "video_plan": "准备视频",
    "finalize": "校验与发布",
}


def progress_stage(line):
    try:
        event = json.loads(line.removeprefix(PREFIX))
        phase = event["stage"]
        if phase == "video":
            completed, total = event["completed"], event["total"]
            if (
                type(completed) is int
                and type(total) is int
                and 0 <= completed <= total
            ):
                return f"处理视频 · 已完成 {completed}/{total} 条相机视频片段"
        return STAGES.get(phase)
    except (AttributeError, KeyError, TypeError, ValueError):
        return None


def progress_command(args, executable):
    python = Path(executable).absolute().with_name("python")
    if not python.is_file():
        return args
    if args[0] == executable and args[1:2] == ["convert"]:
        with Path(executable).open("rb") as script:
            first_line = script.readline(512)
        if not first_line.startswith(b"#!") or b"python" not in first_line:
            return args
        entry = args
    elif args[:1] == [str(python)] and args[1:2] and Path(args[1]).suffix == ".py":
        entry = args[1:]
    else:
        return args
    return [str(python), str(Path(__file__).resolve()), *entry]


def instrument():
    from letools import _media_executor as media
    from letools.backends import LeRobotV21Backend, LeRobotV30Backend
    from letools.telemetry import StageRecorder

    lock = threading.Lock()
    completed = total = 0
    started_video = False

    def report(stage, **counts):
        message = json.dumps({"stage": stage, **counts})
        print(PREFIX.decode("ascii") + message, flush=True)

    def observe_write(write):
        def wrapped(backend, source, destination, config, recorder):
            nonlocal total
            total = len(source.episodes) * len(source.metadata.video_keys)
            report("data")
            return write(backend, source, destination, config, recorder)

        return wrapped

    def observe_executor(executor):
        class ObservedExecutor(executor):
            def submit(self, fn, job):
                nonlocal started_video
                with lock:
                    if not started_video:
                        started_video = True
                        report("video", completed=0, total=total)
                # ProcessPoolExecutor.map submits batches of argument tuples.
                jobs = [args[0] for args in job] if isinstance(job, tuple) else [job]
                count = sum(
                    len(item.inputs)
                    if isinstance(item, media.GroupMediaJob)
                    else len(item.outputs)
                    for item in jobs
                )

                def finished(future):
                    nonlocal completed
                    if future.cancelled() or future.exception() is not None:
                        return
                    with lock:
                        completed += count
                        report("video", completed=completed, total=total)

                future = super().submit(fn, job)
                future.add_done_callback(finished)
                return future

        return ObservedExecutor

    add = StageRecorder.add

    def record(recorder, name, elapsed, **counters):
        add(recorder, name, elapsed, **counters)
        if name == "data_execute" and total:
            report("video_plan")
        elif name == "metadata_finalize":
            report("finalize")

    LeRobotV21Backend.write = observe_write(LeRobotV21Backend.write)
    LeRobotV30Backend.write = observe_write(LeRobotV30Backend.write)
    media.ThreadPoolExecutor = observe_executor(media.ThreadPoolExecutor)
    media.ProcessPoolExecutor = observe_executor(media.ProcessPoolExecutor)
    StageRecorder.add = record
    report("source")


if __name__ == "__main__":
    entrypoint = Path(sys.argv[1])
    sys.argv = sys.argv[1:]
    sys.path.insert(0, str(entrypoint.parent))
    instrument()
    runpy.run_path(str(entrypoint), run_name="__main__")
