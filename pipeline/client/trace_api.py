"""Authenticated, read-only trace archive transport shared by Client views."""

import asyncio

from fastapi import Query, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse

from pipeline.shared.core import DomainError


def mount_trace_api(app, trace, stopping, *, base, stream_path):
    @app.get(base)
    def trace_status():
        return trace.status()

    @app.get(base + "/{run_id}/samples")
    def trace_samples(
        run_id: str,
        after: int = Query(0, ge=0),
        limit: int = Query(1000, ge=1, le=3000),
    ):
        return trace.samples(run_id, after, limit)

    @app.get(base + "/{run_id}/overview")
    def trace_overview(run_id: str):
        return trace.overview(run_id)

    @app.get(base + "/{run_id}/download")
    def trace_download(run_id: str):
        trace.run(run_id)
        return StreamingResponse(
            trace.export(run_id),
            media_type="application/x-ndjson",
            headers={
                "Content-Disposition": f'attachment; filename="trace-{run_id}.jsonl"'
            },
        )

    @app.websocket(stream_path)
    async def trace_stream(socket: WebSocket):
        if not app.state.authorize_websocket(socket):
            await socket.close(code=1008)
            return
        try:
            after = max(0, int(socket.query_params.get("after", "0")))
        except ValueError:
            await socket.close(code=1008)
            return
        requested = socket.query_params.get("run_id")
        if requested:
            try:
                trace.run(requested)
            except DomainError:
                await socket.close(code=1008)
                return
        await socket.accept()
        previous = requested or socket.query_params.get("cursor_run")
        try:
            while not stopping.is_set():
                if not app.state.authorize_websocket(socket):
                    await socket.close(code=1008)
                    return
                state = await asyncio.to_thread(trace.status)
                run_id = requested or (state.get("current") or {}).get("id")
                if run_id != previous:
                    after = (
                        max(0, (state.get("current") or {}).get("count", 0) - 2400)
                        if not requested
                        else 0
                    )
                    previous = run_id
                batch = (
                    await asyncio.to_thread(trace.samples, run_id, after, 1000)
                    if run_id
                    else {"samples": [], "next": 0}
                )
                await asyncio.wait_for(
                    socket.send_json({"type": "trace", "status": state, **batch}),
                    timeout=5,
                )
                after = batch["next"]
                try:
                    # Detect disconnects even while there are no samples. There
                    # are no control messages on this read-only stream.
                    await asyncio.wait_for(socket.receive_text(), timeout=0.2)
                except asyncio.TimeoutError:
                    pass
        except (WebSocketDisconnect, RuntimeError, asyncio.TimeoutError):
            return
