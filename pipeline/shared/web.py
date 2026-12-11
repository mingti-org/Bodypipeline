from pathlib import Path
from urllib.parse import urlencode

from fastapi.responses import FileResponse, RedirectResponse

ASSETS = Path(__file__).resolve().parents[1] / "web"
BASE_ASSETS = {"app.js", "style.css", "client-replay.js", "client-inference.js", "client-video.js", "client-inference-layout.css"}
BASE_ASSETS.update({'THREE-LICENSE.txt', 'three.core.min.js', 'robot-kinematics.js', 'client-trajectory.css', 'OrbitControls.js', 'client-trajectory.js', 'robot-scene.js', 'three.module.min.js'})
BASE_ASSETS.update({"client-trace.js", "client-trace.css", "trace-scene.js"})
BASE_ASSETS.update({"client-rollout.js", "client-rollout.css"})
BASE_ASSETS.add("client-inference-tabs.js")
BASE_ASSETS.add("client-loss.js")
BASE_ASSETS.update({"arclient.css", "arclient-mark.svg", "arclient-cover.png"})
BASE_ASSETS.update({"client-robot-controls.js", "client-robot-controls.css"})
REPORT_ASSETS = {"report.js", "report.css"}


def mount_ui(app, *, report=False, replay=False):
    @app.get("/")
    def index():
        return FileResponse(ASSETS / "index.html")

    if report:

        @app.get("/report")
        @app.get("/report/{job_id}")
        def report_page(job_id: str | None = None):
            return FileResponse(ASSETS / "report.html")

    if replay:

        @app.get("/replay")
        def replay_page(capture: str | None = None):
            query = "?" + urlencode({"capture": capture}) if capture else ""
            return RedirectResponse("/#replay" + query, status_code=307)

    @app.get("/assets/{name}")
    def asset(name: str):
        allowed = BASE_ASSETS | (REPORT_ASSETS if report else set())
        if name not in allowed:
            from .core import DomainError

            raise DomainError("文件不存在", 404)
        return FileResponse(ASSETS / name)
