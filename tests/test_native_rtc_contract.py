"""Opt-in cross-repository test against the real Enactive HTTP control adapter.

Set ENACTIVE_RTC_TEST_ROOT and ENACTIVE_RTC_TEST_PYTHON to an Enactive checkout
and its Python. Only a fake backend is constructed; no ROS/model is launched.
"""
import json
import os
from pathlib import Path
import subprocess

import httpx
import pytest
from fastapi.testclient import TestClient
from test_inference_workspace import connected_app
from pipeline.shared.core import DomainError

FIXTURE = """
import json,sys,threading,time
from pathlib import Path
from test_arx_dagger import make_session
from enactive.dagger.arx_session import serve_controls
s,b,r,c=make_session(Path(sys.argv[1]))
s.dagger_active=False
s.suspended=True
s.policy.health_status=lambda: (False,"test model offline")
s._publish_state()
server=serve_controls(c,host="127.0.0.1",port=0)
stop=threading.Event()
def loop():
 while not stop.wait(.005):
  s.tick()
worker=threading.Thread(target=loop)
worker.start()
print(json.dumps({"port":server.server_port}),flush=True)
sys.stdin.readline()
stop.set();worker.join()
server.shutdown();server.server_close()
print(json.dumps({"events":b.events,"observations":b.index}),flush=True)
s.close()
"""


def test_client_modes_and_horizon_round_trip_to_native_executor(settings_factory, monkeypatch, tmp_path):
    root = os.environ.get("ENACTIVE_RTC_TEST_ROOT")
    python = os.environ.get("ENACTIVE_RTC_TEST_PYTHON")
    if not root or not python:
        pytest.skip("explicit Enactive CPU test runtime not configured")
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([root, str(Path(root) / "tools/ci")]),
           "CUDA_VISIBLE_DEVICES": "", "NO_ALBUMENTATIONS_UPDATE": "1"}
    child = subprocess.Popen([python, "-u", "-c", FIXTURE, str(tmp_path)],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             text=True, env=env, cwd=root)
    real = httpx.Client(trust_env=False, timeout=5)
    try:
        line = child.stdout.readline()
        assert line, child.stderr.read()
        endpoint = "http://127.0.0.1:" + str(json.loads(line)["port"])
        app, _, _ = connected_app(settings_factory)
        service = app.state.inference
        service.urls = {"inference":endpoint, "dagger":endpoint, "stage2":""}
        monkeypatch.setattr(service, "_policy_health", lambda: None)
        def call(method, url, body=None):
            if not url.startswith(endpoint):
                raise DomainError("test model offline", 503)
            response = real.request(method, url, json=body)
            if response.status_code >= 400:
                raise DomainError(response.text, response.status_code)
            return response.json()
        monkeypatch.setattr(service, "call", call)
        checkpoint = tmp_path / "trained"
        checkpoint.mkdir()
        (checkpoint / "config.json").write_text(json.dumps({"dit_config":{"generator_cfg":{
            "pi0_use_training_rtc":True, "rtc_train_max_delay":5}}}))
        with TestClient(app, headers={"Authorization":"Bearer "+app.state.service.settings.token}) as client:
            initial = client.get("/api/inference/status").json()
            assert initial["inference_rtc"]["capabilities_reported"]
            assert initial["inference_rtc"]["supported"]
            assert initial["inference_rtc"]["training_supported"]
            for route, body, mode, horizon in [
                ("/api/inference/rtc", {"enabled":True}, "inference_guidance", 10),
                ("/api/inference/training-rtc", {"enabled":True,"checkpoint_path":str(checkpoint)}, "training_prefix", 6),
                ("/api/inference/training-rtc", {"enabled":False}, "off", 8),
            ]:
                toggle = client.post(route, json=body)
                assert toggle.status_code == 200, toggle.text
                reply = client.post("/api/inference/settings", json={"execution_horizon":horizon})
                assert reply.status_code == 200, reply.text
                row = reply.json()
                assert row["execution_horizon"] == horizon
                assert row["inference_rtc"]["executor_mode"] == mode
                assert not row["inference_rtc"]["active"]  # policy is intentionally offline
        child.stdin.write("quit\n"); child.stdin.flush()
        summary = json.loads(child.stdout.readline())
        assert summary == {"events":[], "observations":0}
        assert child.wait(timeout=10) == 0
    finally:
        real.close()
        if child.poll() is None:
            child.terminate()
            child.wait(timeout=10)
