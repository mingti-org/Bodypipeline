import threading
from types import SimpleNamespace

import pytest
from test_shared_arm_controls import arm as shared_arm_fixture

from pipeline.client.inference_backends import InferenceBackends
from pipeline.shared.core import DomainError

arm = shared_arm_fixture


@pytest.fixture
def recovery(arm, tmp_path):
    native = {
        "connected": False,
        "inference_active": False,
        "arm_prepare_supported": True,
        "arm_state": "unknown",
    }
    behavior = {"startup_fails": False, "stop_fails": False, "supported": True}

    def reconnect():
        arm.calls.append(("recover_control",))
        if behavior["startup_fails"]:
            raise DomainError("control startup failed", 503)
        native["connected"] = True

    def stop():
        arm.calls.append(("stop_ack",))
        if behavior["stop_fails"]:
            raise DomainError("stop not acknowledged", 503)
        native["inference_active"] = False

    provider = SimpleNamespace(
        status=lambda: dict(native),
        supports_control_recovery=lambda: behavior["supported"],
        recover_control_connection=reconnect,
        quiesce=stop,
    )
    router = InferenceBackends.__new__(InferenceBackends)
    router.lock = threading.RLock()
    router.operation = None
    router.config = {"backends": {}}
    router.selected = "enactive"
    router.providers = {"enactive": provider}
    router.last_active = {"enactive": True}
    router.activity_path = tmp_path / "inference-activity.json"
    arm.service.inference = router
    arm.capture.adapter.joints = lambda: {"ready": False}
    return SimpleNamespace(
        arm=arm, router=router, native=native, behavior=behavior, provider=provider
    )


def test_reboot_with_no_feedback_keeps_enable_recovery_available(recovery):
    r = recovery
    status = r.arm.service.status()
    assert status["enable_recovery"] and not status["feedback_ready"]
    assert status["actions"]["enable"]["enabled"]
    assert not status["actions"]["prepare"]["enabled"]
    assert not status["actions"]["reset"]["enabled"]
    assert r.router.last_active["enactive"] is True
    assert (
        r.arm.calls == []
    )  # Reading status never launches a service or clears uncertainty.
    assert r.arm.service.run("enable", {"request_id": "recovery-test"})["enabled"]
    assert r.arm.calls == [("recover_control",), ("stop_ack",), ("enable", "capture")]
    assert r.router.last_active["enactive"] is False
    assert r.arm.capture.store.all("capture") == []


@pytest.mark.parametrize("failure", ["startup_fails", "stop_fails"])
def test_failed_recovery_never_enables_hardware(recovery, failure):
    r = recovery
    r.behavior[failure] = True
    with pytest.raises(DomainError):
        r.arm.service.run("enable")
    assert not any(call[0] == "enable" for call in r.arm.calls)
    assert r.router.last_active["enactive"] is True
    assert r.router.operation is None
    assert r.arm.service.last_operation["state"] == "FAILED"


def test_live_execution_is_not_misclassified_as_recovery(recovery):
    r = recovery
    r.native.update(connected=True, inference_active=True)
    status = r.arm.service.status()
    assert not status["enable_recovery"]
    assert not status["actions"]["enable"]["enabled"]
    with pytest.raises(DomainError):
        r.arm.service.run("enable")
    assert r.arm.calls == []


def test_unowned_offline_service_without_recovery_stays_blocked(recovery):
    r = recovery
    r.behavior["supported"] = False
    assert not r.arm.service.status()["actions"]["enable"]["enabled"]
    with pytest.raises(DomainError):
        r.router.quiesce_for_enable()
    assert r.arm.calls == [] and r.router.last_active["enactive"]


@pytest.mark.parametrize("owner", ["rollout", "replay", "capture"])
def test_recovery_cannot_bypass_other_task_ownership(recovery, owner):
    r = recovery
    if owner == "rollout":
        r.arm.rollouts.current = {"id": "active"}
    elif owner == "replay":
        r.arm.replay.row["state"] = "RUNNING"
    else:
        r.arm.capture.store.put(
            "capture", "active", {"id": "active", "state": "RECORDING"}
        )
    assert not r.arm.service.status()["actions"]["enable"]["enabled"]
    with pytest.raises(DomainError):
        r.arm.service.run("enable")
    assert r.arm.calls == []


def test_unselected_offline_owner_is_recovered_before_enable(recovery):
    r = recovery
    r.router.providers["phyai"] = r.provider
    r.router.providers["enactive"] = SimpleNamespace(
        status=lambda: {"connected": False, "inference_active": False}
    )
    r.router.last_active = {"enactive": False, "phyai": True}
    status = r.arm.service.status()
    assert status["actions"]["enable"]["enabled"] and status["enable_recovery"]
    assert not status["actions"]["prepare"]["enabled"]
    r.arm.service.run("enable")
    assert r.arm.calls == [("recover_control",), ("stop_ack",), ("enable", "capture")]
    assert r.router.last_active["phyai"] is False


def test_connected_idle_enable_does_not_load_or_restart_any_service(recovery):
    r = recovery
    r.native.update(connected=True, inference_active=False)
    assert not r.arm.service.status()["enable_recovery"]
    r.arm.service.run("enable")
    assert r.arm.calls == [("stop_ack",), ("enable", "capture")]
