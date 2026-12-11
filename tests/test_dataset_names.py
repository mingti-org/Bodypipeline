import threading
from types import SimpleNamespace

from pipeline.client.inference import InferenceService
from pipeline.shared.core import Store


def service_for(root):
    service = object.__new__(InferenceService)
    service.lock = threading.RLock()
    service.capture = SimpleNamespace(store=Store(root / "state"))
    service.dataset_names = {"rollout": None, "dagger": None}
    service.dagger_named_at = None
    return service


def test_dataset_names_persist_and_scope_dagger_episodes(tmp_path):
    service = service_for(tmp_path)
    service.remember_dataset_name("rollout", " My Rollout ")
    service.remember_dataset_name("dagger", "My DAgger")
    since = service.dagger_named_at

    stored = Store(tmp_path / "state").get("inference", "dataset_names")
    assert stored == {"rollout": "My Rollout", "dagger": "My DAgger", "dagger_since": since}
    # Episodes already running when the operator typed the name keep their
    # previous automatic name; only later corrections adopt the custom one.
    assert service.dagger_dataset_name(since - 30) is None
    assert service.dagger_dataset_name(since + 30) == "My DAgger"
    assert service.dagger_dataset_name() == "My DAgger"

    reloaded = service_for(tmp_path)
    names, restored_since = InferenceService._load_dataset_names(reloaded)
    assert names == {"rollout": "My Rollout", "dagger": "My DAgger"}
    assert restored_since == since

    service.remember_dataset_name("rollout", "")
    assert service.dataset_names["rollout"] is None
    assert "rollout" not in Store(tmp_path / "state").get("inference", "dataset_names")
