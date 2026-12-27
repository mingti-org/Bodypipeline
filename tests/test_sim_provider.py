import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from pipeline.server.app import create_app
from pipeline.server.providers import provider_ids
from pipeline.server.providers.registry import RuntimeCatalog
from pipeline.server.providers.sim import SimProvider
from pipeline.shared.config import Settings
from pipeline.shared.core import DomainError, digest

PROFILE = json.loads(Path("configs/sim-sarm-v1.json").read_text())


def admin(settings):
    return {"Authorization": "Bearer " + settings.token}


def sim_settings(settings_factory, **overrides):
    values = {
        "profiles": {
            "sim_sarm": {
                "provider": "sim",
                "profile_path": "configs/sim-sarm-v1.json",
                "raw_formats": ["lerobot_v3.0", "lerobot_v2.1"],
            }
        },
        "default_profile": "sim_sarm",
        **overrides,
    }
    return settings_factory("server", **values)


def test_sim_provider_is_registered_and_profile_is_explicit():
    assert "sim" in provider_ids()
    provider = SimProvider()
    provider.validate_profile(PROFILE)
    assert provider.profile_blockers(PROFILE) == []
    assert provider.conversion_capabilities(PROFILE) == {}
    assert provider.lineage_metadata(PROFILE)["feature_schema_id"] == (
        "sim-sarm-joint-target-rgb-wrench-v1"
    )
    assert provider.annotation_context(PROFILE)["rig"] == "simulation"


def test_sim_profile_rejects_unknown_robot_and_mismatched_schema():
    provider = SimProvider()
    with pytest.raises(DomainError):
        provider.validate_profile({**PROFILE, "robot_type": "agilex_aloha"})
    with pytest.raises(DomainError):
        provider.validate_profile({**PROFILE, "feature_schema_id": "unknown"})
    with pytest.raises(DomainError):
        provider.validate_profile({**PROFILE, "control_mode": "teleoperation"})
    with pytest.raises(DomainError):
        provider.validate_profile(
            {**PROFILE, "joint_names": ["joint_1"] * 7}
        )
    with pytest.raises(DomainError):
        provider.validate_profile({**PROFILE, "cameras": []})


def test_sim_capabilities_are_independent_and_truthful(tmp_path):
    provider = SimProvider()
    missing = SimpleNamespace(letools_bin=str(tmp_path / "missing-letools"))
    provider.configure(missing)
    capabilities = provider.service_capabilities(PROFILE)
    assert capabilities["conversion"]["available"] is False
    assert capabilities["quality"]["available"] is False
    assert "letools" in capabilities["quality"]["reason"]
    assert capabilities["replay"]["available"] is False
    assert capabilities["execute"]["available"] is False

    binary = tmp_path / "letools"
    binary.write_text("#!/bin/sh\n")
    binary.chmod(0o755)
    provider.configure(SimpleNamespace(letools_bin=str(binary)))
    capabilities = provider.service_capabilities(PROFILE)
    assert capabilities["conversion"]["available"] is False
    assert capabilities["quality"] == {"available": True, "reason": ""}
    assert capabilities["replay"]["available"] is False
    assert capabilities["execute"]["available"] is False


def test_sim_conversion_entrypoints_fail_explicitly(tmp_path):
    provider = SimProvider()
    with pytest.raises(DomainError) as error:
        provider.prepare(tmp_path, tmp_path / "dest", PROFILE)
    assert error.value.code == 409
    with pytest.raises(DomainError) as error:
        provider.conversion_args(
            executable="letools",
            source=tmp_path,
            destination=tmp_path / "dest",
            profile=PROFILE,
            job={},
        )
    assert error.value.code == 409


def test_runtime_catalog_exposes_capabilities_and_rejects_mismatch(
    settings_factory, tmp_path
):
    binary = tmp_path / "letools"
    binary.write_text("#!/bin/sh\n")
    binary.chmod(0o755)
    settings = sim_settings(settings_factory, letools_bin=str(binary))
    catalog = RuntimeCatalog(settings)
    runtime = catalog.get("sim_sarm")
    public = catalog.public()[0]
    assert public["robot_type"] == "sim"
    assert public["provider"] == "sim"
    assert public["service_capabilities"]["conversion"]["available"] is False
    assert public["service_capabilities"]["quality"]["available"] is True
    assert public["service_capabilities"]["replay"]["available"] is False
    assert public["service_capabilities"]["execute"]["available"] is False

    manifest = {
        "profile": PROFILE,
        "profile_hash": digest(PROFILE),
        "raw_format": "lerobot_v3.0",
    }
    catalog.validate_capture(runtime, manifest)
    with pytest.raises(DomainError) as error:
        catalog.validate_capture(
            runtime, {**manifest, "profile_hash": "0" * 64}
        )
    assert error.value.code == 422
    with pytest.raises(DomainError) as error:
        catalog.validate_capture(
            runtime,
            {
                **manifest,
                "profile": {**PROFILE, "robot_type": "agilex_aloha"},
            },
        )
    assert error.value.code == 403
    with pytest.raises(DomainError) as error:
        catalog.for_manifest(
            {
                "profile": {**PROFILE, "robot_type": "unknown_robot"},
                "profile_hash": "0" * 64,
            }
        )
    assert error.value.code == 503


def test_settings_accepts_simulation_profile_and_rejects_unknown_mode(tmp_path):
    path = tmp_path / "profile.json"
    path.write_text(json.dumps(PROFILE))
    spec = {
        "profile_path": str(path),
        "provider": "sim",
        "raw_formats": ["lerobot_v3.0", "lerobot_v2.1"],
    }
    settings = Settings(profiles={"sim_sarm": spec})
    assert settings.profile()["control_mode"] == "simulation"
    path.write_text(json.dumps({**PROFILE, "control_mode": "teleoperation_v2"}))
    with pytest.raises(ValueError):
        settings.runtime_registry()


def test_sim_import_binds_legacy_job_without_duplicate_history(
    settings_factory, tmp_path
):
    import_root = tmp_path / "datasets"
    dataset = import_root / "sim-batch"
    (dataset / "meta").mkdir(parents=True)
    (dataset / "meta/info.json").write_text(
        json.dumps(
            {
                "codebase_version": "v3.0",
                "robot_type": "sim",
                "total_episodes": 41,
                "total_frames": 70661,
                "fps": 50,
            }
        )
    )

    legacy = settings_factory("server", import_roots=[import_root])
    legacy_app = create_app(legacy, background=False)
    with TestClient(legacy_app) as http:
        first = http.post(
            "/api/imports",
            headers=admin(legacy),
            json={"path": str(dataset)},
        )
        assert first.status_code == 201, first.text
        legacy_id = first.json()["job_id"]
        assert first.json()["runtime_id"] is None

    binary = tmp_path / "letools"
    binary.write_text("#!/bin/sh\n")
    binary.chmod(0o755)
    bound = sim_settings(
        settings_factory,
        import_roots=[import_root],
        letools_bin=str(binary),
    )
    bound_app = create_app(bound, background=False)
    with TestClient(bound_app) as http:
        second = http.post(
            "/api/imports",
            headers=admin(bound),
            json={"path": str(dataset)},
        )
        assert second.status_code == 201, second.text
        assert second.json()["job_id"] == legacy_id
        assert second.json()["runtime_id"] == "sim_sarm"
        assert second.json()["provider"] == "sim"
        jobs = bound_app.state.ingest.store.query_records(
            "job", equals={"source_kind": "lerobot_import"}
        )
        assert len(jobs) == 1
        assert jobs[0]["runtime_id"] == "sim_sarm"
        assert jobs[0]["profile_hash"] == digest(PROFILE)

        check = http.post(
            f"/api/jobs/{legacy_id}/checks", headers=admin(bound)
        )
        assert check.status_code == 202, check.text

        config = http.get("/api/config", headers=admin(bound)).json()
        assert config["runtimes"][0]["service_capabilities"]["conversion"][
            "available"
        ] is False


def test_sim_quality_rejects_when_letools_is_unavailable(
    settings_factory, tmp_path
):
    import_root = tmp_path / "datasets"
    dataset = import_root / "sim-batch"
    (dataset / "meta").mkdir(parents=True)
    (dataset / "meta/info.json").write_text(
        json.dumps(
            {
                "codebase_version": "v3.0",
                "robot_type": "sim",
                "total_episodes": 1,
                "total_frames": 10,
                "fps": 50,
            }
        )
    )
    settings = sim_settings(
        settings_factory,
        import_roots=[import_root],
        letools_bin=str(tmp_path / "missing-letools"),
    )
    app = create_app(settings, background=False)
    with TestClient(app) as http:
        imported = http.post(
            "/api/imports",
            headers=admin(settings),
            json={"path": str(dataset)},
        ).json()
        check = http.post(
            f"/api/jobs/{imported['job_id']}/checks",
            headers=admin(settings),
        )
        assert check.status_code == 503
        assert "letools" in check.json()["detail"] or "Doctor" in check.json()["detail"]
