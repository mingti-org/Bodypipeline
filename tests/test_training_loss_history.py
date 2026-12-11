import json

from pipeline.client.training_metrics import TrainingMetricHistory


def journal(root, run="online_123000"):
    path = root / "runs" / "20261121" / run / "training_updates.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def test_history_retains_raw_loss_zero_and_run_identity(tmp_path):
    path = journal(tmp_path)
    path.write_text(json.dumps({"train/critic_updates": 1, "sac/critic_loss": 0,
        "warmup/critic_ema": .02, "actor/bc_loss": None,
        "sac/actor_loss": float('nan')}) + "\n")
    data = TrainingMetricHistory().read(tmp_path)
    assert data["rows"] == [{"train/critic_updates": 1, "sac/critic_loss": 0,
        "run": "runs/20261121/online_123000"}]
    assert data["updated_at"] > 0 and not data["truncated"]


def test_partial_append_is_not_displayed_until_committed_and_cache_refreshes(tmp_path):
    path = journal(tmp_path)
    path.write_bytes(b'{"train/actor_updates":1,"actor/bc_loss":0.12}\n{"train/actor_updates":2')
    reader = TrainingMetricHistory()
    first = reader.read(tmp_path)
    assert len(first["rows"]) == 1
    assert reader.read(tmp_path) is first
    with path.open('ab') as stream:
        stream.write(b',"actor/bc_loss":0.1,"warmup/actor_bc_ema":0.11}\n')
    data = reader.read(tmp_path)
    assert len(data["rows"]) == 2
    assert data["rows"][-1]["actor/bc_loss"] == .1


def test_actor_objective_components_are_retained_without_synthetic_values(tmp_path):
    path = journal(tmp_path)
    row = {"train/actor_updates": 224, "sac/actor_loss": -.028703,
           "actor/weighted_q": .110896, "actor/weighted_bc": .082193,
           "actor/q_pi": .110896, "actor/q_weight": 1, "actor/bc_weight": 5,
           "actor/actor_warmup_loss_only": 0}
    path.write_text(json.dumps(row) + "\n" + json.dumps({"train/actor_updates":225,
        "actor/q_weight":0, "actor/weighted_q":0, "actor/q_pi":None}) + "\n")
    rows = TrainingMetricHistory().read(tmp_path)["rows"]
    assert {k: rows[0][k] for k in row} == row
    assert rows[1]["actor/weighted_q"] == 0
    assert "actor/q_pi" not in rows[1] and "sac/actor_loss" not in rows[1]


def test_separate_runs_and_invalid_lines_are_preserved_as_separate_sources(tmp_path):
    journal(tmp_path, "online_123000").write_text('{"train/critic_updates":5,"sac/critic_loss":0.2}\ninvalid\n[]\n')
    journal(tmp_path, "online_140000").write_text('{"train/critic_updates":1,"sac/critic_loss":0.3}\n')
    rows = TrainingMetricHistory().read(tmp_path)["rows"]
    assert [row["train/critic_updates"] for row in rows] == [5, 1]
    assert rows[0]["run"] != rows[1]["run"]


def test_bounded_tail_reports_truncation_and_restart_recovers_history(tmp_path):
    journal(tmp_path).write_text(''.join(json.dumps({"train/critic_updates": i, "sac/critic_loss": .2})+'\n' for i in range(100)))
    data = TrainingMetricHistory(byte_limit=400, row_limit=3).read(tmp_path)
    assert data["truncated"]
    assert [row["train/critic_updates"] for row in data["rows"]] == [97, 98, 99]
    assert TrainingMetricHistory(byte_limit=400, row_limit=3).read(tmp_path) == data


def test_metrics_route_is_authenticated_and_summary_skips_readiness(settings_factory, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from pipeline.client.app import create_app
    from pipeline.client.training import TrainingService
    identity = 'a' * 32
    root = tmp_path / 'jobs' / identity
    root.mkdir(parents=True)
    (root / 'job.json').write_text(json.dumps({'profile_id':'task','kind':'train','created_at':1,
        'request_id':'test-only','profile':{'vla_warmup':{'critic_loss_threshold':.02,
        'actor_bc_loss_threshold':.01,'consecutive_joint_updates':5}}}))
    journal(root).write_text('{"train/critic_updates":1,"sac/critic_loss":0.1,"warmup/critic_ema":0.1}\n')
    settings = settings_factory(capture={'inference':{'training':{'root':str(root.parent)}}})
    app = create_app(settings, background=False)
    monkeypatch.setattr(TrainingService, 'describe', lambda self: (_ for _ in ()).throw(AssertionError('expensive readiness requested')))
    client = TestClient(app)
    path = f'/api/training/jobs/{identity}/metrics'
    assert client.get(path).status_code == 401
    assert client.get(path + '?history=true').status_code == 401
    assert client.get('/api/training/jobs?summary=true').status_code == 401
    assert client.get('/assets/client-loss.js').status_code == 200
    client.headers['Authorization'] = 'Bearer ' + settings.token
    response = client.get(path)
    paged = client.get(path + '?history=true').json()
    assert paged['rows'] == response.json()['rows'] and not paged['has_more']
    assert client.get(path, params={'history': True, 'cursor': paged['next_cursor']}).json()['rows'] == []
    assert response.status_code == 200
    assert response.json()['rows'][0]['sac/critic_loss'] == .1
    assert response.json()['thresholds']['critic_loss_threshold'] == .02
    assert client.get('/api/training/jobs?summary=true').json()['jobs'][0]['id'] == identity
    assert client.get('/api/training/jobs/invalid/metrics').status_code == 400
    assert client.get('/api/training/jobs/'+'b'*32+'/metrics').status_code == 404


def test_replay_metrics_and_versioned_metadata(settings_factory, tmp_path):
    from pipeline.client.training import TrainingService
    from pipeline.client.training_policy import SCHEMA
    from test_paper_warmup import WARMUP_POLICY
    root = tmp_path / ('a' * 32)
    root.mkdir()
    policy = {'schema': SCHEMA, 'training': {'vla_warmup': WARMUP_POLICY}}
    (root/'job.json').write_text(json.dumps({'schema': SCHEMA, 'training_policy': policy,
        'profile': {'vla_warmup': WARMUP_POLICY}}))
    row = {'replay/trainable_records': 60, 'warmup/replay_seeded': 1,
        'warmup/actor_eligible': 1, 'schedule/critic_updates': 3000, 'schedule/progress': .375,
        'train/actor_lr': .0001, 'train/critic_lr': .0001, 'actor/total_loss': -.3,
        'warmup/failed': 0, 'actor/bc_ref_loss': .4, 'actor/bc_human_loss': .2, 'actor/q1_mean': .1}
    journal(root).write_text(json.dumps(row)+'\n')
    service = TrainingService(settings_factory(capture={'inference': {'training': {'root': str(tmp_path)}}}))
    data = service.metrics_snapshot(root.name)
    assert data['schema'] == SCHEMA and data['training_policy'] == policy
    assert 'thresholds' not in data
    assert {k: data['rows'][0][k] for k in row} == row
    assert data['milestones']['actor_eligible']['metric'] == 'warmup/actor_eligible'


def test_full_history_pages_past_tail_and_only_returns_new_complete_rows(tmp_path):
    def line(step):
        return json.dumps({"train/critic_updates": step, "sac/critic_loss": .25}) + "\n"

    path = journal(tmp_path)
    path.write_text("".join(line(i) for i in range(1, 2502)))
    reader = TrainingMetricHistory(byte_limit=4096)
    cursor, steps = None, []
    while True:
        page = reader.read_page(tmp_path, cursor)
        assert not page["reset"] and page["next_cursor"] != cursor
        assert len(page["rows"]) <= 1000
        steps.extend(row["train/critic_updates"] for row in page["rows"])
        cursor = page["next_cursor"]
        if not page["has_more"]:
            break
    assert steps == list(range(1, 2502))
    assert reader.read_page(tmp_path, cursor)["rows"] == []
    with path.open("a") as stream:
        stream.write(line(2502)[:-1])
    partial = reader.read_page(tmp_path, cursor)
    assert partial["rows"] == [] and partial["next_cursor"] == cursor
    with path.open("a") as stream:
        stream.write("\n")
    incremental = reader.read_page(tmp_path, cursor)
    assert [row["train/critic_updates"] for row in incremental["rows"]] == [2502]
    assert not incremental["has_more"]


def test_history_lists_every_run_and_restarts_after_log_replacement(tmp_path):
    row = '{"train/critic_updates": 1, "sac/critic_loss": 0.2}\n'
    paths = [journal(tmp_path, f"online_12{i:02}00") for i in range(10)]
    for path in paths:
        path.write_text(row)
    reader = TrainingMetricHistory(byte_limit=150, row_limit=2)
    page = reader.read_page(tmp_path)
    assert len(page["runs"]) == 10
    assert [r["run"] for r in page["rows"]] == page["runs"][:2]
    paths[0].rename(paths[0].with_suffix(".old"))
    paths[0].write_text(row)
    restored = reader.read_page(tmp_path, page["next_cursor"])
    assert restored["reset"] and restored["rows"] == page["rows"]
