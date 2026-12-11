"""Read small native snapshot counters with the trusted training interpreter."""
import json
import sys
from pathlib import Path


def main():
    import torch

    result = {}
    for value in json.load(sys.stdin):
        path = Path(value)
        try:
            state = torch.load(path/'actor/native_state.pt', map_location='cpu', weights_only=False)
            counts = state.get('source_counts')
            tracker = state.get('vla_warmup_tracker') or {}
            result[value] = {
                'qualified_episodes':state.get('qualified_replay_episodes'),
                'accepted_chunks':sum(int(count) for count in counts.values()) if isinstance(counts, dict) else None,
                'critic_updates':state.get('update_step'),
                'actor_updates':tracker.get('actor_updates'),
                'contract_digest':state.get('contract'),
                'schema': (state.get('vla_warmup') or {}).get('schema') or (
                    'loss_threshold_warmup_v2' if 'critic_loss_threshold' in (state.get('vla_warmup') or {}) else None),
                'tracker_schema':tracker.get('schema'),
                **({'schema': 'replay_chunks_critic_updates_v1',
                    'replay_seeded': tracker.get('replay_seeded'),
                    'actor_eligible': tracker.get('actor_eligible')}
                   if tracker.get('schema') == 'rlt_replay_chunks_critic_updates_v1' else {}),
            }
        except (OSError, ValueError, RuntimeError, KeyError, TypeError, EOFError):
            result[value] = {}
    print(json.dumps(result))


if __name__ == '__main__':
    main()
