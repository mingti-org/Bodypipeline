"""Record Cobot inference with the already running AgileX recorder bridge."""

from pathlib import Path

from pipeline.shared.core import DomainError
from pipeline.shared.hdf5 import package_agilex_capture


class CobotRolloutProvider:
    def __init__(self, config, profile, capture):
        if profile.get('robot_type') != 'agilex_aloha' or capture is None:
            raise DomainError('Cobot Rollout 需要 AgileX 采集 Profile 和 Bridge。')
        self.profile = profile
        self.capture = capture
        self.row = None
        self.raw = None
        self.directory = None
        self.stopped = False

    def start(self, directory, metadata):
        self.directory = Path(directory)
        self.row = metadata
        self.raw = self.capture._capture_root() / 'rlt_rollout_raw' / metadata['id'] / 'raw'
        with self.capture.lock:
            if self.capture.recording_blocks():
                raise DomainError('请先结束当前采集。', 409)
            self.raw.mkdir(parents=True, exist_ok=False)
            metadata['cobot_raw_path'] = str(self.raw)
            response = self.capture.adapter.start(metadata['id'], self.raw, metadata['prompt'])
        if not response.get('started'):
            raise DomainError('Bridge 尚未确认 Rollout 录制。', 409)
        return {'state': 'RECORDING', 'ready': True, 'action_coverage': 'configured_recorder_streams'}

    def status(self):
        if self.row is None:
            return {}
        response = self.capture.adapter.status()
        phase = response.get('phase', 'RECORDING' if self.capture.settings.mode == 'mock' else None)
        if response.get('session_id') != self.row['id'] or phase != 'RECORDING' or response.get('fail'):
            return {'state': 'FAILED', 'error': 'Bridge 未确认当前 Rollout 的录制归属。'}
        sizes = {camera['id']: sum(1 for _ in (self.raw / 'episode0' / 'camera' / 'color' /
                 camera['id']).glob('*.jpg')) for camera in self.profile['cameras']}
        return {'state': 'RECORDING', 'ready': True, 'counts': sizes,
                'frames': min(sizes.values(), default=0)}

    def stop(self):
        if self.row is None:
            return {}
        if not self.stopped:
            response = self.capture.adapter.stop(self.row['id'])
            if not response.get('stopped') or response.get('fail'):
                raise DomainError(response.get('error') or 'Bridge 未确认本轮录制结束。', 409)
            self.stopped = True
        if self.row.get('discard_requested'):
            return {'state': 'SAVED'}
        path = self.directory / 'episode.hdf5'
        try:
            report = package_agilex_capture(self.raw, path, self.profile, metadata={'instruction': self.row['prompt']})
        except DomainError as error:
            return {'state': 'INTERRUPTED', 'error': str(error)}
        return {'state': 'SAVED', 'hdf5': str(path), 'frames': min(item['frames'] for item in report['cameras'].values())}
