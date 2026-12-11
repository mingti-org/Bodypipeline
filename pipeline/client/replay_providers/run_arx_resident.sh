#!/usr/bin/env bash
set -euo pipefail
replay_python="$1"
replay_ros_setup="$2"
replay_robot_setup="$3"
shift 3
set +u
source "$replay_ros_setup"
source "$replay_robot_setup"
set -u
export PYTHONNOUSERSITE=1
export PYTHONUNBUFFERED=1
replay_repo="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../.." && pwd)"
export PYTHONPATH="$replay_repo${PYTHONPATH:+:$PYTHONPATH}"
exec "$replay_python" -u -m pipeline.client.replay_providers.arx_runner "$@"
