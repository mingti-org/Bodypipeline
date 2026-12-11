#!/usr/bin/env bash
set -eo pipefail
rollout_python="$1"
shift
source /opt/ros/jazzy/setup.bash
exec "$rollout_python" -m pipeline.client.rollout_providers.arx_worker "$@"
