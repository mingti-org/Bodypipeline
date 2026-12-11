"""Publish read-only Piper feedback to the BodyPipeline telemetry snapshot."""

import json
import math
import os
import tempfile
import time
from pathlib import Path

import rclpy
from rclpy.qos import qos_profile_sensor_data
from sensor_msgs.msg import JointState


destination = Path.home() / 'bodypipeline' / 'client' / 'cobot-joints.json'
order = tuple(f'joint{i}' for i in range(7))
latest = {}


def received(message, arm):
    values = dict(zip(message.name, message.position))
    if set(order) <= values.keys():
        joints = [float(values[name]) for name in order]
        if all(math.isfinite(value) for value in joints):
            latest[arm] = time.monotonic(), joints


def publish():
    if set(latest) != {'left', 'right'}:
        return
    left, right = (latest[arm] for arm in ('left', 'right'))
    if max(time.monotonic() - left[0], time.monotonic() - right[0]) > 1:
        return
    timestamp = time.time()
    with tempfile.NamedTemporaryFile(mode='w', dir=destination.parent, delete=False) as stream:
        json.dump({'ready': True, 'positions': left[1] + right[1], 'timestamp': timestamp,
                   'sample_id': f'{left[0]}:{right[0]}'}, stream)
    os.replace(stream.name, destination)


def main():
    rclpy.init()
    node = rclpy.create_node('bodypipeline_cobot_joint_monitor')
    for arm in ('left', 'right'):
        node.create_subscription(JointState, f'/puppet/joint_{arm}',
                                 lambda msg, arm=arm: received(msg, arm), qos_profile_sensor_data)
    node.create_timer(.1, publish)
    try:
        rclpy.spin(node)
    finally:
        node.destroy_node()


if __name__ == '__main__':
    main()
