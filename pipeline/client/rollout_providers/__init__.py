"""Explicit deployment-bound rollout observation providers."""

from pipeline.shared.core import DomainError


def create_provider(config, profile, *, capture=None):
    if config.get("provider") == "arx_ros2":
        from .arx import ArxRolloutProvider

        return ArxRolloutProvider(config, profile)
    if config.get("provider") == "cobot_bridge":
        from .cobot import CobotRolloutProvider
        return CobotRolloutProvider(config, profile, capture)
    raise DomainError("未配置匹配的 Rollout 录制 Provider", 409)
