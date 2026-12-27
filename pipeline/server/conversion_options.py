"""Public, robot-independent options for one immutable conversion request."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from pipeline.shared.core import DomainError


class GripperClosureOptions(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    increase_percent: float = Field(strict=True, ge=0, le=100)


class ConversionOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")
    gripper_closure: GripperClosureOptions | None = None


def provider_capabilities(provider, profile: dict) -> dict:
    # Providers predating this optional contract continue to accept empty options.
    describe = getattr(provider, "conversion_capabilities", None)
    return describe(profile) if describe else {}


def provider_service_capabilities(provider, profile: dict) -> dict:
    """Return explicit service capabilities for one trusted Runtime.

    Providers that have not declared ``service_capabilities`` are treated as
    conversion/quality capable (their historical contract) while replay and
    execution stay explicitly unavailable.
    """

    describe = getattr(provider, "service_capabilities", None)
    declared = describe(profile) if describe else {}
    defaults = {
        "conversion": {"available": True, "reason": ""},
        "quality": {"available": True, "reason": ""},
        "replay": {"available": False, "reason": "该 Runtime 未声明回放后端"},
        "execute": {"available": False, "reason": "该 Runtime 未声明执行后端"},
    }
    for name, fallback in defaults.items():
        value = declared.get(name)
        if not isinstance(value, dict) or "available" not in value:
            declared[name] = fallback
        else:
            declared[name] = {
                "available": bool(value["available"]),
                "reason": str(value.get("reason") or ""),
            }
    return declared


def normalize_options(options: dict | None, capabilities: dict) -> dict:
    try:
        parsed = ConversionOptions.model_validate({} if options is None else options)
    except ValidationError as exc:
        raise DomainError(f"转换选项无效：{exc}", 400) from exc
    result = parsed.model_dump(exclude_none=True)
    for name in result:
        if name not in capabilities:
            raise DomainError(f"所选 Runtime 不支持转换选项：{name}", 400)
    return result
