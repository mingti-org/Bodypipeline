from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from .core import digest
from .hdf5 import AGILEX_HDF5_FORMAT, LEGACY_AGILEX_RAW_FORMAT
from .runtime import RobotRuntime

PRICE_TIER_KEYS = ("input", "cached_input", "output")


def _price_rate(model, value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"argus_prices[{model!r}] 的单价必须是数值")
    rate = float(value)
    if not math.isfinite(rate) or rate < 0:
        raise ValueError(f"argus_prices[{model!r}] 的单价必须是非负有限数")
    return rate


def _env_boolean(name: str, default: bool = False) -> bool:
    """Parse a boolean environment switch without accepting ambiguous values."""

    value = os.environ.get(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off", ""}:
        return False
    raise ValueError(f"{name} 必须是布尔值（true/false）")


def validate_argus_prices(prices) -> dict:
    """Validate the declared model rates once, at configuration load.

    A malformed table would otherwise surface as a refused paid run, so it fails
    here where the fix is obvious.
    """

    if prices is None:
        return {}
    if not isinstance(prices, dict):
        raise ValueError("argus_prices 必须是 model -> 单价 的对象")
    table = {}
    for name, tiers in prices.items():
        model = str(name or "").strip()
        if not model:
            raise ValueError("argus_prices 包含空模型名")
        # Argus looks rates up by base name, the last ``/`` segment, so a
        # provider-qualified key prices the same model.
        base = model.split("/")[-1].strip()
        if not base:
            raise ValueError(f"argus_prices[{model!r}] 的模型名无效")
        if base in table:
            raise ValueError(f"argus_prices 重复声明了模型 {base!r}")
        if isinstance(tiers, dict):
            tiers = [tiers]
        if not isinstance(tiers, (list, tuple)) or not 1 <= len(tiers) <= 2:
            raise ValueError(
                f"argus_prices[{model!r}] 必须是一档或两档（标准/长上下文）"
            )
        rows = []
        for tier in tiers:
            if isinstance(tier, dict):
                missing = [key for key in PRICE_TIER_KEYS if key not in tier]
                if missing:
                    raise ValueError(
                        f"argus_prices[{model!r}] 缺少字段：{', '.join(missing)}"
                    )
                values = [tier[key] for key in PRICE_TIER_KEYS]
            elif isinstance(tier, (list, tuple)) and len(tier) == 3:
                values = list(tier)
            else:
                raise ValueError(f"argus_prices[{model!r}] 每档必须是三个数值")
            rows.append([_price_rate(model, value) for value in values])
        table[base] = [rows[0], rows[-1]]
    return table


@dataclass
class Settings:
    role: str = "client"
    mode: str = "mock"
    root: Path = field(default_factory=lambda: Path(".runtime/client").resolve())
    data_root: Path | None = None
    import_roots: list[Path] = field(default_factory=list)
    # Complete external LeRobot deliveries; no capture/conversion Runtime implied.
    delivery_sources: list[dict] = field(default_factory=list)
    delivery_scan_seconds: float = 60.0
    delivery_retry_seconds: float = 300.0
    delivery_scan_batch_limit: int = 10
    delivery_validation_mode: str = "full"
    delivery_accept_supersedes: bool = False
    token: str = ""
    login_password: str = ""
    device_token: str = ""
    bridge_token: str = ""
    server_url: str = "http://127.0.0.1:8081"
    bridge_url: str = "http://127.0.0.1:8090"
    robot_id: str = "robot-001"
    project_id: str = "teleop"
    local_roots: dict[str, str] = field(default_factory=dict)
    targets: dict[str, str] = field(default_factory=lambda: {"default": "默认存储"})
    profile_path: str = "configs/agilex-aloha.json"
    profiles: dict[str, dict | str] = field(default_factory=dict)
    default_profile: str | None = None
    min_free_bytes: int = 512 * 1024 * 1024
    chunk_bytes: int = 4 * 1024 * 1024
    max_upload_bytes: int = 100 * 1024**3
    max_files: int = 200000
    max_manifest_bytes: int = 64 * 1024**2
    command_timeout: int = 7200
    letools_bin: str = "letools"
    tianji_provider_bin: str = ""
    processing_mode: str = "real"
    auto_process: bool = False
    poll_seconds: float = 2.0
    max_concurrent_jobs: int = 4
    cookie_secure: bool = False
    # Exact browser origins accepted when TLS terminates at an upstream proxy.
    # The request origin still works without configuration for direct access.
    allowed_origins: list[str] = field(default_factory=list)
    # Deployment setting: when the Server is only reachable on a trusted
    # network such as Tailscale, the browser login can be disabled entirely.
    trusted_network: bool = False
    viewer_origin: str = "http://127.0.0.1:8082"
    viewer_gateway: dict = field(default_factory=dict)
    viewer_execution_identity: dict = field(default_factory=dict)
    viewer_ui_port: int = 3100
    viewer_data_port: int = 8765
    viewer_ttl: int = 1800
    viewer_bun: str = ""
    argus_src: str = ""
    argus_python: str = ""
    argus_base_url: str = ""
    argus_model: str = "openai/gpt-6-astra"
    argus_api_key_env: str = "PIPELINE_ARGUS_API_KEY"
    argus_auto_label: bool = False
    # Annotation only; analysis retains its independently configured budgets.
    argus_annotation_unlimited: bool = False
    argus_task_budget_usd: float = 20.0
    argus_daily_budget_usd: float = 100.0
    argus_per_episode_budget_usd: float = 1.0
    argus_max_tokens: int = 12000
    argus_models: list[str] = field(
        default_factory=lambda: ["openai/gpt-6-astra", "openai/gpt-6.1-sol"]
    )
    # Model rates the pinned Argus does not list, in USD per token.  A gateway
    # publishes model names Argus never heard of, and a spend cap refuses a model
    # it cannot price; this table lets the operator price them without editing
    # the Argus checkout.  Shape: model -> [[input, cached, output], ...], one
    # tier for all contexts or two (standard, then long context).
    argus_prices: dict = field(default_factory=dict)
    argus_annotation_timeout: int = 24 * 3600
    argus_annotation_concurrency: int = 8
    argus_annotation_reasoning: str = ""
    argus_annotation_sample_fps: float = 0.0
    argus_annotation_inspection: str = "auto"
    argus_annotation_field_dictionary: bool = False
    argus_annotation_note: str = ""
    flora: dict = field(default_factory=dict)
    user_sessions: dict = field(default_factory=dict)
    # Trusted deployment paths/settings; never accepted as HTTP commands.
    codex_bin: str = "codex"
    codex_model: str = ""
    codex_models: list[str] = field(default_factory=list)
    codex_reasoning: str = ""
    codex_timeout: int = 1800
    codex_max_images: int = 96
    codex_max_image_bytes: int = 32 * 1024 * 1024
    codex_max_prompt_chars: int = 180000
    codex_max_output_bytes: int = 2 * 1024 * 1024
    codex_max_part_seconds: float = 60.0
    slurm: dict = field(default_factory=dict)
    # Trusted deployment setting, not a user-supplied conversion option.
    conversion_image_storage: str = "materialized"
    conversion_prepare_in_allocation: bool = True
    devices: list[dict] = field(default_factory=list)
    accepted_capture_profile_hashes: list[str] = field(default_factory=list)
    replay: dict = field(default_factory=dict)
    capture: dict = field(default_factory=dict)
    background_transfer: dict = field(default_factory=dict)

    def __post_init__(self):
        if (
            type(self.max_concurrent_jobs) is not int
            or not 1 <= self.max_concurrent_jobs <= 16
        ):
            raise ValueError("max_concurrent_jobs 必须是 1–16 之间的整数")
        from .delivery_config import validate_delivery_config

        validate_delivery_config(self)
        # A price table is written by hand in server.json. Validate it once,
        # where the fix is obvious, rather than when a paid run is refused.
        self.argus_prices = validate_argus_prices(self.argus_prices)
        if type(self.argus_annotation_unlimited) is not bool:
            raise ValueError("argus_annotation_unlimited 必须是布尔值")
        if not isinstance(self.codex_bin, str) or not self.codex_bin.strip():
            raise ValueError("codex_bin 必须是受信 CLI 路径或可执行文件名")
        if not isinstance(self.codex_models, list) or any(
            not isinstance(v, str) or not v.strip() for v in self.codex_models
        ):
            raise ValueError("codex_models 必须是模型名列表")
        if self.codex_reasoning not in {"", "low", "medium", "high", "xhigh"}:
            raise ValueError("codex_reasoning 无效")
        if (
            type(self.codex_max_part_seconds) not in (int, float)
            or not math.isfinite(self.codex_max_part_seconds)
            or not 0.5 <= self.codex_max_part_seconds <= 450
        ):
            raise ValueError("codex_max_part_seconds 应在 0.5 到 450 秒之间")
        for key, low, high in (
            ("codex_timeout", 10, 86400),
            ("codex_max_images", 1, 500),
            ("codex_max_image_bytes", 1024, 200 * 1024 * 1024),
            ("codex_max_prompt_chars", 1000, 1000000),
            ("codex_max_output_bytes", 1024, 16 * 1024 * 1024),
        ):
            value = getattr(self, key)
            if type(value) is not int or not low <= value <= high:
                raise ValueError(f"{key} 应在 {low} 到 {high} 之间")
        if self.conversion_image_storage not in {"materialized", "reference"}:
            raise ValueError(
                "conversion_image_storage 必须是 materialized 或 reference"
            )
        if type(self.conversion_prepare_in_allocation) is not bool:
            raise ValueError("conversion_prepare_in_allocation 必须是布尔值")
        if type(self.trusted_network) is not bool:
            raise ValueError("trusted_network 必须是布尔值")
        self._validate_allowed_origins()
        self._validate_viewer_gateway_configuration()
        self._validate_viewer_execution_identity_configuration()
        from .execution_budget import ExecutionBudget, episode_worker_limit

        ExecutionBudget.resolve(self.slurm)
        episode_worker_limit(self.slurm)
        self._validate_user_sessions_configuration()
        self._validate_flora_configuration()

    def _validate_allowed_origins(self):
        if not isinstance(self.allowed_origins, list):
            raise ValueError("allowed_origins 必须是 origin 字符串列表")
        normalized = []
        for value in self.allowed_origins:
            if not isinstance(value, str):
                raise ValueError("allowed_origins 必须是 origin 字符串列表")
            parsed = urlsplit(value.strip())
            if (
                parsed.scheme.lower() not in {"http", "https"}
                or not parsed.hostname
                or parsed.username
                or parsed.password
                or parsed.path not in {"", "/"}
                or parsed.query
                or parsed.fragment
            ):
                raise ValueError(
                    "allowed_origins 只能包含不带路径的 http(s) origin"
                )
            origin = f"{parsed.scheme.lower()}://{parsed.netloc.lower()}"
            if origin not in normalized:
                normalized.append(origin)
        self.allowed_origins = normalized

    def _validate_viewer_gateway_configuration(self):
        if not isinstance(self.viewer_gateway, dict):
            raise ValueError("viewer_gateway 必须是对象")
        unknown = set(self.viewer_gateway) - {"embedded"}
        if unknown:
            raise ValueError(
                f"viewer_gateway 包含未知字段：{', '.join(sorted(unknown))}"
            )
        if (
            "embedded" in self.viewer_gateway
            and type(self.viewer_gateway["embedded"]) is not bool
        ):
            raise ValueError("viewer_gateway.embedded 必须为布尔值")

    def _validate_viewer_execution_identity_configuration(self):
        if not isinstance(self.viewer_execution_identity, dict):
            raise ValueError("viewer_execution_identity 必须是对象")
        unknown = set(self.viewer_execution_identity) - {"enabled"}
        if unknown:
            raise ValueError(
                "viewer_execution_identity 包含未知字段：" + ", ".join(sorted(unknown))
            )
        if (
            "enabled" in self.viewer_execution_identity
            and type(self.viewer_execution_identity["enabled"]) is not bool
        ):
            raise ValueError("viewer_execution_identity.enabled 必须为布尔值")

    @classmethod
    def load(cls, role: str, path: str | None = None):
        raw = json.loads(Path(path).read_text()) if path else {}
        raw.pop("replay_clients", None)  # Retired Server proxy configuration.
        raw["role"] = role
        raw.setdefault("root", f".runtime/{'server' if role == 'viewer' else role}")
        raw["root"] = Path(raw["root"]).expanduser().resolve()
        if raw.get("data_root") is not None:
            raw["data_root"] = Path(raw["data_root"]).expanduser().resolve()
        raw["import_roots"] = [
            Path(value).expanduser().resolve() for value in raw.get("import_roots", [])
        ]
        for key, env in [
            ("token", "PIPELINE_TOKEN"),
            ("login_password", "PIPELINE_LOGIN_PASSWORD"),
            ("device_token", "PIPELINE_DEVICE_TOKEN"),
            ("bridge_token", "PIPELINE_BRIDGE_TOKEN"),
        ]:
            raw[key] = os.environ.get(env, raw.get(key, ""))
        raw["trusted_network"] = _env_boolean(
            "PIPELINE_TRUSTED_NETWORK", raw.get("trusted_network", False)
        )
        settings = cls(**raw)
        if not settings.trusted_network and len(settings.token) < 24:
            raise ValueError("PIPELINE_TOKEN 必须设置为至少 24 字符的随机密钥")
        if (role == "client" or (role == "server" and not settings.devices)) and len(
            settings.device_token
        ) < 24:
            raise ValueError(
                "PIPELINE_DEVICE_TOKEN 必须设置为至少 24 字符的独立设备密钥"
            )
        if settings.token and settings.token == settings.device_token:
            raise ValueError("用户密钥与设备密钥必须不同")
        if settings.mode not in {
            "mock",
            "ros2",
            "external",
        } or settings.processing_mode not in {"demo", "real"}:
            raise ValueError("mode / processing_mode 配置无效")
        if (settings.mode == "ros2" or role == "bridge") and len(
            settings.bridge_token
        ) < 24:
            raise ValueError("真实机器人模式必须设置 PIPELINE_BRIDGE_TOKEN")
        if settings.bridge_token and settings.bridge_token in {
            settings.token,
            settings.device_token,
        }:
            raise ValueError("Bridge 密钥必须与用户及设备密钥不同")
        if not 65536 <= settings.chunk_bytes <= 16 * 1024**2:
            raise ValueError("chunk_bytes 应在 64 KiB 到 16 MiB 之间")
        if not isinstance(settings.argus_models, list) or not all(
            isinstance(value, str) and value.strip() for value in settings.argus_models
        ):
            raise ValueError("argus_models 必须是模型标识符列表")
        settings.argus_prices = validate_argus_prices(settings.argus_prices)
        settings._validate_user_sessions_configuration()
        settings._validate_flora_configuration()
        if settings.argus_annotation_timeout < 60:
            raise ValueError("argus_annotation_timeout 不能小于 60 秒")
        if not 1 <= settings.argus_annotation_concurrency <= 64:
            raise ValueError("argus_annotation_concurrency 应在 1 到 64 之间")
        if settings.argus_annotation_inspection not in {"auto", "all", "off"}:
            raise ValueError("argus_annotation_inspection 必须为 auto、all 或 off")
        if not 0 <= settings.argus_annotation_sample_fps <= 10:
            raise ValueError("argus_annotation_sample_fps 应在 0 到 10 之间")
        if not isinstance(settings.argus_annotation_field_dictionary, bool):
            raise ValueError("argus_annotation_field_dictionary 必须为布尔值")
        if not isinstance(settings.argus_annotation_note, str):
            raise ValueError("argus_annotation_note 必须为字符串")
        if len(settings.argus_annotation_note) > 4000:
            raise ValueError("argus_annotation_note 不能超过 4000 个字符")
        if settings.argus_annotation_reasoning not in {
            "",
            "none",
            "minimal",
            "low",
            "medium",
            "high",
            "xhigh",
        }:
            raise ValueError("argus_annotation_reasoning 无效")
        if role == "server" and settings.devices:
            identities, credentials = set(), set()
            for device in settings.devices:
                key = os.environ.get(device["token_env"], "")
                identity = (device["robot_id"], device["project_id"])
                if (
                    len(key) < 24
                    or key == settings.token
                    or key in credentials
                    or identity in identities
                ):
                    raise ValueError("设备注册表必须使用独立有效密钥与不重复身份")
                identities.add(identity)
                credentials.add(key)
        settings._validate_runtime_configuration()
        return settings

    def _validate_user_sessions_configuration(self):
        if not isinstance(self.user_sessions, dict):
            raise ValueError("user_sessions 必须是对象")
        if not self.user_sessions:
            return
        allowed = {
            "enabled",
            "login_nodes",
            "control_dir",
            "ssh_bin",
            "sshpass_bin",
            "connect_host",
            "connect_hosts",
            "port",
            "session_ttl_seconds",
            "connect_timeout_seconds",
            "strict_host_key_checking",
        }
        unknown = set(self.user_sessions) - allowed
        if unknown:
            raise ValueError(
                f"user_sessions 包含未知字段：{', '.join(sorted(unknown))}"
            )
        if not isinstance(self.user_sessions.get("enabled", False), bool):
            raise ValueError("user_sessions.enabled 必须为布尔值")
        nodes = self.user_sessions.get("login_nodes", ["cluster-login.example"])
        if (
            not isinstance(nodes, list)
            or not 1 <= len(nodes) <= 20
            or len(nodes) != len(set(nodes))
            or any(
                not isinstance(node, str)
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]{0,252}", node)
                for node in nodes
            )
        ):
            raise ValueError("user_sessions.login_nodes 必须是有效的唯一节点列表")
        for key in ("control_dir", "ssh_bin", "sshpass_bin", "connect_host"):
            if key in self.user_sessions and not isinstance(
                self.user_sessions[key], str
            ):
                raise ValueError(f"user_sessions.{key} 必须是字符串")
        connect_hosts = self.user_sessions.get("connect_hosts", {})
        if not isinstance(connect_hosts, dict):
            raise ValueError("user_sessions.connect_hosts 必须是对象")
        for node, host in connect_hosts.items():
            if node not in nodes:
                raise ValueError("user_sessions.connect_hosts 包含未允许的登录节点")
            if not isinstance(host, str) or not re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9.-]{0,252}", host
            ):
                raise ValueError("user_sessions.connect_hosts 主机地址无效")
        for key, default, low, high in (
            ("port", 22, 1, 65535),
            ("session_ttl_seconds", 24 * 3600, 60, 7 * 24 * 3600),
            ("connect_timeout_seconds", 20, 1, 120),
        ):
            value = self.user_sessions.get(key, default)
            if type(value) is not int or not low <= value <= high:
                raise ValueError(f"user_sessions.{key} 必须在 {low} 到 {high} 之间")
        strict = self.user_sessions.get("strict_host_key_checking", "yes")
        if strict not in {"yes", "accept-new", "no"}:
            raise ValueError(
                "user_sessions.strict_host_key_checking 必须为 yes、accept-new 或 no"
            )

    def _validate_flora_configuration(self):
        if not isinstance(self.flora, dict):
            raise ValueError("flora 必须是对象")
        if not self.flora:
            return
        allowed = {
            "enabled",
            "src",
            "python",
            "srun",
            "ffmpeg",
            "ffprobe",
            "model_cache",
            "hf_home",
            "hf_endpoint",
            "partition",
            "gpus",
            "cpus_per_task",
            "generation_timeout_seconds",
            "timeout_seconds",
            "profiles",
        }
        unknown = set(self.flora) - allowed
        if unknown:
            raise ValueError(f"flora 包含未知字段：{', '.join(sorted(unknown))}")
        if not isinstance(self.flora.get("enabled", False), bool):
            raise ValueError("flora.enabled 必须为布尔值")
        for key in (
            "src",
            "python",
            "srun",
            "ffmpeg",
            "ffprobe",
            "model_cache",
            "hf_home",
            "hf_endpoint",
            "partition",
        ):
            if key in self.flora and not isinstance(self.flora[key], str):
                raise ValueError(f"flora.{key} 必须是字符串")
        for key, default, low, high in (
            ("gpus", 1, 1, 1),
            ("cpus_per_task", 8, 1, 128),
            ("generation_timeout_seconds", 900, 60, 3600),
            ("timeout_seconds", 14400, 60, 7 * 24 * 3600),
        ):
            value = self.flora.get(key, default)
            if type(value) is not int or not low <= value <= high:
                raise ValueError(f"flora.{key} 必须在 {low} 到 {high} 之间")
        profiles = self.flora.get("profiles", {})
        if not isinstance(profiles, dict):
            raise ValueError("flora.profiles 必须是 provider -> profile 对象")
        for provider, spec in profiles.items():
            if not isinstance(provider, str) or not provider:
                raise ValueError("flora.profiles 包含空 Provider")
            if not isinstance(spec, dict):
                raise ValueError(f"flora.profiles[{provider!r}] 必须是对象")
            if spec.get("profile") not in {"human", "yam", "dex", "tianji"}:
                raise ValueError(f"flora.profiles[{provider!r}].profile 无效")
            if type(spec.get("yam32", False)) is not bool:
                raise ValueError(f"flora.profiles[{provider!r}].yam32 必须为布尔值")
            camera_roles = spec.get("camera_roles", {})
            if not isinstance(camera_roles, dict):
                raise ValueError(
                    f"flora.profiles[{provider!r}].camera_roles 必须是对象"
                )
            if set(camera_roles) - {"main", "left_wrist", "right_wrist"}:
                raise ValueError(
                    f"flora.profiles[{provider!r}].camera_roles 包含未知角色"
                )
            if not all(
                isinstance(role, str) and isinstance(camera, str) and camera
                for role, camera in camera_roles.items()
            ):
                raise ValueError(
                    f"flora.profiles[{provider!r}].camera_roles 包含无效相机"
                )

    def _validate_runtime_configuration(self):
        if not isinstance(self.profiles, dict):
            raise ValueError("profiles 必须是 runtime_id -> 配置 的对象")
        if self.default_profile is not None and not isinstance(
            self.default_profile, str
        ):
            raise ValueError("default_profile 必须是字符串")
        runtime_ids = set(self.runtime_registry())
        if len(runtime_ids) > 1 and self.default_profile is None:
            raise ValueError("配置了多个 Runtime 时必须设置 default_profile")
        if self.default_profile is not None and self.default_profile not in runtime_ids:
            raise ValueError("default_profile 指向未注册的 Runtime")
        for device in self.devices:
            bound = device.get("runtime_id") or device.get("profile")
            if bound is not None and bound not in runtime_ids:
                raise ValueError(f"设备绑定了未注册的 Runtime：{bound!r}")
            routes = device.get("runtime_by_raw_format")
            if routes is not None:
                if not isinstance(routes, dict) or not routes:
                    raise ValueError(
                        "设备的 runtime_by_raw_format 必须是非空 raw_format -> Runtime 对象"
                    )
                for raw_format, runtime_id in routes.items():
                    if (
                        not isinstance(raw_format, str)
                        or not raw_format
                        or not isinstance(runtime_id, str)
                        or runtime_id not in runtime_ids
                    ):
                        raise ValueError(
                            "设备的 runtime_by_raw_format 包含无效格式或 Runtime"
                        )

    def device_registry(self):
        if self.devices:
            rows = []
            for device in self.devices:
                row = dict(device)
                if (
                    not row.get("runtime_id")
                    and not row.get("profile")
                    and not row.get("runtime_by_raw_format")
                ):
                    row["runtime_id"] = self.default_profile or "default"
                rows.append((os.environ.get(device["token_env"], ""), row))
            return rows
        return [
            (
                self.device_token,
                {
                    "robot_id": self.robot_id,
                    "project_id": self.project_id,
                    "targets": list(self.targets),
                    "runtime_id": self.default_profile or "default",
                },
            )
        ]

    def tool_environment(self):
        secret_names = {d["token_env"] for d in self.devices}
        secret_names.update({"HF_TOKEN", "HUGGING_FACE_HUB_TOKEN"})
        return {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("PIPELINE_") and key not in secret_names
        }

    def _read_profile(self, path: str | Path) -> dict:
        data = json.loads(Path(path).expanduser().read_text())
        return self._read_profile_value(data)

    def runtime_registry(self) -> dict[str, RobotRuntime]:
        """Load Server-owned Runtime bindings.

        ``profiles`` is the multi-runtime format. The legacy single
        ``profile_path`` remains supported and is exposed as Runtime ``default``.
        """
        if not self.profiles:
            if self.default_profile not in (None, "default"):
                raise ValueError("未配置 profiles 时 default_profile 只能为 default")
            profile = self._read_profile(self.profile_path)
            runtime = RobotRuntime(
                id="default",
                profile=profile,
                profile_hash=digest(profile),
                provider="agilex",
                raw_formats=(AGILEX_HDF5_FORMAT, LEGACY_AGILEX_RAW_FORMAT),
                accepted_capture_profile_hashes=tuple(
                    dict.fromkeys(self.accepted_capture_profile_hashes)
                ),
            )
            return {runtime.id: runtime}

        runtimes = {}
        for runtime_id, spec in self.profiles.items():
            if not isinstance(runtime_id, str) or not runtime_id:
                raise ValueError("Runtime ID 必须是非空字符串")
            if isinstance(spec, str):
                spec = {"profile_path": spec}
            if not isinstance(spec, dict):
                raise ValueError(
                    f"Runtime {runtime_id!r} 配置必须是对象或 Profile 路径"
                )
            profile_path = spec.get("profile_path")
            inline_profile = spec.get("profile")
            if inline_profile is not None:
                if not isinstance(inline_profile, dict):
                    raise ValueError(f"Runtime {runtime_id!r} 的 profile 必须是对象")
                profile = self._read_profile_value(inline_profile)
            elif isinstance(profile_path, str) and profile_path:
                profile = self._read_profile(profile_path)
            else:
                raise ValueError(
                    f"Runtime {runtime_id!r} 需要 profile_path 或内联 profile"
                )
            provider = spec.get("provider", "agilex")
            raw_formats = spec.get("raw_formats")
            if not isinstance(provider, str) or not provider:
                raise ValueError(f"Runtime {runtime_id!r} 的 provider 无效")
            if (
                not isinstance(raw_formats, list)
                or not raw_formats
                or not all(isinstance(x, str) and x for x in raw_formats)
            ):
                raise ValueError(
                    f"Runtime {runtime_id!r} 必须声明非空 raw_formats 列表"
                )
            accepted = list(spec.get("accepted_capture_profile_hashes", []))
            if not all(isinstance(x, str) and len(x) == 64 for x in accepted):
                raise ValueError(
                    f"Runtime {runtime_id!r} 的 accepted_capture_profile_hashes 无效"
                )
            accepted.extend(self.accepted_capture_profile_hashes)
            runtime = RobotRuntime(
                id=runtime_id,
                profile=profile,
                profile_hash=digest(profile),
                provider=provider,
                raw_formats=tuple(raw_formats),
                accepted_capture_profile_hashes=tuple(dict.fromkeys(accepted)),
            )
            runtimes[runtime_id] = runtime
        if len(runtimes) == 1 and self.default_profile is None:
            self.default_profile = next(iter(runtimes))
        return runtimes

    def _read_profile_value(self, data: dict) -> dict:
        if not isinstance(data, dict):
            raise ValueError("机器人 Profile 必须是 JSON 对象")
        copied = json.loads(json.dumps(data))
        if copied.get("control_mode") != "teleoperation":
            raise ValueError("此版本仅支持主从臂遥操作")
        return copied

    def default_runtime(self) -> RobotRuntime:
        registry = self.runtime_registry()
        runtime_id = self.default_profile
        if runtime_id is None:
            if len(registry) != 1:
                raise ValueError("配置了多个 Runtime 时必须设置 default_profile")
            runtime_id = next(iter(registry))
        return registry[runtime_id]

    def profile(self):
        return self.default_runtime().profile
