"""Optional frame annotations: null means unrecorded, never false/success."""

import copy

FLAGS = {
    "action_valid": {
        "dtype": "bool",
        "shape": [1],
        "names": ["vla_action_available"],
        "semantic_type": "action_validity",
    },
    "is_success": {
        "dtype": "bool",
        "shape": [1],
        "names": ["success"],
        "semantic_type": "episode_success",
    },
}


def core_features(features):
    """Only explicitly supported annotations may be absent across sources."""
    core = copy.deepcopy(features)
    for key, expected in FLAGS.items():
        if key not in core:
            continue
        actual = core.pop(key)
        actual.pop("fps", None)
        nullable = actual.pop("nullable", False)
        missing = actual.pop("missing_value", None)
        if actual != expected or type(nullable) is not bool or missing is not None:
            raise ValueError(f"可选标记 {key} 的类型、形状或语义不兼容")
    for feature in core.values():
        if feature.get("dtype") != "video":
            feature.pop("fps", None)
    return core


def output_features(features, keys):
    core = core_features(features)
    return {
        **core,
        **{
            key: {**FLAGS[key], "nullable": True, "missing_value": None}
            for key in sorted(keys)
        },
    }
