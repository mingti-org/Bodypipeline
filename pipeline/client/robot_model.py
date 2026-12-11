"""Read-only, configuration-driven URDF description for live visualization.

No ROS imports, recording queues, or control calls. Only meshes referenced by
this parsed model can be served; HTTP callers never supply filesystem paths.
"""
from __future__ import annotations

import json
import math
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.parse import quote

from pipeline.shared.core import DomainError

MODELS = Path(__file__).parent / "robot_models"


def vector(value, size=3, default=None):
    if value is None:
        value = default if default is not None else [0] * size
    values = value.split() if isinstance(value, str) else value
    result = [float(v) for v in values]
    if len(result) != size or not all(math.isfinite(v) for v in result):
        raise ValueError(f"Expected {size} finite coordinates")
    return result


def origin(element):
    return {key: vector(element.get(key) if element is not None else None) for key in ("xyz", "rpy")}


class RobotModel:
    def __init__(self, config, profile):
        self.assets = {}
        self.data = {"available": False, "reason": "当前设备尚未配置三维模型"}
        if not config:
            return
        try:
            self._load(config, profile)
        except (OSError, ValueError, TypeError, KeyError, ET.ParseError) as exc:
            self.assets = {}
            self.data = {"available": False, "reason": f"三维模型配置不可用：{exc}"}

    def _load(self, config, profile):
        description = Path(config["description"]).expanduser()
        if not description.is_absolute():
            description = (MODELS / description).resolve()
            if not description.is_relative_to(MODELS.resolve()):
                raise ValueError("Model description escapes packaged model directory")
        spec = json.loads(description.read_text())
        if spec.get("schema_version") != 1:
            raise ValueError("Unsupported robot scene schema")
        if profile.get("robot_type") not in spec["robot_types"]:
            raise ValueError("Robot scene does not match active Profile")
        urdf = (description.parent / spec["urdf"]).resolve()
        root = ET.parse(urdf).getroot()
        names = profile.get("joint_names", [])
        units = dict(zip(names, profile.get("joint_units", [])))
        links = [link.get("name") for link in root.findall("link")]
        if not links or len(set(links)) != len(links) or not all(links):
            raise ValueError("URDF link names must be unique")
        joints, children, joint_names = [], set(), set()
        for el in root.findall("joint"):
            name, kind = el.get("name"), el.get("type")
            parent, child = el.find("parent").get("link"), el.find("child").get("link")
            if kind not in ("fixed", "revolute", "continuous", "prismatic"):
                raise ValueError(f"Unsupported joint type: {kind}")
            if parent not in links or child not in links or child in children or not name or name in joint_names:
                raise ValueError("Invalid URDF joint graph")
            axis = el.find("axis")
            axis = vector(axis.get("xyz") if axis is not None else None, default=[1, 0, 0])
            if kind != "fixed" and sum(v*v for v in axis) < 1e-12:
                raise ValueError("Joint axis cannot be zero")
            mimic = el.find("mimic")
            joints.append({"name": name, "type": kind, "parent": parent, "child": child,
                           "origin": origin(el.find("origin")), "axis": axis,
                           "mimic": dict(mimic.attrib) if mimic is not None else None})
            children.add(child)
            joint_names.add(name)
        roots = set(links) - children
        if len(roots) != 1:
            raise ValueError("URDF must have one root")
        root_link = roots.pop()
        ordered, pending, seen = [], list(joints), {root_link}
        while pending:
            ready = [j for j in pending if j["parent"] in seen]
            if not ready:
                raise ValueError("Disconnected/cyclic URDF")
            for j in ready:
                ordered.append(j)
                pending.remove(j)
                seen.add(j["child"])
        if len(seen) != len(links):
            raise ValueError("Disconnected URDF links")
        # Mimic dependencies must precede consumers (or be rejected explicitly).
        done = set()
        for j in ordered:
            if j["mimic"]:
                if j["mimic"]["joint"] not in done:
                    raise ValueError("Unsupported forward/cyclic mimic dependency")
                j["mimic"]["multiplier"] = vector([j["mimic"].get("multiplier", 1)], 1)[0]
                j["mimic"]["offset"] = vector([j["mimic"].get("offset", 0)], 1)[0]
            done.add(j["name"])
        instances = []
        for item in config.get("instances", spec["instances"]):
            mappings = item["joint_map"]
            for joint in ordered:
                if joint["type"] == "fixed" or joint["mimic"]:
                    continue
                source = mappings.get(joint["name"])
                expected = "m" if joint["type"] == "prismatic" else "rad"
                if source not in names or units.get(source) != expected:
                    raise ValueError(f"Missing or incompatible joint mapping: {joint['name']}")
            tool = item["tool"]
            if tool["link"] not in links:
                raise ValueError("Unknown tool link")
            instances.append({"id": item["id"], "label": item["label"], "joint_map": mappings,
                              "display_offset": vector(item.get("display_offset")),
                              "base_xyz": vector(item.get("base_xyz")), "base_rpy": vector(item.get("base_rpy")),
                              "tool": {"link": tool["link"], "offset": vector(tool.get("offset")), "label": tool["label"]},
                              "telemetry": item.get("telemetry", []),
                              "calibrated": item.get("calibrated") is True})
        if not instances or len({i["id"] for i in instances}) != len(instances):
            raise ValueError("Scene instances must have unique IDs")
        # Meshes are optional: joint chain remains useful without local CAD files.
        mesh_root = Path(config.get("mesh_root", spec.get("mesh_root", str(urdf.parent)))).expanduser().resolve()
        visual_links, missing = [], []
        for el in root.findall("link"):
            visuals = []
            for index, visual in enumerate(el.findall("visual")):
                mesh = visual.find("geometry/mesh")
                if mesh is None:
                    continue
                uri = mesh.get("filename", "")
                relative = uri[len("package://"):].split("/", 1)[-1] if uri.startswith("package://") else uri
                candidate = (mesh_root / relative).resolve()
                if not candidate.is_relative_to(mesh_root) or candidate.suffix.lower() != ".stl":
                    raise ValueError("Visual mesh must be an STL inside configured mesh root")
                if not candidate.is_file():
                    missing.append(el.get("name"))
                    continue
                asset = f"{el.get('name')}-{index}"
                self.assets[asset] = candidate
                visuals.append({"origin": origin(visual.find("origin")),
                                "scale": vector(mesh.get("scale"), default=[1, 1, 1]),
                                "url": f"/api/robot-model/meshes/{quote(asset, safe='')}"})
            visual_links.append({"name": el.get("name"), "visuals": visuals})
        self.data = {"available": True, "schema_version": 1, "name": spec["name"],
                     "root_link": root_link, "links": visual_links, "joints": ordered, "instances": instances,
                     "notes": spec.get("notes", []), "missing_meshes": missing,
                     "joint_names": names, "joint_units": profile.get("joint_units", [])}

    def mesh(self, asset):
        if asset not in self.assets:
            raise DomainError("模型网格不存在", 404)
        return self.assets[asset]
