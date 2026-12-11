import * as THREE from './three.module.min.js';

// URDF extrinsic roll/pitch/yaw is Rz(yaw) Ry(pitch) Rx(roll).
export function transform(xyz = [0, 0, 0], rpy = [0, 0, 0]) {
  const q = new THREE.Quaternion().setFromEuler(new THREE.Euler(...rpy, 'ZYX'));
  return new THREE.Matrix4().compose(new THREE.Vector3(...xyz), q, new THREE.Vector3(1, 1, 1));
}

export function forwardKinematics(model, instance, snapshot) {
  const values = new Map((snapshot.names || []).map((name, index) => [name, snapshot.positions?.[index]]));
  const local = new Map([[model.root_link, new THREE.Matrix4()]]);
  const angles = new Map();
  for (const joint of model.joints) {
    let value = 0;
    if (joint.type !== 'fixed') {
      value = joint.mimic
        ? angles.get(joint.mimic.joint) * joint.mimic.multiplier + joint.mimic.offset
        : values.get(instance.joint_map[joint.name]);
      // Missing data must never become a zero-angle pose.
      if (typeof value !== 'number' || !Number.isFinite(value)) return null;
    }
    angles.set(joint.name, value);
    const axis = new THREE.Vector3(...joint.axis).normalize();
    const motion = joint.type === 'prismatic'
      ? new THREE.Matrix4().makeTranslation(...axis.multiplyScalar(value).toArray())
      : new THREE.Matrix4().makeRotationAxis(axis, value);
    const parent = local.get(joint.parent);
    if (!parent) return null;
    local.set(joint.child, parent.clone().multiply(transform(joint.origin.xyz, joint.origin.rpy)).multiply(motion));
  }
  const tool = local.get(instance.tool.link);
  if (!tool) return null;
  const point = new THREE.Vector3(...instance.tool.offset).applyMatrix4(tool);
  return {local, point};
}

// Bounded line segments, with explicit gaps for missing or paused telemetry.
export class Trail {
  constructor(capacity = 12000) {
    this.capacity = capacity;
    this.vertices = new Float32Array(capacity * 6);
    this.clear();
  }
  clear() { this.count = 0; this.cursor = 0; this.previous = null; this.sample = null; this.points = 0; }
  gap() { this.previous = null; this.sample = null; }
  append(point, sample) {
    if (sample == null || sample === this.sample) return false;
    this.sample = sample;
    if (this.previous && point.distanceToSquared(this.previous) < 0.00000025) return false;
    if (this.previous) {
      this.vertices.set([...this.previous.toArray(), ...point.toArray()], this.cursor * 6);
      this.cursor = (this.cursor + 1) % this.capacity;
      this.count = Math.min(this.count + 1, this.capacity);
    }
    this.previous = point.clone();
    this.points += 1;
    return true;
  }
}
