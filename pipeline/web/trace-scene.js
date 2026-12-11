import * as THREE from './three.module.min.js';
import { RobotScene } from './robot-scene.js';
import { forwardKinematics, transform } from './robot-kinematics.js';

// Shared URDF FK/rendering. Target and measured poses share each arm's frame.
export class TraceScene {
  constructor(container, model) {
    this.model = model;
    const instances = model.instances.flatMap(spec => [
      {...spec, id: spec.id+'-measured', label: spec.label+' 实测'},
      {...spec, id: spec.id+'-command', label: spec.label+' 目标'},
    ]);
    this.scene = new RobotScene(container, {...model, instances});
    this.abort = new AbortController();
    for (const [index, arm] of this.scene.arms.entries()) {
      arm.color = index % 2 ? '#ef9141' : '#4287e6';
      for (const object of [arm.bones, arm.joints, arm.marker, arm.line]) object.material.color.set(arm.color);
      if (index % 2) {
        arm.group.children.filter(obj => obj.isSprite || obj.type === 'AxesHelper').forEach(obj => {obj.visible = false;});
      }
    }
    this.links = model.instances.map(() => {
      const line = new THREE.Line(new THREE.BufferGeometry(), new THREE.LineBasicMaterial({color: '#dd5061'}));
      this.scene.scene.add(line); return line;
    });
    this.ready = this.scene.loadMeshes(this.abort.signal).then(() => {
      for (const [index, arm] of this.scene.arms.entries()) {
        arm.robot.traverse(object => {
          if (!object.isMesh || object === arm.marker) return;
          object.material.opacity = index % 2 ? .22 : .88;
          object.material.depthWrite = index % 2 === 0;
          object.material.wireframe = index % 2 === 1;
        });
      }
    });
    this.paths = [];
    this.reference = new THREE.Group();
    this.reference.name = "collected-reference";
    this.scene.scene.add(this.reference);
  }
  show(row, history, names) {
    if (!row) { this.scene.gap(); return; }
    // RobotScene.update reads names, so duplicate each mapped name per stream.
    // Each instance references a unique namespace, preserving partial-arm gaps.
    const snapshots = [row.measured_state, row.command_state];
    const sceneModel = this.scene.model;
    const oldNames = [];
    this.scene.arms.forEach((arm, index) => {
      oldNames.push(arm.spec.joint_map);
      arm.spec.joint_map = Object.fromEntries(Object.entries(arm.spec.joint_map).map(([joint, name]) => [joint, (index%2)+':'+name]));
    });
    const firstPose = !this.scene.fitted;
    this.scene.update({names: snapshots.flatMap((_, i) => names.map(name => i+':'+name)),
      positions: snapshots.flat(), sample_id: null, timestamp: null});
    this.scene.arms.forEach((arm, i) => {arm.spec.joint_map = oldNames[i];});
    if(firstPose && this.reference.children.length) this.fit();
    for (const [i, spec] of this.model.instances.entries()) {
      const poses = snapshots.map(positions => forwardKinematics(sceneModel, spec, {names, positions}));
      const matrix = transform(spec.display_offset).multiply(transform(spec.base_xyz, spec.base_rpy));
      this.links[i].visible = poses.every(Boolean);
      if (poses.every(Boolean)) this.links[i].geometry.setFromPoints(poses.map(pose => pose.point.applyMatrix4(matrix)));
    }
  }
  pathsFor(rows, names) {
    for (const obj of this.paths) { this.scene.scene.remove(obj); obj.geometry.dispose(); obj.material.dispose(); }
    this.paths = [];
    for (const spec of this.model.instances) {
      for (const [field, color] of [['command_state', '#ef9141'], ['measured_state', '#4287e6']]) {
        const vertices = [];
        let previous = null, priorRow = null;
        const matrix = transform(spec.display_offset).multiply(transform(spec.base_xyz, spec.base_rpy));
        for (const row of rows) {
          const pose = forwardKinematics(this.model, spec, {names, positions: row[field]});
          const point = pose?.point.applyMatrix4(matrix);
          if (point && previous && priorRow && row.t-priorRow.t < .6 && row.run_id === priorRow.run_id) vertices.push(previous, point);
          previous = point; priorRow = row;
        }
        const line = new THREE.LineSegments(new THREE.BufferGeometry().setFromPoints(vertices), new THREE.LineBasicMaterial({color, transparent: true, opacity: .8}));
        this.scene.scene.add(line); this.paths.push(line);
      }
    }
  }
  clearLive() {
    this.scene.gap(); this.scene.clear();
    for (const object of this.paths) { this.scene.scene.remove(object); object.geometry.dispose(); object.material.dispose(); }
    this.paths=[];
    for (const line of this.links) line.visible=false;
  }
  clearReference() {
    for (const object of [...this.reference.children]) {
      object.geometry?.dispose(); object.material?.dispose(); this.reference.remove(object);
    }
    this.containerReferenceId = null;
  }
  setReference(data) {
    this.clearReference();
    if(!data) return;
    if(data.positions?.length!==data.frame_indices?.length || !data.positions.length) throw Error('采集轨迹数据不完整');
    const names=data.joint_names;
    if(!Array.isArray(names) || new Set(names).size!==names.length) throw Error('采集轨迹关节名称无效');
    for(const spec of this.model.instances) for(const joint of this.model.joints.filter(j=>j.type!=='fixed'&&!j.mimic)) {
      const index=names.indexOf(spec.joint_map[joint.name]);
      if(index<0 || data.joint_units[index] !== (joint.type==='prismatic'?'m':'rad')) throw Error('采集轨迹与当前模型的关节名称或单位不匹配');
    }
    try {
      for (const [armIndex,spec] of this.model.instances.entries()) {
        const color=['#16a085','#9671d6'][armIndex%2];
        const matrix=transform(spec.display_offset).multiply(transform(spec.base_xyz,spec.base_rpy));
        const points=data.positions.map(positions=> {
          const pose=forwardKinematics(this.model,spec,{names,positions});
          if(!pose) throw Error('采集轨迹包含无效关节状态');
          return pose.point.applyMatrix4(matrix);
        });
        const segments=[];
        for(let i=1;i<points.length;i++) if(!data.break_before?.[i]) segments.push(points[i-1],points[i]);
        const line=new THREE.LineSegments(new THREE.BufferGeometry().setFromPoints(segments),new THREE.LineBasicMaterial({color,transparent:true,opacity:.82}));
        line.name=spec.id+'-collected-path';this.reference.add(line);
        const start=new THREE.Mesh(new THREE.SphereGeometry(.014,12,8),new THREE.MeshBasicMaterial({color}));
        start.position.copy(points[0]);start.name=spec.id+'-collected-start';this.reference.add(start);
        const end=new THREE.Mesh(new THREE.OctahedronGeometry(.019),new THREE.MeshBasicMaterial({color}));
        end.position.copy(points.at(-1));end.name=spec.id+'-collected-end';this.reference.add(end);
      }
      this.containerReferenceId=data.source.id;
      this.fit();
    } catch(error) {this.clearReference();throw error;}
  }
  activate(value) { this.scene.setActive(value); if (value) this.scene.resize(); }
  fit() {
    this.scene.fit();
    if(!this.reference.children.length)return;
    const box=new THREE.Box3().setFromObject(this.reference);
    for(const line of this.paths) box.expandByObject(line);
    for(const arm of this.scene.arms) if(arm.robot.visible) box.expandByObject(arm.robot);
    if(box.isEmpty())return;
    const center=box.getCenter(new THREE.Vector3());
    const radius=Math.max(.25,box.getSize(new THREE.Vector3()).length()/2);
    const halfFov=THREE.MathUtils.degToRad(this.scene.camera.fov)/2;
    const distance=radius/Math.sin(Math.min(halfFov,Math.atan(Math.tan(halfFov)*this.scene.camera.aspect)))*1.15;
    this.scene.controls.target.copy(center);
    this.scene.camera.position.copy(center).add(new THREE.Vector3(1.2,-1.5,1).normalize().multiplyScalar(distance));
    this.scene.controls.update();
  }
  dispose() { this.abort.abort(); this.scene.dispose(); }
}
