import * as THREE from './three.module.min.js';
import { OrbitControls } from './OrbitControls.js';
import { forwardKinematics, transform, Trail } from './robot-kinematics.js';

// CAD files in the local ARX model are binary STL; also support ASCII STL.
export function parseSTL(buffer) {
  const view = new DataView(buffer);
  let positions;
  if (buffer.byteLength >= 84 && 84 + view.getUint32(80, true) * 50 === buffer.byteLength) {
    const triangles = view.getUint32(80, true);
    positions = new Float32Array(triangles * 9);
    for (let i = 0; i < triangles; i++) {
      for (let j = 0; j < 9; j++) positions[i * 9 + j] = view.getFloat32(84 + i * 50 + 12 + j * 4, true);
    }
  } else {
    const text = new TextDecoder().decode(buffer);
    const values = [...text.matchAll(/vertex\s+([-+\d.eE]+)\s+([-+\d.eE]+)\s+([-+\d.eE]+)/g)]
      .flatMap(match => match.slice(1).map(Number));
    if (!values.length || values.length % 9 || !values.every(Number.isFinite)) throw Error('无效的 STL 网格');
    positions = new Float32Array(values);
  }
  const geometry = new THREE.BufferGeometry();
  geometry.setAttribute('position', new THREE.BufferAttribute(positions, 3));
  geometry.computeVertexNormals();
  geometry.computeBoundingSphere();
  return geometry;
}

function label(text, color) {
  const canvas = document.createElement('canvas');
  canvas.width = 320; canvas.height = 64;
  const ctx = canvas.getContext('2d');
  ctx.fillStyle = color; ctx.font = 'bold 30px sans-serif'; ctx.textAlign = 'center';
  ctx.fillText(text, 160, 44);
  const texture = new THREE.CanvasTexture(canvas);
  const sprite = new THREE.Sprite(new THREE.SpriteMaterial({map: texture, depthTest: false}));
  sprite.scale.set(.32, .064, 1);
  return sprite;
}

export class RobotScene {
  constructor(container, model) {
    this.model = model;
    this.container = container;
    this.scene = new THREE.Scene();
    this.scene.background = new THREE.Color();
    this.renderer = new THREE.WebGLRenderer({antialias: true, preserveDrawingBuffer: true});
    this.renderer.setPixelRatio(Math.min(devicePixelRatio || 1, 2));
    this.renderer.domElement.setAttribute('aria-label', '机械臂姿态与末端空间轨迹，可拖动旋转、滚轮缩放');
    container.prepend(this.renderer.domElement);
    this.camera = new THREE.PerspectiveCamera(42, 1, .005, 100);
    this.camera.up.set(0, 0, 1);
    this.controls = new OrbitControls(this.camera, this.renderer.domElement);
    this.controls.enableDamping = true;
    this.controls.minDistance = .1; this.controls.maxDistance = 15;
    const grid = new THREE.GridHelper(3, 30);
    grid.rotation.x = Math.PI / 2; grid.position.z = -.01;
    this.scene.add(grid);
    this.applyAppearance = () => {
      const style = getComputedStyle(document.documentElement);
      this.scene.background.set(style.getPropertyValue('--scene-bg').trim() || '#f3f6fb');
      const center = new THREE.Color(style.getPropertyValue('--scene-axis').trim() || '#bdcadc');
      const line = new THREE.Color(style.getPropertyValue('--scene-grid').trim() || '#dce4ee');
      const colors = grid.geometry.getAttribute('color');
      for (let i = 0; i < colors.count; i++) {
        const color = Math.floor(i / 4) === 15 ? center : line;
        colors.setXYZ(i, color.r, color.g, color.b);
      }
      colors.needsUpdate = true;
    };
    this.applyAppearance();
    window.addEventListener('appearance-changed', this.applyAppearance);
    this.scene.add(new THREE.HemisphereLight('#ffffff', '#627286', 2.5));
    const light = new THREE.DirectionalLight('#ffffff', 3);
    light.position.set(1, -2, 4); this.scene.add(light);
    this.geometryCache = new Map();
    this.arms = model.instances.map((spec, index) => {
      const color = ['#377cdb', '#e48140', '#23a58a', '#a175ce'][index % 4];
      const group = new THREE.Group();
      group.matrixAutoUpdate = false;
      group.matrix.copy(transform(spec.display_offset).multiply(transform(spec.base_xyz, spec.base_rpy)));
      this.scene.add(group);
      const axes = new THREE.AxesHelper(.16); group.add(axes);
      const title = label(spec.label + ' · 基座', color); title.position.set(-.12, 0, -.06); group.add(title);
      const robot = new THREE.Group(); robot.visible = false; group.add(robot);
      const links = new Map(model.links.map(link => {
        const object = new THREE.Group(); object.matrixAutoUpdate = false; robot.add(object);
        return [link.name, object];
      }));
      const bones = new THREE.LineSegments(new THREE.BufferGeometry(), new THREE.LineBasicMaterial({color, depthTest: false, transparent: true, opacity: .65}));
      bones.renderOrder = 2; robot.add(bones);
      const joints = new THREE.Points(new THREE.BufferGeometry(), new THREE.PointsMaterial({color, size: .018, depthTest: false}));
      joints.renderOrder = 3; robot.add(joints);
      const marker = new THREE.Mesh(new THREE.SphereGeometry(.012, 16, 12), new THREE.MeshBasicMaterial({color}));
      robot.add(marker);
      const toolAxes = new THREE.AxesHelper(.08); robot.add(toolAxes);
      const trail = new Trail();
      const geometry = new THREE.BufferGeometry();
      geometry.setAttribute('position', new THREE.BufferAttribute(trail.vertices, 3).setUsage(THREE.DynamicDrawUsage));
      geometry.setDrawRange(0, 0);
      const line = new THREE.LineSegments(geometry, new THREE.LineBasicMaterial({color}));
      line.frustumCulled = false; group.add(line);
      return {spec, color, group, robot, links, bones, joints, marker, toolAxes, trail, line, fresh: false};
    });
    this.observer = new ResizeObserver(() => this.resize()); this.observer.observe(container);
    this.resize(); this.fit();
  }
  async loadMeshes(signal) {
    const failures = [];
    await Promise.all(this.model.links.flatMap(link => link.visuals.map(async visual => {
      try {
        if (!this.geometryCache.has(visual.url)) {
          this.geometryCache.set(visual.url, fetch(visual.url, {signal}).then(async response => {
            if (!response.ok) throw Error(`网格加载失败 ${response.status}`);
            return parseSTL(await response.arrayBuffer());
          }));
        }
        const geometry = await this.geometryCache.get(visual.url);
        if (signal.aborted || this.disposed) { geometry.dispose(); return; }
        for (const arm of this.arms) {
          const material = new THREE.MeshStandardMaterial({color: arm.color, roughness: .62, metalness: .25, transparent: true, opacity: .72});
          const mesh = new THREE.Mesh(geometry, material);
          mesh.matrixAutoUpdate = false;
          mesh.matrix.copy(transform(visual.origin.xyz, visual.origin.rpy).scale(new THREE.Vector3(...visual.scale)));
          arm.links.get(link.name).add(mesh);
        }
      } catch (error) { if (!signal.aborted) failures.push(link.name); }
    })));
    return failures;
  }
  setActive(active) {
    this.renderer.setAnimationLoop(active ? () => {
      this.controls.update(); this.renderer.render(this.scene, this.camera);
    } : null);
  }
  resize() {
    const width = this.container.clientWidth, height = this.container.clientHeight;
    if (!width || !height) return;
    this.camera.aspect = width / height; this.camera.updateProjectionMatrix();
    this.renderer.setSize(width, height, false);
  }
  fit() {
    const box = new THREE.Box3();
    for (const arm of this.arms) {
      arm.group.updateMatrixWorld(true);
      const base = new THREE.Vector3().applyMatrix4(arm.group.matrixWorld);
      box.expandByPoint(base);
      if (arm.robot.visible) box.expandByObject(arm.robot);
      for (let i = 0; i < arm.trail.count * 6; i += 3) {
        box.expandByPoint(new THREE.Vector3().fromArray(arm.trail.vertices, i).applyMatrix4(arm.group.matrixWorld));
      }
    }
    const center = box.isEmpty() ? new THREE.Vector3(0, 0, .2) : box.getCenter(new THREE.Vector3());
    const radius = Math.max(.5, box.getSize(new THREE.Vector3()).length() / 2);
    const fov = THREE.MathUtils.degToRad(this.camera.fov) / 2;
    const distance = radius / Math.sin(Math.min(fov, Math.atan(Math.tan(fov) * this.camera.aspect))) * 1.2;
    this.controls.target.copy(center);
    this.camera.position.copy(center).add(new THREE.Vector3(1.2, -1.5, 1).normalize().multiplyScalar(distance));
    this.controls.update();
  }
  gap() {
    for (const arm of this.arms) { arm.trail.gap(); arm.robot.visible = false; arm.fresh = false; }
  }
  clear() {
    for (const arm of this.arms) { arm.trail.clear(); arm.line.geometry.setDrawRange(0, 0); }
  }
  update(snapshot) {
    const results = [];
    for (const arm of this.arms) {
      const pose = forwardKinematics(this.model, arm.spec, snapshot);
      if (!pose) { arm.robot.visible = false; arm.fresh = false; arm.trail.gap(); results.push(null); continue; }
      arm.robot.visible = true; arm.fresh = true;
      for (const [name, matrix] of pose.local) arm.links.get(name).matrix.copy(matrix);
      const points = [...pose.local.values()].map(matrix => new THREE.Vector3().setFromMatrixPosition(matrix));
      const segments = this.model.joints.flatMap(j => [j.parent, j.child].map(name => new THREE.Vector3().setFromMatrixPosition(pose.local.get(name))));
      arm.bones.geometry.setFromPoints(segments);
      arm.joints.geometry.setFromPoints(points);
      arm.marker.position.copy(pose.point);
      arm.toolAxes.position.copy(pose.point);
      arm.toolAxes.quaternion.setFromRotationMatrix(pose.local.get(arm.spec.tool.link));
      if (arm.trail.append(pose.point, snapshot.sample_id ?? snapshot.timestamp)) {
        arm.line.geometry.attributes.position.needsUpdate = true;
        arm.line.geometry.setDrawRange(0, arm.trail.count * 2);
      }
      const point = arm.spec.calibrated ? pose.point.clone().applyMatrix4(transform(arm.spec.base_xyz, arm.spec.base_rpy)) : pose.point;
      results.push(point.toArray());
    }
    if (!this.fitted && results.some(Boolean)) { this.fit(); this.fitted = true; }
    return results;
  }
  dispose() {
    window.removeEventListener('appearance-changed', this.applyAppearance);
    this.disposed = true; this.setActive(false); this.observer.disconnect(); this.controls.dispose();
    const geometries = new Set(), materials = new Set();
    this.scene.traverse(object => {
      if (object.geometry) geometries.add(object.geometry);
      if (object.material) materials.add(object.material);
    });
    for (const g of geometries) g.dispose();
    for (const m of materials) { m.map?.dispose(); m.dispose(); }
    this.renderer.dispose(); this.renderer.domElement.remove();
  }
}
