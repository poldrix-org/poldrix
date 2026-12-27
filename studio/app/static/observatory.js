/* Status → Observatory: the platform as an AI perceives it (docs/observatory.md, observatory.py).

   The stage is a fixed layout, no force simulation: x is the data's life (sources → ingest → store → transform → serve → out),
   z the workspaces as lanes (the busiest in front), y the agents' sky above the MCP membrane. A node keeps its place; a new one
   takes the next free slot in its cell. Every light on screen is a real event from /admin/observatory/stream: agents (MCP,
   REST) are amber comets that dive through their tool area's port on the membrane, people come through the small Studio gate
   in white, the platform's own work (runs, eventstreams) moves teal along the edges, failures ring red, governance violet.
   Particles are drawn by the GPU from (path, start, duration): nothing is moved per frame on the CPU. */
import * as THREE from "three";
import { OrbitControls } from "three/addons/controls/OrbitControls.js";
import { EffectComposer } from "three/addons/postprocessing/EffectComposer.js";
import { RenderPass } from "three/addons/postprocessing/RenderPass.js";
import { UnrealBloomPass } from "three/addons/postprocessing/UnrealBloomPass.js";
import { OutputPass } from "three/addons/postprocessing/OutputPass.js";

const OBS = window.OBS || {};
const SHOW = !!OBS.showcase;
const Q = SHOW ? "?showcase=1" : "";
const $ = (id) => document.getElementById(id);
// The two looks (docs/observatory.md, "Light and dark"); observatory.css has the same colours for the page around the scene.
// Dark draws light (added to the background, with bloom); on a light background added light would vanish, so there the same
// shapes are painted (normal blending, no bloom), in darker inks of the same meanings.
const LOOKS = {
  dark: { bg: "#0A0E16", agent: "#FFB547", person: "#DDE6F0", data: "#3FA7A0", fail: "#FF5A5F", gov: "#9B8CFF", node: "#8FA3C4", edge: "#34507A",
    wall: "#5E7BA8", port: "#4A5F80", floor: "#0F1622", line: "#1C2638", cool: "#5E93C8", warm: "#CFC8D8", hot: "#FF3B1F",
    ambient: ["#8EA2C0", 1.15], key: ["#DDE6F0", 1.1], rim: ["#5F7FB8", 1.4] },
  light: { bg: "#F4F6F9", agent: "#9A5B00", person: "#334155", data: "#0F766E", fail: "#C62828", gov: "#6D4AFF", node: "#5B6F91", edge: "#8FA3BF",
    wall: "#6B86AE", port: "#7C8FAD", floor: "#E6EBF2", line: "#C9D2DF", cool: "#3B78B5", warm: "#8A7FA0", hot: "#D92D0F",
    ambient: ["#FFFFFF", 2.3], key: ["#FFFFFF", 1.7], rim: ["#C9D8F0", 0.8] },
};
const root = document.documentElement;
let LIGHT = root.dataset.mode === "light";
const look = () => LOOKS[LIGHT ? "light" : "dark"];
const C = Object.fromEntries(["bg", "agent", "person", "data", "fail", "gov", "node", "edge", "wall", "port", "cool", "warm", "hot"].map((k) => [k, new THREE.Color(look()[k])]));
// weaker: towards the background (dark: less light)
const fade = (col, f) => LIGHT ? col.lerp(C.bg, 1 - f) : col.multiplyScalar(f);
const uLight = { value: LIGHT ? 1 : 0 };                     // (one uniform, shared by every material below)
const blend = () => LIGHT ? THREE.NormalBlending : THREE.AdditiveBlending;
const PAINT = `uniform float uLight;
    vec4 paint(vec3 c, float a) { return uLight > 0.5 ? linearToOutputTexel(vec4(c, min(a, 1.0))) : vec4(c * a, a); }`;
const STAGE_X = [-66, -40, -14, 12, 38, 64];
const STAGES = ["Sources", "Ingest", "Store", "Transform", "Serve", "Out"];
const KIND_STAGE = { ingest: 1, query: 2, govern: 2, act: 2, transform: 3, train: 4, serve: 4, export: 5 };
const KIND_AREA = { ingest: "Real-time", query: "SQL", govern: "Governance", act: "Admin", transform: "Pipelines", train: "ML", serve: "Reports", export: "Files" };
const MAX_LANES = 10, COLS = 4, DX = 3.6, DZ = 3.2, FIELD_COLS = 48;   // (lanes for the ~10 busiest workspaces; the rest are dots in the field)
const reduced = matchMedia("(prefers-reduced-motion: reduce)").matches;
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const hash = (s) => { let h = 2166136261; for (const ch of String(s)) { h ^= ch.charCodeAt(0); h = Math.imul(h, 16777619); } return (h >>> 0) / 4294967296; };
const fmt = (n) => n >= 1e9 ? (n / 1e9).toFixed(1) + "B" : n >= 1e6 ? (n / 1e6).toFixed(1) + "M" : n >= 1e4 ? (n / 1e3).toFixed(0) + "k" : String(Math.round(n));
const hhmmss = (t) => new Date(t).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });

// ── state ─────────────────────────────────────────────────────────────────
const nodes = new Map();        // id -> {id, kind, label, ws, pos: Vector3, goal: Vector3, appear, heat, hot: Color, scale, mesh, idx}
const edges = [];               // {from, to, kind, observed, a, b, c, act}
const out = new Map(), inn = new Map();       // node id -> edges
const lanes = new Map();        // ws -> {i, z, depth, label}
const cells = new Map();        // "lane:stage" -> next index
const slots = new Map();        // node id -> {lane, stage, idx}
const ports = new Map();        // area -> {name, pos, heat, tools}
const agents = new Map();       // agent id -> {id, who, pos, last, calls: [], heat}
const log = [];                 // events, last 30 minutes (client side, for inspect and the ticker)
const seen = new Set();
let wsNames = new Map(), graphSig = "", demoWs = null;
const field = [], fieldAt = new Map();                // the workspaces without a lane: [{ws, label, busy}], ws -> index
// The store column: one node per lakehouse, its tables inside it (observatory.group_tables); a lakehouse opened from its panel
// shows them one by one. groupOf: a grouped table's id -> its lakehouse's, so events on the table light, heat and rank the lakehouse.
const groupOf = new Map(), openLh = new Set();
if (!SHOW) try { for (const id of JSON.parse(localStorage.getItem("obs.open") || "[]")) if (typeof id === "string") openLh.add(id); } catch (_) { /* (no storage: all grouped) */ }
const fold = (id) => groupOf.get(id) || id;
const OTHER = "~other", busyOf = {}, activeWs = {};   // (activeWs: workspaces with events in the last minutes)
let refreshSoon = null;
const askedFor = {};
function refreshFor(ws) {                              // an event of a workspace the screen doesn't know: the graph again, soon
  if (refreshSoon || !ws || lanes.has(ws) || performance.now() - (askedFor[ws] || -1e9) < 300000) return;   // (one it won't show, e.g. a test's: not again for 5 minutes)
  askedFor[ws] = performance.now();
  refreshSoon = setTimeout(() => { refreshSoon = null; loadGraph(false, ws); }, 3000);
}
let itemsSoon = null, itemsAt = 0;
function refreshItems() {                              // an event names an item the screen hasn't drawn yet (made a moment ago): soon
  if (itemsSoon || performance.now() - itemsAt < 10000) return;
  itemsSoon = setTimeout(() => { itemsSoon = null; itemsAt = performance.now(); loadGraph(false); }, 2000);
}
function laneHead(ws) {                                // where an event without an item of its own lands: by the workspace's name
  if (!lanes.has(ws) && fieldAt.has(ws)) return fieldPos(fieldAt.get(ws));
  const L = lanes.get(ws) || lanes.get(OTHER);
  return new THREE.Vector3(-74, 0.8, L ? L.zs - L.depth / 2 : zMid);
}
let simTime = 0, paused = false, lastEventAt = 0, zMid = -20, zFront = 0, zBack = -40, started = performance.now() / 1000;
let serverOffset = 0, connected = false;
let selected = null, hovered = null, follow = null;

// ── renderer ──────────────────────────────────────────────────────────────
const canvas = $("obs-canvas");
let renderer;
try {
  renderer = new THREE.WebGLRenderer({ canvas, antialias: true, powerPreference: "high-performance" });
} catch (e) {
  renderer = null;
}
if (!renderer || !renderer.getContext()) {
  canvas.remove();
  const d = document.createElement("div");
  d.className = "obs-still";
  d.innerHTML = "<div><b>This screen can't draw the 3D view</b> (no WebGL).<br>The numbers and the live list keep running.</div>";
  document.body.prepend(d);
}
const scene = new THREE.Scene();
scene.background = C.bg;
scene.fog = new THREE.Fog(C.bg, 170, 380); scene.fog.color = C.bg;   // (the look's colour itself: a switch changes it)
const camera = new THREE.PerspectiveCamera(42, innerWidth / innerHeight, 0.5, 900);
camera.position.set(0, 150, 170);
const controls = renderer ? new OrbitControls(camera, canvas) : null;
if (controls) {
  controls.enableDamping = true; controls.dampingFactor = 0.06; controls.enablePan = false;
  controls.minAzimuthAngle = -0.62; controls.maxAzimuthAngle = 0.62;
  controls.minPolarAngle = 0.55; controls.maxPolarAngle = 1.42;
  controls.minDistance = 30; controls.maxDistance = 240;
  controls.target.set(0, 8, -20);
}
const ambient = new THREE.AmbientLight(...look().ambient); scene.add(ambient);
const key = new THREE.DirectionalLight(...look().key); key.position.set(-30, 80, 60); scene.add(key);
const rim = new THREE.DirectionalLight(...look().rim); rim.position.set(20, 30, -120); scene.add(rim);

// quality tiers: pixel ratio, real bloom (half resolution) only on high
const TIERS = { low: { dpr: 1, bloom: false }, medium: { dpr: Math.min(devicePixelRatio, 1.25), bloom: false }, high: { dpr: Math.min(devicePixelRatio, 1.5), bloom: true } };
let tier = "medium", tierAuto = true, composer = null, bloom = null;
function setTier(t) {
  tier = t;
  if (!renderer) return;
  renderer.setPixelRatio(TIERS[t].dpr);
  renderer.setSize(innerWidth, innerHeight, false);
  if (TIERS[t].bloom && !LIGHT && !composer) {
    composer = new EffectComposer(renderer);
    composer.addPass(new RenderPass(scene, camera));
    bloom = new UnrealBloomPass(new THREE.Vector2(innerWidth / 2, innerHeight / 2), 0.55, 0.5, 0.18);
    composer.addPass(bloom);
    composer.addPass(new OutputPass());
  }
  if (composer) composer.setSize(innerWidth, innerHeight);
  const b = $("obs-quality");
  if (b) b.textContent = "Quality: " + (tierAuto ? "auto (" + t + ")" : t);
}
if (renderer) setTier(innerWidth * devicePixelRatio > 2600 ? "medium" : "medium");
function frameView() {                         // (the whole canvas: wide() fits the scene into the free part of it)
  camera.aspect = innerWidth / innerHeight;
  camera.clearViewOffset();
  camera.updateProjectionMatrix();
}
frameView();
addEventListener("resize", () => {
  frameView();
  if (!userMoved && !follow) wide();              // (the default view fits the new size; a view someone chose stays)
  pMat.uniforms.uScale.value = aMat.uniforms.uScale.value = fMat.uniforms.uScale.value = innerHeight * 1.15;
  if (renderer) setTier(tier);
});

function dispose(o) {
  o.traverse?.((x) => { x.geometry?.dispose(); const m = x.material; if (Array.isArray(m)) m.forEach((y) => y.dispose()); else m?.dispose(); });
}
function clearGroup(g) { for (const c of [...g.children]) { g.remove(c); dispose(c); } }

// ── the GPU particle pool ─────────────────────────────────────────────────
// shape 0: a dot eased along a curve (a comet), 1: a ring growing in place, 3: a dot at constant speed (data)
const POOL = 12000;
const pGeo = new THREE.BufferGeometry();
const pA = new Float32Array(POOL * 3), pB = new Float32Array(POOL * 3), pC = new Float32Array(POOL * 3);
const pT = new Float32Array(POOL * 2).fill(-1), pCol = new Float32Array(POOL * 3), pS = new Float32Array(POOL * 2);
const attrs = { aA: [pA, 3], aB: [pB, 3], aC: [pC, 3], aT: [pT, 2], aCol: [pCol, 3], aS: [pS, 2] };
for (const [k, [arr, n]] of Object.entries(attrs)) {
  const at = new THREE.BufferAttribute(arr, n); at.setUsage(THREE.DynamicDrawUsage); pGeo.setAttribute(k, at);
}
pGeo.setAttribute("position", new THREE.BufferAttribute(new Float32Array(POOL * 3), 3));
pGeo.boundingSphere = new THREE.Sphere(new THREE.Vector3(), 1e5);
const pMat = new THREE.ShaderMaterial({
  transparent: true, depthWrite: false, blending: blend(),
  uniforms: { uTime: { value: 0 }, uScale: { value: innerHeight * 1.15 }, uLight },
  vertexShader: `
    attribute vec3 aA; attribute vec3 aB; attribute vec3 aC; attribute vec2 aT; attribute vec3 aCol; attribute vec2 aS;
    uniform float uTime; uniform float uScale; varying vec3 vCol; varying float vAge; varying float vShape;
    void main() {
      float age = (uTime - aT.x) / max(aT.y, 0.001);
      vShape = aS.y; vCol = aCol; vAge = age;
      if (age < 0.0 || age > 1.0 || aT.y <= 0.0) { gl_Position = vec4(2.0, 2.0, 2.0, 1.0); gl_PointSize = 0.0; return; }
      vec3 p;
      if (aS.y > 0.5 && aS.y < 1.5) { p = aA; }
      else {
        float t = aS.y > 2.5 ? age : age * age * (3.0 - 2.0 * age);
        p = mix(mix(aA, aB, t), mix(aB, aC, t), t);
      }
      vec4 mv = modelViewMatrix * vec4(p, 1.0);
      gl_Position = projectionMatrix * mv;
      float size = aS.x;
      if (aS.y > 0.5 && aS.y < 1.5) size *= 0.35 + age * 1.4; else size *= 1.0 - age * 0.25;
      gl_PointSize = clamp(size * uScale / -mv.z, 0.0, 220.0);
    }`,
  fragmentShader: PAINT + `
    varying vec3 vCol; varying float vAge; varying float vShape;
    void main() {
      vec2 d = gl_PointCoord - 0.5; float r = length(d) * 2.0;
      float a;
      if (vShape > 0.5 && vShape < 1.5) { a = smoothstep(0.62, 0.8, r) * (1.0 - smoothstep(0.86, 1.0, r)) * pow(1.0 - vAge, 1.6); }
      else { a = exp(-r * r * 5.0) + 0.6 * exp(-r * r * 40.0); a *= vShape > 2.5 ? 0.9 : 1.0 - vAge * 0.4; }
      if (a < 0.01) discard;
      gl_FragColor = paint(vCol, a);
    }`,
});
const particles = new THREE.Points(pGeo, pMat);
particles.frustumCulled = false;
particles.renderOrder = 5;
scene.add(particles);
let pNext = 0, pMin = Infinity, pMax = -1;
function spawn(a, b, c, t0, dur, col, size, shape) {
  const i = pNext; pNext = (pNext + 1) % POOL;
  pA.set([a.x, a.y, a.z], i * 3); pB.set([b.x, b.y, b.z], i * 3); pC.set([c.x, c.y, c.z], i * 3);
  pT[i * 2] = t0; pT[i * 2 + 1] = dur;
  pCol.set([col.r, col.g, col.b], i * 3);
  pS[i * 2] = size; pS[i * 2 + 1] = shape;
  pMin = Math.min(pMin, i); pMax = Math.max(pMax, i);
}
function flushParticles() {
  if (pMax < 0) return;
  for (const k of Object.keys(attrs)) {
    const at = pGeo.getAttribute(k), n = at.itemSize;
    at.clearUpdateRanges(); at.addUpdateRange(pMin * n, (pMax - pMin + 1) * n); at.needsUpdate = true;
  }
  pMin = Infinity; pMax = -1;
}
const ctrl = (a, c, lift) => new THREE.Vector3((a.x + c.x) / 2, Math.max(a.y, c.y) + lift, (a.z + c.z) / 2);
function comet(a, c, t0, dur, col, size, lift = 6, trail = 6) {
  const b = ctrl(a, c, lift);
  const n = trail * 2;
  for (let k = 0; k < n; k++) spawn(a, b, c, t0 - k * 0.016, dur, k ? fade(col.clone(), 0.6 * Math.pow(1 - k / n, 1.4)) : col, size * (k ? 0.75 * (1 - (k / n) * 0.7) : 1.5), 0);
}
const flow = (a, c, t0, dur, col, size = 1.6, lift) => spawn(a, ctrl(a, c, lift ?? 2 + a.distanceTo(c) * 0.12), c, t0, dur, col, size, 3);
const ring = (p, t0, dur, col, size = 10) => spawn(p, p, p, t0, dur, col, size, 1);

// ── the MCP layer: a curved wall behind the stage, its ports; the people's gate in front ──
// Agents live beyond the wall; everything they do comes through a port on it. People come in from the viewer's side.
const WALL_R = 300, WALL_H = 30, WALL_W = 176;     // (just the ports' row: the stage gets the height)
const wallZ = (x) => zBack - 14 + (x * x) / (2 * WALL_R);
const PORT_Y = 15;
let membrane = null;
const hits = Array.from({ length: 8 }, () => new THREE.Vector4(0, 0, -100, 0));
let hitNext = 0;
function buildMembrane() {
  if (membrane) { scene.remove(membrane); dispose(membrane); }
  const segX = 96, segY = 10;
  const g = new THREE.BufferGeometry(), pos = [], uv = [], idx = [];
  for (let j = 0; j <= segY; j++) for (let i = 0; i <= segX; i++) {
    const x = -WALL_W / 2 + (WALL_W * i) / segX, y = (WALL_H * j) / segY;
    pos.push(x, y, wallZ(x)); uv.push(i / segX, j / segY);
  }
  for (let j = 0; j < segY; j++) for (let i = 0; i < segX; i++) {
    const a = j * (segX + 1) + i, b = a + 1, c = a + segX + 1, d = c + 1;
    idx.push(a, b, c, b, d, c);
  }
  g.setAttribute("position", new THREE.Float32BufferAttribute(pos, 3));
  g.setAttribute("uv", new THREE.Float32BufferAttribute(uv, 2));
  g.setIndex(idx);
  const m = new THREE.ShaderMaterial({
    transparent: true, depthWrite: false, side: THREE.DoubleSide, blending: blend(),
    uniforms: { uTime: { value: 0 }, uReveal: { value: 0 }, uHits: { value: hits }, uAgent: { value: C.agent }, uEdge: { value: C.wall }, uLight },
    vertexShader: `varying vec2 vUv; varying vec3 vP; void main() { vUv = uv; vP = position; gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0); }`,
    fragmentShader: PAINT + `
      uniform float uTime; uniform float uReveal; uniform vec4 uHits[8]; uniform vec3 uAgent; uniform vec3 uEdge;
      varying vec2 vUv; varying vec3 vP;
      void main() {
        float top = 1.0 - smoothstep(0.0, 0.035, 1.0 - vUv.y);
        float foot = 1.0 - smoothstep(0.0, 0.25, vUv.y);
        float ends = smoothstep(0.0, 0.14, min(vUv.x, 1.0 - vUv.x));
        float sweep = 1.0 - smoothstep(uReveal * 1.15 - 0.15, uReveal * 1.15, abs(vUv.x - 0.5) * 2.0);
        float band = smoothstep(0.0, 0.5, vUv.y) * (1.0 - smoothstep(0.5, 1.0, vUv.y));
        float a = (0.16 + 0.08 * band + top * 0.8 + foot * 0.05) * ends * sweep;
        vec3 col = uEdge * a;
        for (int i = 0; i < 8; i++) {
          float age = uTime - uHits[i].z;
          if (age > 0.0 && age < 1.8) {
            float d = distance(vP.xy, uHits[i].xy);
            float rip = exp(-pow((d - age * 14.0) * 0.8, 2.0)) * pow(1.0 - age / 1.8, 2.0);
            col += uAgent * rip * 0.5 * ends; a += rip * 0.5 * ends;
          }
        }
        gl_FragColor = uLight > 0.5 ? paint(col / max(a, 0.001), a) : vec4(col, a);
      }`,
  });
  membrane = new THREE.Mesh(g, m);
  membrane.renderOrder = 4;
  scene.add(membrane);
}
const portMeshes = new THREE.Group(); scene.add(portMeshes);
const portGeo = new THREE.RingGeometry(1.6, 2.3, 48), portFill = new THREE.CircleGeometry(1.6, 32);
function buildPorts() {
  for (const c of [...portMeshes.children]) { portMeshes.remove(c); c.material.dispose(); }   // (the ring and disc geometries are shared)
  const areas = (OBS.tools && OBS.tools.areas) || [];
  areas.forEach((a, i) => {
    const x = -74 + (148 * (i + 0.5)) / areas.length, p = new THREE.Vector3(x, PORT_Y + (i % 2 ? 4 : -4), wallZ(x) + 0.05);   // (low, high, low …: each label on its port's outer side)
    const mat = new THREE.MeshBasicMaterial({ color: C.port.clone(), transparent: true, side: THREE.DoubleSide, depthWrite: false, blending: blend() });
    const mesh = new THREE.Mesh(portGeo, mat); mesh.position.copy(p); mesh.rotation.y = -Math.atan(x / WALL_R); portMeshes.add(mesh);
    const fill = new THREE.Mesh(portFill, new THREE.MeshBasicMaterial({ color: C.port, transparent: true, opacity: 0.12, depthWrite: false, side: THREE.DoubleSide }));
    fill.position.copy(p); fill.rotation.y = mesh.rotation.y; portMeshes.add(fill);
    const old = ports.get(a.name);
    ports.set(a.name, { name: a.name, pos: p, heat: old ? old.heat : 0, tools: a.tools, mesh, i });
  });
}
const gatePos = () => new THREE.Vector3(0, 4, zFront + 12);    // (front right: people come in from the viewer's side)
let gate = null;
function buildGate() {
  if (gate) { scene.remove(gate); dispose(gate); }
  gate = new THREE.Mesh(new THREE.TorusGeometry(2.4, 0.1, 8, 48), new THREE.MeshBasicMaterial({ color: fade(C.person.clone(), 0.45), transparent: true, opacity: 0.85 }));
  gate.position.copy(gatePos()); gate.visible = false; scene.add(gate);   // (people have their own figures now)
}

// ── nodes ─────────────────────────────────────────────────────────────────
const SHAPES = {
  lakehouse: new THREE.CylinderGeometry(1.6, 1.6, 0.55, 28),
  table: new THREE.BoxGeometry(1.15, 0.35, 1.15),
  job: (() => { const g = new THREE.CapsuleGeometry(0.42, 1.3, 4, 10); g.rotateZ(Math.PI / 2); return g; })(),
  eventstream: (() => { const g = new THREE.CylinderGeometry(0.34, 0.34, 2.4, 14, 1, true); g.rotateZ(Math.PI / 2); return g; })(),
  model: new THREE.IcosahedronGeometry(0.95, 0),
  card: new THREE.BoxGeometry(1.6, 1.05, 0.1),
  source: new THREE.OctahedronGeometry(0.85, 0),
};
const SHAPE_OF = { lakehouse: "lakehouse", table: "table", pipeline: "job", notebook: "job", sparkjob: "job", copyjob: "job", mirror: "job", alert: "job",
  eventstream: "eventstream", model: "model", report: "card", dataagent: "card", app: "card", source: "source" };
const NAMES = { lakehouse: "Lakehouse", table: "Table", pipeline: "Pipeline", notebook: "Notebook", sparkjob: "Spark job", copyjob: "Copy job", mirror: "Mirrored database",
  alert: "Alert", eventstream: "Eventstream", model: "Semantic model", report: "Report", dataagent: "Data agent", app: "App", source: "Source" };
const LAKEHOUSE_MAX = 1.5;      // a lakehouse at most 1.5 times its shape (radius 2.4), however many tables it holds and however busy
const meshes = new Map();
const nodeMat = new THREE.MeshStandardMaterial({ color: 0xffffff, flatShading: true, metalness: 0.15, roughness: 0.7 });
function cellPos(n) {
  const s = slots.get(n.id), L = lanes.get(n.ws), k = L.scale || 1;
  const col = s.idx % COLS, row = Math.floor(s.idx / COLS);
  return new THREE.Vector3(STAGE_X[s.stage] + (col - (COLS - 1) / 2) * DX * k, n.kind === "lakehouse" ? 0.3 : 0.6, L.z - 2.5 * k - row * DZ * k);
}
function fieldPos(i) {
  const L = lanes.get(OTHER), col = i % FIELD_COLS, row = Math.floor(i / FIELD_COLS);
  return new THREE.Vector3(-70 + (140 * col) / (FIELD_COLS - 1), 0.35, (L ? L.z : zBack) - 2 - row * 2.2);
}
function layoutLanes() {
  const order = [...lanes.values()].sort((a, b) => a.i - b.i);
  let z = 0;
  for (const L of order) {
    let rows = 1;
    for (let s = 0; s < 6; s++) rows = Math.max(rows, Math.ceil((Math.max(-1, ...(cells.get(L.ws + ":" + s) || [-1])) + 1) / COLS));
    L.z = z; if (L.zs === undefined) L.zs = z;
    L.depth = L.ws === OTHER ? (field.length ? Math.ceil(field.length / FIELD_COLS) * 2.2 + 4 : 0) : (rows * DZ + 4) * (L.scale || 1);
    z -= L.depth + 1.5;
  }
  zFront = 0; zBack = z; zMid = (zFront + zBack) / 2;
}
function rebuildMeshes() {
  for (const m of meshes.values()) { scene.remove(m); m.dispose(); }      // (shapes and the material are shared, kept)
  meshes.clear();
  const by = new Map();
  for (const n of nodes.values()) { const s = SHAPE_OF[n.kind] || "source"; if (!by.has(s)) by.set(s, []); by.get(s).push(n); }
  for (const [s, list] of by) {
    const m = new THREE.InstancedMesh(SHAPES[s], nodeMat, list.length);
    m.instanceMatrix.setUsage(THREE.DynamicDrawUsage);
    list.forEach((n, i) => { n.mesh = m; n.idx = i; m.setColorAt(i, C.node); });
    m.userData.list = list;
    meshes.set(s, m); scene.add(m);
  }
}
const UP = new THREE.Vector3(0, 1, 0), _m = new THREE.Matrix4(), _q = new THREE.Quaternion(), _s = new THREE.Vector3(), _c = new THREE.Color();
const easeBack = (t) => { const c1 = 1.4, c3 = c1 + 1; return 1 + c3 * Math.pow(t - 1, 3) + c1 * Math.pow(t - 1, 2); };
// Temperature: an item's recent load (the ranking's score: CPU seconds, halving every 3.5 minutes; see recompute) as 0 cool … 1 hot.
// Each event warms it at once; it heats quickly and cools slowly. Ice blue → a pale neutral → red-hot (not through amber: that's
// an AI agent here). A failure is a red ring that flashes and fades; a hot item glows for as long as it's busy. The bloom gives the
// hottest a halo.
function tempColor(out, t) {
  if (t < 0.5) out.copy(C.cool).lerp(C.warm, t / 0.5); else out.copy(C.warm).lerp(C.hot, (t - 0.5) / 0.5);
  return LIGHT ? out : out.multiplyScalar(1 + 0.6 * Math.max(0, t - 0.6) / 0.4);
}
function updateNodes(dt, now) {
  for (const m of meshes.values()) {
    const list = m.userData.list;
    for (let i = 0; i < list.length; i++) {
      const n = list[i];
      n.pos.lerp(n.goal, 1 - Math.exp(-dt * 2.5));
      const t = Math.min(1, Math.max(0, (now - n.appear) / 0.8));
      const tg = n.target || 0; n.temp = n.temp || 0;
      n.temp += (tg - n.temp) * (1 - Math.exp(-dt * (tg > n.temp ? 2.5 : 0.35)));     // (heats quickly, cools slowly)
      let s = (t <= 0 ? 0.0001 : reduced ? 1 : easeBack(t)) * n.scale * (lanes.get(n.ws)?.scale || 1) * (1 + 0.4 * n.temp);
      if (n.kind === "lakehouse" && s > LAKEHOUSE_MAX) s = LAKEHOUSE_MAX;   // (tables, a busy lane and heat multiply: kept to a size)
      if (n.temp > 0.75 && !reduced) s *= 1 + 0.03 * Math.sin(now * 9 + n.phase * 7);        // (the hottest shimmer)
      if (n.breath > now) s *= 1 + 0.12 * Math.sin((n.breath - now) * 5);
      if (n === selected || n === hovered) s *= 1.15;
      _q.identity();
      if (n.kind === "model") _q.setFromAxisAngle(UP, now * 0.2 + n.phase);
      m.setMatrixAt(i, _m.compose(n.pos, _q, _s.set(s, s, s)));
      n.heat *= Math.exp(-dt * 1.4);
      tempColor(_c, n.temp).lerp(n.hot, Math.min(1, n.heat) * 0.85);
      if (meOnly && !(n.temp > 0.02)) fade(_c, 0.35);
      if (n === selected) _c.lerp(C.person, 0.25);
      m.setColorAt(i, _c);
    }
    m.instanceMatrix.needsUpdate = true;
    if (m.instanceColor) m.instanceColor.needsUpdate = true;
  }
}
function heat(n, col, amount = 1) {
  if (!n || !n.hot) return;
  n.hot.copy(col); n.heat = Math.min(1.4, n.heat + amount);
  n.target = Math.min(1, (n.target || 0) + 0.06);          // (each event warms it now; the ranking settles it every 4 s)
}

// ── edges ─────────────────────────────────────────────────────────────────
let edgeSolid = null, edgeDash = null;
const SEG = 14;
function edgeCurve(e) {
  const a = nodes.get(e.from).goal, c = nodes.get(e.to).goal;
  e.a = a; e.c = c; e.b = ctrl(a, c, 2 + a.distanceTo(c) * 0.12);
}
function rebuildEdges() {
  for (const o of [edgeSolid, edgeDash]) if (o) { scene.remove(o); dispose(o); }
  const make = (list, dashed) => {
    const pos = new Float32Array(list.length * SEG * 6), col = new Float32Array(list.length * SEG * 6);
    list.forEach((e, k) => {
      edgeCurve(e);
      let prev = e.a;
      for (let i = 1; i <= SEG; i++) {
        const t = i / SEG, p = new THREE.Vector3().copy(e.a).lerp(e.b, t).lerp(new THREE.Vector3().copy(e.b).lerp(e.c, t), t);
        pos.set([prev.x, prev.y, prev.z, p.x, p.y, p.z], (k * SEG + i - 1) * 6);
        prev = p;
      }
      e.cIdx = k * SEG * 6; e.cArr = col;
    });
    const g = new THREE.BufferGeometry();
    g.setAttribute("position", new THREE.BufferAttribute(pos, 3));
    g.setAttribute("color", new THREE.BufferAttribute(col, 3));
    const mat = dashed ? new THREE.LineDashedMaterial({ vertexColors: true, dashSize: 0.6, gapSize: 0.7, transparent: true, opacity: 0.8 })
      : new THREE.LineBasicMaterial({ vertexColors: true, transparent: true, opacity: 0.9 });
    const l = new THREE.LineSegments(g, mat);
    if (dashed) l.computeLineDistances();
    scene.add(l);
    return l;
  };
  const shown = edges.filter((e) => e.kind !== "holds" && nodes.has(e.from) && nodes.has(e.to));
  edgeSolid = make(shown.filter((e) => e.observed), false);
  edgeDash = make(shown.filter((e) => !e.observed), true);
  paintEdges(0);
}
function paintEdges(dt) {
  for (const e of edges) {
    if (!e.cArr) continue;
    e.act *= Math.exp(-dt / 90);                    // brightness = the last minutes' traffic
    _c.copy(C.edge).lerp(C.data, Math.min(1, e.act / 6) * 0.75);
    for (let i = 0, j = e.cIdx; i < SEG * 2; i++, j += 3) { e.cArr[j] = _c.r; e.cArr[j + 1] = _c.g; e.cArr[j + 2] = _c.b; }
  }
  for (const o of [edgeSolid, edgeDash]) if (o) o.geometry.getAttribute("color").needsUpdate = true;
}

// ── lanes and the stage ───────────────────────────────────────────────────
const floors = new THREE.Group(); scene.add(floors);
const fGeo = new THREE.BufferGeometry();
let fHeat = new Float32Array(0), fCol = new Float32Array(0);
const fMat = new THREE.ShaderMaterial({
  transparent: true, depthWrite: false, blending: blend(), uniforms: { uScale: { value: innerHeight * 1.15 }, uLight, uIdle: { value: new THREE.Color() } },
  vertexShader: `attribute float aHeat; attribute vec3 aCol; varying float vH; varying vec3 vC; uniform float uScale;
    void main() { vH = aHeat; vC = aCol; vec4 mv = modelViewMatrix * vec4(position, 1.0); gl_Position = projectionMatrix * mv; gl_PointSize = (1.6 + aHeat * 5.0) * uScale / -mv.z; }`,
  fragmentShader: PAINT + `uniform vec3 uIdle; varying float vH; varying vec3 vC; void main() { float r = length(gl_PointCoord - 0.5) * 2.0; float a = exp(-r * r * 5.0) * (0.35 + vH);
    if (a < 0.02) discard; gl_FragColor = paint(mix(uIdle, vC, min(1.0, vH)), a); }`,
});
const fieldIdle = () => LIGHT ? fMat.uniforms.uIdle.value.copy(C.node) : fMat.uniforms.uIdle.value.setRGB(0.38, 0.46, 0.6, THREE.LinearSRGBColorSpace);
fieldIdle();
const fieldPoints = new THREE.Points(fGeo, fMat); fieldPoints.frustumCulled = false; scene.add(fieldPoints);
function buildField() {
  const n = field.length, pos = new Float32Array(n * 3), oldHeat = new Map(field.map((f, i) => [f.ws, 0]));
  for (const [ws, i] of fieldAt) if (i < fHeat.length) oldHeat.set(ws, fHeat[i]);
  fHeat = new Float32Array(n); fCol = new Float32Array(n * 3);
  fieldAt.clear();
  field.forEach((f, i) => { const p = fieldPos(i); pos.set([p.x, p.y, p.z], i * 3); fieldAt.set(f.ws, i); fHeat[i] = oldHeat.get(f.ws) || 0; fCol.set([C.data.r, C.data.g, C.data.b], i * 3); });
  fGeo.setAttribute("position", new THREE.BufferAttribute(pos, 3));
  fGeo.setAttribute("aHeat", new THREE.BufferAttribute(fHeat, 1));
  fGeo.setAttribute("aCol", new THREE.BufferAttribute(fCol, 3));
}
function lightField(ws, col) {
  const i = fieldAt.get(ws);
  if (i === undefined) return null;
  fHeat[i] = 1.4; fCol.set([col.r, col.g, col.b], i * 3);
  return fieldPos(i);
}
function buildFloors() {
  clearGroup(floors);
  buildField();
  for (const L of lanes.values()) {
    if (L.depth <= 0) continue;                     // (the other lane with nobody in it)
    const g = new THREE.PlaneGeometry(156, L.depth); g.rotateX(-Math.PI / 2);
    const m = new THREE.Mesh(g, new THREE.MeshBasicMaterial({ color: look().floor, transparent: true, opacity: L.i % 2 ? 0.7 : 0.9, depthWrite: false }));
    m.position.set(0, -0.3, L.zs - L.depth / 2); m.userData.lane = L; floors.add(m);
    if (L.fresh) { L.fresh = false; ring(new THREE.Vector3(-60, 0.5, L.z - L.depth / 2), simTime, 1.6, C.agent, 20); }
    if (L.ws === demoWs) {
      const e = new THREE.Mesh(new THREE.PlaneGeometry(0.5, L.depth).rotateX(-Math.PI / 2), new THREE.MeshBasicMaterial({ color: C.agent, transparent: true, opacity: 0.5, depthWrite: false }));
      e.position.set(-78, -0.25, L.z - L.depth / 2); floors.add(e);
    }
  }
  for (let s = 1; s < 6; s++) {
    const x = (STAGE_X[s - 1] + STAGE_X[s]) / 2;
    const g = new THREE.BufferGeometry().setFromPoints([new THREE.Vector3(x, -0.25, zFront + 2), new THREE.Vector3(x, -0.25, zBack - 2)]);
    floors.add(new THREE.Line(g, new THREE.LineBasicMaterial({ color: look().line })));
  }
}

// ── the graph ─────────────────────────────────────────────────────────────
async function loadGraph(first, hint = "") {
  let g;
  try {
    const top = [...ranks.ws.values()].sort((a, b) => b.score - a.score).slice(0, MAX_LANES).map((r) => r.key);
    const shown = [...new Set([...lanes.keys(), ...top])].filter((ws) => ws !== OTHER && /^[0-9a-f-]{36}$/.test(ws)).slice(0, 20).join(",");
    const extra = (showTests ? "&tests=1" : "") + (openLh.size ? "&open=" + encodeURIComponent([...openLh].slice(0, 20).join(",")) : "")
      + (SHOW ? "" : (hint ? "&ws=" + encodeURIComponent(hint) : "") + (shown ? "&keep=" + encodeURIComponent(shown) : ""));
    const r = await fetch("/admin/observatory/graph" + (Q || "?") + extra.replace(/^&/, Q ? "&" : ""), { headers: { accept: "application/json" } });
    if (!r.ok) throw new Error(r.status);
    g = await r.json();
    testWs = new Set(g.tests || []);
  } catch (e) {
    if (first) setTimeout(() => loadGraph(true), 5000);
    return;
  }
  const now = performance.now() / 1000;
  const wsNodes = g.nodes.filter((n) => n.kind === "workspace");
  demoWs = g.demo || null;
  wsNames = new Map(wsNodes.map((n) => [n.ws, n.label]));
  const items = g.nodes.filter((n) => n.kind !== "workspace");
  groupOf.clear();
  for (const n of items) if (n.kind === "lakehouse" && !n.open) for (const t of n.tables || []) groupOf.set(t.id, n.id);
  // real estate follows activity: lanes for the busiest workspaces (a lane stays unless another is clearly busier: no flicker),
  // sized by how busy they are; every other workspace is a dot in the field at the back, lit when it acts
  const cand = wsNodes.filter((w) => w.items !== null && w.items !== undefined).sort((a, b) => (b.busy || 0) - (a.busy || 0));
  const canLane = new Set(cand.map((w) => w.ws));
  for (const ws of [...lanes.keys()]) if (ws !== OTHER && !canLane.has(ws)) lanes.delete(ws);
  recompute();
  for (const w of wsNodes) busyOf[w.ws] = ranks.ws.size ? scoreOf(w.ws) : (w.busy || 0);
  cand.sort((a, b) => busyOf[b.ws] - busyOf[a.ws]);
  for (const w of cand) {
    if (lanes.has(w.ws)) continue;
    const mine = [...lanes.values()].filter((L) => L.ws !== OTHER);
    if (mine.length >= MAX_LANES) {
      const weakest = mine.filter((L) => performance.now() - (activeWs[L.ws] || 0) > 120000).sort((a, b) => busyOf[a.ws] - busyOf[b.ws])[0];
      if (!weakest || busyOf[w.ws] <= busyOf[weakest.ws] * 1.3 + 0.5) continue;
      lanes.delete(weakest.ws);
    }
    lanes.set(w.ws, { i: lanes.size + 1000, z: 0, depth: 6, label: w.label + (w.test ? " · test" : ""), ws: w.ws, scale: 1, fresh: !first });
  }
  if (!lanes.has(OTHER)) lanes.set(OTHER, { i: 99999, z: 0, depth: 6, label: "Other workspaces", ws: OTHER, scale: 1 });
  const maxB = Math.max(1, ...[...lanes.keys()].filter((ws) => ws !== OTHER).map((ws) => busyOf[ws] || 0));
  for (const L of lanes.values()) if (L.ws !== OTHER) L.scale = 0.7 + 0.9 * Math.log1p(busyOf[L.ws] || 0) / Math.log1p(maxB);
  field.length = 0;
  for (const w of wsNodes.filter((w) => !lanes.has(w.ws)).sort((a, b) => (a.ws < b.ws ? -1 : 1))) field.push({ ws: w.ws, label: w.label, busy: w.busy || 0 });
  for (const L of lanes.values()) L.label = L.ws === OTHER ? `Other workspaces (${field.length})` : wsNames.get(L.ws) || L.label;
  const keep = new Set();
  const sorted = items.filter((n) => lanes.has(n.ws)).sort((a, b) => (a.slot ?? 0) - (b.slot ?? 0));   // (the other lane has none: just where the rest's work lands)
  let added = false;
  for (const n of sorted) {
    keep.add(n.id);
    if (!slots.has(n.id)) {
      const stage = Math.max(0, n.stage ?? 3), k = n.ws + ":" + stage;
      if (!cells.has(k)) cells.set(k, new Set());
      const used = cells.get(k);
      let idx = 0; while (used.has(idx)) idx++;            // (the first free slot: a deleted item's place is taken again)
      used.add(idx);
      slots.set(n.id, { ws: n.ws, stage, idx });
    }
    const old = nodes.get(n.id);
    const scale = n.kind === "table" ? 1 + Math.min(1.6, Math.log10((n.rows || 0) + 1) / 4)
      : n.kind === "lakehouse" && !n.open ? 1 + Math.min(0.8, Math.log10((n.table_count || 0) + 1) / 3) : 1;   // (a lakehouse holding many tables: a bigger one)
    if (old) { Object.assign(old, { label: n.label, rows: n.rows, bytes: n.bytes, busy: n.busy, scale, tables: n.tables, table_count: n.table_count, open: n.open }); continue; }
    added = true;
    nodes.set(n.id, { ...n, pos: new THREE.Vector3(), goal: new THREE.Vector3(), appear: first ? 0 : now, heat: 0, hot: C.data.clone(), scale, breath: 0, phase: hash(n.id) * 6 });
  }
  let removed = false;
  for (const id of [...nodes.keys()]) if (!keep.has(id)) {
    const sl = slots.get(id);
    if (sl) { cells.get(sl.ws + ":" + sl.stage)?.delete(sl.idx); slots.delete(id); }
    nodes.delete(id); removed = true;
  }
  [...lanes.values()].sort((a, b) => (a.ws === OTHER) - (b.ws === OTHER) || (busyOf[b.ws] || 0) - (busyOf[a.ws] || 0) || a.i - b.i)
    .forEach((L, i) => { L.i = i; });                // (the busiest in front, the other lane at the back: a change of order glides)
  const sig = [...nodes.keys()].sort().join("|") + "#" + g.edges.map((e) => e.from + ">" + e.to + ":" + e.kind + (e.observed ? "o" : "")).sort().join("|")
    + "#" + [...lanes.values()].map((L) => L.ws + ":" + L.i + ":" + (L.scale || 1).toFixed(2)).sort().join("|") + "#" + field.map((f) => f.ws).join("|");   // (lane sizes and the field too)
  if (!first && sig === graphSig) return;                    // (nothing new: nothing rebuilt)
  graphSig = sig;
  layoutLanes();
  for (const n of nodes.values()) {
    n.goal.copy(cellPos(n));
    if (first || n.appear === now) n.pos.copy(n.goal);
    if (first) {     // the opening: the lanes fill from left to right after the membrane has drawn in
      n.appear = started + 4 + ((n.goal.x + 70) / 140) * 6 + hash(n.id) * 0.6;
    }
  }
  const glow = new Map(edges.map((e) => [e.from + ">" + e.to + ":" + e.kind, e.act]));
  edges.length = 0; out.clear(); inn.clear();
  for (const e of g.edges) {
    if (!nodes.has(e.from) || !nodes.has(e.to)) continue;
    const ed = { ...e, act: glow.get(e.from + ">" + e.to + ":" + e.kind) ?? Math.min(6, (e.w || 1) * 0.3) };
    edges.push(ed);
    if (!out.has(e.from)) out.set(e.from, []); out.get(e.from).push(ed);
    if (!inn.has(e.to)) inn.set(e.to, []); inn.get(e.to).push(ed);
  }
  if (first || added || removed) rebuildMeshes();
  rebuildEdges(); buildFloors(); buildMembrane(); buildPorts(); buildGate();
  if (first) connect();
  if (!userMoved && !follow) wide();              // (lanes come and go: the default view fits them)
}

// ── events → light ────────────────────────────────────────────────────────
const budget = new Map();     // per node and kind: what's drawn a second (more is counted, shown as ×N)
const over = new Map();
let overSec = 0;
function allow(key) {
  const sec = Math.floor(simTime), b = budget.get(key);
  if (sec !== overSec) {                                   // a new second: last second's overflow shown, old budgets dropped
    for (const [k, n] of over) { const node = nodes.get(k.split(":").slice(0, -2).join(":")); if (node) calls.push({ id: "x" + k + sec, text: "+" + n + " more", pos: node.goal.clone(), until: simTime + 1.5, cls: "" }); }
    over.clear();
    for (const [k, v] of budget) if (v.sec < sec - 1) budget.delete(k);
    overSec = sec;
  }
  if (!b || b.sec !== sec) { budget.set(key, { sec, n: 1 }); return true; }
  if (b.n < 20) { b.n++; return true; }
  over.set(key, (over.get(key) || 0) + 1);
  return false;
}
function laneAnchor(ws, stage) {
  if (!lanes.has(ws) && fieldAt.has(ws)) return fieldPos(fieldAt.get(ws));
  const L = lanes.get(ws) || lanes.get(OTHER);
  return new THREE.Vector3(STAGE_X[stage ?? 2], 0.8, L ? L.z - L.depth / 2 : zMid);
}
function agentOf(e, quiet) {
  const id = "agent:" + (e.who || "?");
  let a = agents.get(id);
  if (!a) {                                     // (the right half beyond the wall; its place comes from layoutTop)
    a = { id, who: e.who || "an agent", pos: new THREE.Vector3(47, WALL_H + 20, wallZ(47) - 44), goal: new THREE.Vector3(47, WALL_H + 20, wallZ(47) - 44), last: performance.now() / 1000, calls: [], heat: 0, shown: false };
    agents.set(id, a); if (!quiet) relayout();
  }
  return a;
}
function targetsOf(e) {
  const own = (e.nodes || []).filter((n) => !n.startsWith("ws:"));
  const list = [...new Set(own.map(fold))].map((n) => nodes.get(n)).filter(Boolean);
  if (list.length) return list;
  // (a table the stage doesn't list, e.g. a view or one made a moment ago: its lakehouse, rather than nothing by the workspace's name)
  const lhs = [...new Set(own.filter((n) => n.startsWith("tbl:")).map((n) => "lh:" + n.slice(4).split(".")[0]))];
  return lhs.map((n) => nodes.get(n)).filter(Boolean);
}
const calls = [];             // tool-name flashes at the ports: {id, text, pos, until, cls}
function flashCall(text, pos, cls, t) { calls.push({ id: "c" + Math.random(), text, pos: pos.clone(), until: t + 3.5, cls }); if (calls.length > 8) calls.shift(); }
function effect(e, n, t0, col) {
  const p = n ? n.goal : laneHead(e.ws);
  if (n) setTimeout(() => heat(n, e.ok === false ? C.fail : col), Math.max(0, (t0 - simTime) * 1000));
  if (e.ok === false) { ring(p, t0, 1.6, C.fail, 14); ring(p, t0 + 0.25, 1.4, C.fail, 9); return; }
  const k = e.kind;
  if (k === "query") ring(p, t0, 1.3, C.data, 11);
  else if (k === "govern") { ring(p, t0, 1.8, C.gov, 13); ring(p, t0 + 0.12, 1.6, C.gov, 8); }
  else if (k === "train") { for (let i = 0; i < 3; i++) ring(p, t0 + i * 0.7, 2.2, fade(C.data.clone(), 0.8), 9 + i * 2); if (n) n.breath = performance.now() / 1000 + 3; }
  else if (k === "export") { const far = new THREE.Vector3(118, p.y + 2, p.z); for (let i = 0; i < 4; i++) flow(p, far, t0 + i * 0.12, 2.4, C.data, 1.6, 4); }
  else if (k === "ingest") {
    const into = n ? (inn.get(n.id) || []) : [];
    const cnt = Math.min(8, Math.max(1, e.count || 1));
    if (into.filter((ed) => ed.a).length) for (const ed of into.filter((ed) => ed.a).slice(0, 4)) { ed.act += 1; for (let i = 0; i < cnt; i++) flow(ed.a, ed.c, t0 + i * 0.09, 1.5, C.data); }
    else { const far = new THREE.Vector3(-112, p.y + 1, p.z); for (let i = 0; i < cnt; i++) flow(far, p, t0 + i * 0.09 - 1.6, 1.6, C.data, 1.6, 3); }
  } else if (k === "transform") {
    if (e.phase === "end") { ring(p, t0, 1.5, C.data, 12); return; }
    if (n) walk(n, t0, 0, new Set());
  } else if (k === "serve") { for (const ed of ((n && out.get(n.id)) || []).filter((ed) => ed.a)) { ed.act += 1; flow(ed.a, ed.c, t0, 1.3, C.data); } ring(p, t0, 1.1, C.data, 8); }
  else ring(p, t0, 1.1, fade(col.clone(), 0.7), 7);
}
function walk(n, t, depth, done) {           // a run lights its edges step by step
  if (depth > 5 || done.has(n.id)) return;
  done.add(n.id);
  const es = (out.get(n.id) || []).filter((ed) => ed.a && ed.c);     // (drawn edges only: "holds" has no curve)
  for (const ed of es.slice(0, 6)) {
    ed.act += 1.5;
    for (let i = 0; i < 3; i++) flow(ed.a, ed.c, t + i * 0.15, 1.2, C.data);
    const nx = nodes.get(ed.to);
    if (nx) { setTimeout(() => heat(nx, C.data, 0.8), (t + 1.2 - simTime) * 1000); walk(nx, t + 1.3, depth + 1, done); }
  }
}
function play(e) {
  if (!mine(e)) return;                         // (just me: only my actions move)
  if (!showTests && e.ws && testWs.has(e.ws)) return;     // (the tests' workspaces: only with Show tests)
  if (e.ws) {
    activeWs[e.ws] = performance.now();
    if (!lanes.has(e.ws) && !fieldAt.has(e.ws)) refreshFor(e.ws);          // (a workspace the screen hasn't heard of: made a moment ago)
    else if (!lanes.has(e.ws)) setTimeout(() => lightField(e.ws, e.ok === false ? C.fail : e.actor === "agent" ? C.agent : e.actor === "person" ? C.person : C.data), e.actor === "agent" ? 1700 : 1200);
  }
  if (e.thought) {                                          // the demo agent says what it'll do next: above it, for a while
    const a = agentOf(e); a.last = performance.now() / 1000; a.heat = 1; a.thought = { text: e.label, until: simTime + 9 };
    ring(a.pos, simTime, 1.4, C.agent, 9);
    return;
  }
  const ts = targetsOf(e), n = ts[0] || null, t0 = simTime + 0.05;
  const key = (n ? n.id : e.ws) + ":" + e.kind + ":" + e.actor;
  if (!allow(key)) return;
  lastEventAt = performance.now() / 1000;
  const target = n ? n.goal : laneHead(e.ws);
  if (!n) {                                       // (nothing of its own on the stage: by the workspace's name, saying what it was)
    if ((e.nodes || []).some((x) => !x.startsWith("ws:"))) refreshItems();
    const what = (e.target && e.target.length < 40 ? e.target : e.label || "").slice(0, 40);
    if (what && !SHOW) setTimeout(() => flashCall(what, target.clone().add(new THREE.Vector3(10, 2.5, 0)), e.ok === false ? "fail" : "", simTime), 1100);   // (beside the name, not on it)
  }
  if (e.inner) { effect(e, n, t0, e.actor === "agent" ? C.agent : C.data); return; }     // (an agent's call already flew: its data moves)
  if (e.actor === "agent") {
    const a = agentOf(e), port = ports.get(e.area || KIND_AREA[e.kind]) || [...ports.values()][0];
    a.last = performance.now() / 1000; a.heat = 1;
    a.calls.unshift({ t: e.t, text: e.tool ? e.tool + "(" + (e.args || "") + ")" : e.label, ok: e.ok !== false, id: e.id });
    a.calls.length = Math.min(a.calls.length, 30);
    if (port) {
      comet(a.pos, port.pos, t0, 0.9, C.agent, 3.4, 3, reduced ? 1 : 7);
      comet(port.pos, target, t0 + 0.9, 0.95, C.agent, 2.6, 4, reduced ? 1 : 6);
      const tHit = t0 + 0.9;
      setTimeout(() => { port.heat = 1; hits[hitNext] = new THREE.Vector4(port.pos.x, port.pos.y, tHit, 0); hitNext = (hitNext + 1) % 8; sound.blip(port.i); }, 900);
      flashCall(e.tool ? (e.tool + (SHOW || !e.args ? "()" : "(" + e.args + ")")) : e.label, port.pos, e.ok === false ? "fail" : "", tHit);
      for (const m of ts.slice(1, 4)) comet(port.pos, m.goal, t0 + 0.95, 0.85, C.agent, 1.8, 1.5, 3);
    }
    effect(e, n, t0 + 1.75, C.agent);
  } else if (e.actor === "person") {
    const pr = personOf(e); pr.last = Math.max(pr.last, e.t || epochNow()); pr.heat = 1;
    const port = ports.get(e.area || KIND_AREA[e.kind]) || [...ports.values()][0];
    if (port) {                                  // (through the doorway of what they used, like an agent's call)
      comet(pr.pos, port.pos, t0, 0.9, C.person, 2.6, 3, reduced ? 1 : 5);
      comet(port.pos, target, t0 + 0.9, 0.95, C.person, 2.2, 4, reduced ? 1 : 4);
      setTimeout(() => { port.heat = Math.max(port.heat, 0.7); }, 900);
      effect(e, n, t0 + 1.85, C.person);
      return;
    }
    comet(pr.pos, target, t0, 1.25, C.person, 2.2, 5, reduced ? 1 : 3);
    effect(e, n, t0 + 1.25, C.person);
  } else {
    // the workspace on its own (a schedule, a trigger, events arriving, its identity): down from its figure in the top
    // column (WORKSPACES · ON THEIR OWN), through the doorway of what it used, to what it touched, like a person's or an
    // agent's (it was only a ring at the target: easy to miss)
    const port = ports.get(e.area || KIND_AREA[e.kind]) || [...ports.values()][0], from = ownFrom(e);
    if (port) {
      comet(from, port.pos, t0, 0.9, C.data, 2.4, 3, reduced ? 1 : 5);
      comet(port.pos, target, t0 + 0.9, 0.95, C.data, 2.2, 4, reduced ? 1 : 4);
      setTimeout(() => { port.heat = Math.max(port.heat, 0.7); }, 900);
      if (e.label && n) flashCall(e.label.slice(0, 48), port.pos, e.ok === false ? "fail" : "", t0 + 0.9);
      for (const m of ts.slice(1, 4)) comet(port.pos, m.goal, t0 + 0.95, 0.85, C.data, 1.6, 1.5, 3);
      effect(e, n, t0 + 1.85, C.data);
      return;
    }
    effect(e, n, t0, C.data);
  }
}

// ── the last 15 minutes, ranked (the right column, the lanes, the glow) ──
// By load, not by how many events: what each used, in CPU seconds, and how recent (half-life ~3.5
// minutes). A query brings Trino's CPU time; a running pipeline, co-editing server or notebook server its container's (load
// samples every 15 s, observatory.load_from); an action without a measure (a click in Studio, a tool call, events sent) a
// small fixed amount. Heat is on a log scale, so one big job doesn't leave everything else cold.
const WINDOW = 900, HALF = 210;
const QUICK = { govern: 0.2, transform: 0.5, train: 1, act: 0.2, ingest: 0.1, export: 0.3, serve: 0.3, query: 0.05 };
const HOT_CPU = 120;                                      // (CPU seconds, recent, that make an item red-hot)
const costOf = (e) => e.kind === "load" ? (e.cpu || 0) : e.cpu != null ? Math.max(0.01, e.cpu)
  : (QUICK[e.kind] ?? 0.2) * (e.count ? Math.min(20, 1 + Math.log1p(e.count)) : 1);
const heatOf = (cpu) => Math.min(1, Math.log1p(cpu / 0.5) / Math.log1p(HOT_CPU / 0.5));
const cpuText = (s) => s < 1 ? `${s.toFixed(1)} s` : s < 60 ? `${Math.round(s)} s` : s < 3600 ? `${Math.floor(s / 60)} m ${Math.round(s % 60)} s` : `${(s / 3600).toFixed(1)} h`;
const ME = OBS.me || "";
let testWs = new Set(), showTests = false;
if (SHOW) showTests = new URLSearchParams(location.search).get("tests") === "1";      // (a showcase screen: from its link)
else try { showTests = localStorage.getItem("obs.tests") === "1"; } catch (_) { /* (no storage: off) */ }
const showcaseLink = () => { const a = $("obs-showcase"); if (a) a.href = "/admin/observatory?showcase=1" + (showTests ? "&tests=1" : ""); };
let meOnly = false;
const ranks = { ws: new Map(), items: new Map(), who: new Map(), tables: new Map() };
function weightOf(e, now) { return costOf(e) * Math.pow(0.5, Math.max(0, now - e.t) / HALF); }
function mine(e) { return !meOnly || (e.who && e.who === ME); }
function recompute() {
  const now = Date.now() / 1000 + serverOffset / 1000;
  const hidden = (e) => !showTests && e.ws && testWs.has(e.ws);
  const ws = new Map(), items = new Map(), who = new Map(), own = new Map(), tables = new Map();
  const bump = (m, k, w, e, extra) => {
    let r = m.get(k);
    if (!r) { r = { key: k, score: 0, n: 0, cpu: 0, queries: 0, runs: 0, spark: new Array(15).fill(0), ...extra }; m.set(k, r); }
    const load = e.kind === "load", cost = costOf(e);
    r.score += w; r.cpu += cost; r.last = Math.max(r.last || 0, e.t);
    if (!load) { r.n += 1; if (e.ms != null) r.queries += 1; if (e.phase === "start") r.runs += 1; }
    const b = 14 - Math.min(14, Math.max(0, Math.floor((now - e.t) / 60))); r.spark[b] += cost;
  };
  for (const e of log) {
    if (now - e.t > WINDOW || !mine(e) || hidden(e)) continue;
    const w = weightOf(e, now);
    if (e.ws) bump(ws, e.ws, w, e, {});
    for (const n of new Set((e.nodes || []).filter((x) => !x.startsWith("ws:")).map(fold))) bump(items, n, w, e, { ws: e.ws });   // (a query on 3 tables of one lakehouse: once)
    for (const n of e.nodes || []) if (groupOf.has(n)) bump(tables, n, w, e, {});
    if (e.actor !== "system" && e.who) bump(who, (e.actor === "agent" ? "a:" : "p:") + e.who, w, e, { who: e.who, actor: e.actor, via: {} });
    if (e.actor !== "system" && e.who && e.kind !== "load") { const r = who.get((e.actor === "agent" ? "a:" : "p:") + e.who); r.via[e.via || "studio"] = (r.via[e.via || "studio"] || 0) + 1; }
    if (e.actor === "system" && e.ws) {           // (a workspace on its own: a schedule, a trigger, events arriving)
      bump(own, e.ws, w, e, { ws: e.ws, why: {} });
      const r = own.get(e.ws), k = e.kind === "load" ? (e.via === "notebooks" ? "co-editing" : "runs") : e.via === "kafka" ? "events" : e.why ? String(e.why).split(/[ :]/)[0] : "runs";
      r.why[k] = (r.why[k] || 0) + 1;
    }
  }
  ranks.ws = ws; ranks.items = items; ranks.who = who; ranks.own = own; ranks.tables = tables;
  for (const n of nodes.values()) { const sc = items.get(n.id)?.score || 0; n.target = heatOf(sc); n.glow = n.target; }
}
function scoreOf(wsId) { return ranks.ws.get(wsId)?.score || 0; }
const spark = (a) => { const m = Math.max(1, ...a); return `<svg viewBox="0 0 64 16" aria-hidden="true"><polyline fill="none" stroke="currentColor" stroke-width="1.5" points="${a.map((v, i) => `${(i * 64 / 14).toFixed(1)},${(15 - (v / m) * 13).toFixed(1)}`).join(" ")}"/></svg>`; };
const shown = { ws: [], items: [], who: [], own: [] };
function row(kind, cls, name, sub, r, key) {     // (ranked by load: its CPU time in 15 minutes, with how many actions)
  const what = `CPU ${cpuText(r.cpu)} in 15 min · ${r.n} ${r.n === 1 ? "action" : "actions"}`;
  return `<li class="row" data-${kind}="${esc(key)}" title="${esc(what)}"><span class="k ${cls}"></span><span class="nm" title="${esc(name + (sub ? " · " + sub : ""))}">${esc(name)}${sub ? `<small>${esc(sub)}</small>` : ""}</span>${spark(r.spark)}<span class="sc">${esc(cpuText(r.cpu))}<i>${r.n}×</i></span></li>`;
}
const RANK_MAX = 10;                              // (computed per list; fitSide shows as many as the column has room for)
function renderRanks() {
  const top = (m, n) => [...m.values()].sort((a, b) => b.score - a.score).slice(0, n);
  const ws = top(ranks.ws, RANK_MAX), items = top(ranks.items, RANK_MAX), who = top(ranks.who, RANK_MAX);
  const label = (wsId) => (wsId === demoWs ? "Showcase" : wsNames.get(wsId)) || (testWs.has(wsId) ? "a test workspace, deleted since" : SHOW ? "a workspace" : "a workspace not shown");
  const put = (id, list, html, kind) => {
    const el = $(id); if (!el) return;
    const before = shown[kind];                   // (the rows that were on screen: fitSide keeps it)
    el.innerHTML = list.length ? list.map(html).join("") : '<li class="none">Nothing in the last 15 minutes.</li>';
    el.querySelectorAll("li.row").forEach((li, i) => { if (!before.includes(list[i].key)) li.classList.add("pulse"); });   // (new in the list: a pulse)
    firstOf(el, el.querySelector("li.row .nm")?.firstChild?.textContent || "");   // (a collapsed header names its #1)
  };
  put("obs-top-ws", ws, (r) => row("ws", "ws", label(r.key), "", r, r.key), "ws");
  put("obs-top-items", items, (r) => { const n = nodes.get(r.key);
    return row("node", "", n ? n.label : r.key.split(":").slice(1).join(":"), label(r.ws) + (n && n.table_count && !n.open ? ` · ${n.table_count} ${n.table_count === 1 ? "table" : "tables"}` : ""), r, r.key); }, "items");
  put("obs-top-own", top(ranks.own || new Map(), RANK_MAX), (r) => row("own", "own", label(r.key), Object.entries(r.why).sort((a, b) => b[1] - a[1]).map(([k]) => k).slice(0, 2).join(" · "), r, r.key), "own");
  document.querySelectorAll("#obs-top-own li.row").forEach((li) => li.addEventListener("click", () => { userActed(); frameOn("lane:" + li.dataset.own); }));
  put("obs-top-who", who, (r) => { const doors = Object.entries(r.via).sort((a, b) => b[1] - a[1]).map(([v]) => VIA_SHORT[v] || v).slice(0, 2).join(" · ");
    return row("who", r.actor, SHOW ? (r.actor === "agent" ? "an agent" : r.who) : r.who, doors, r, r.key); }, "who");
  document.querySelectorAll("#obs-top-ws li.row").forEach((li) => li.addEventListener("click", () => { userActed(); frameOn("lane:" + li.dataset.ws); }));
  document.querySelectorAll("#obs-top-items li.row").forEach((li) => li.addEventListener("click", () => { userActed(); const n = nodes.get(li.dataset.node); if (n) { showNode(n); frameOn(n.id); } }));
  document.querySelectorAll("#obs-top-who li.row").forEach((li) => li.addEventListener("click", () => {
    userActed(); const k = li.dataset.who, a = [...agents.values()].find((x) => "a:" + x.who === k);
    if (a) { follow = a.id; tourFollow = false; want.on = true; showFollow(); } else { meHighlight(k.slice(2)); const p = people.get("p:" + k.slice(2)); if (p) focusOn(p.pos, 40); }
  }));
  fitSoon();
}
const VIA_SHORT = { mcp: "MCP", api: "REST", studio: "Studio", observatory: "Observatory", git: "git", Studio: "Studio", Reports: "Reports" };
function meHighlight(who) {                     // a person's last 15 minutes: what they touched, lit
  const now = Date.now() / 1000 + serverOffset / 1000;
  for (const e of log) if (e.who === who && now - e.t < WINDOW) for (const id of new Set((e.nodes || []).map(fold))) { const n = nodes.get(id); if (n) heat(n, C.person, 0.8); }
}
let lastTop = "";
setInterval(() => {
  recompute(); renderRanks();
  for (const r of ranks.who.values()) if (r.actor === "person") { const p = personOf({ who: r.who }, true); p.last = Math.max(p.last, r.last || 0); }
  layoutTop();
  const want = [...ranks.ws.values()].sort((a, b) => b.score - a.score).slice(0, MAX_LANES).map((r) => r.key).join(",");
  if (want !== lastTop) { lastTop = want; loadGraph(false); }   // (the ranking moved: lanes again, with the items they need)
}, 4000);

// ── the stream ────────────────────────────────────────────────────────────
// After a server restart the stream can end for good (a 502 from the edge closes an EventSource: it doesn't try again), or hang
// without an error. So: a new connection whenever one closes, with a growing wait (2 s … 30 s); a watchdog for silence (stats
// come every 3 s); after a gap, the graph again; Studio with new code: the page again; signed out: said, not retried for ever.
let es = null, lastMsg = Date.now(), retryIn = 2000, retryTimer = null, away = 0, codeV = null, signedOut = false;
function reconnect(why) {
  if (retryTimer || signedOut) return;
  connected = false; setLive();
  if (es) { es.close(); es = null; }
  if (!away) away = Date.now();
  retryTimer = setTimeout(async () => {
    retryTimer = null;
    try {                                      // (still signed in? an ended session answers with the sign-in page)
      const r = await fetch("/admin/observatory/machine", { headers: { accept: "application/json" }, redirect: "manual" });
      if (r.type === "opaqueredirect" || r.status === 401 || r.status === 403) { signedOut = true; $("obs-clock").textContent = "signed out: reload to sign in"; return; }
    } catch (_) { /* the server's still away: try again below */ }
    retryIn = Math.min(retryIn * 2, 30000);
    connect();
  }, retryIn);
}
function connect() {
  es = new EventSource("/admin/observatory/stream" + (Q ? Q + "&" : "?") + "replay=900");
  lastMsg = Date.now();
  es.addEventListener("open", () => { connected = true; retryIn = 2000; lastMsg = Date.now(); setLive(); });
  es.addEventListener("error", () => { connected = false; setLive(); if (es && es.readyState === EventSource.CLOSED) reconnect("closed"); });
  es.addEventListener("replay", (m) => {
    lastMsg = Date.now();
    const d = JSON.parse(m.data), list = d.events || [];
    if (codeV && d.v && d.v !== codeV) { location.reload(); return; }   // (Studio came back with new code: this page too)
    codeV = codeV || d.v;
    if (away) { away = 0; loadGraph(false); }                         // (back after a gap: what changed meanwhile)
    if (boot && d.boot !== boot) { seen.clear(); log.length = 0; }       // (Studio restarted: its event ids start over)
    boot = d.boot;
    for (const e of list) remember(e);
    const lastFew = list.slice(-12);
    for (const e of lastFew) if (e.kind !== "load" && !(e.ws && !showTests && testWs.has(e.ws))) tick(e);
    hud();
  });
  es.addEventListener("events", (m) => {
    lastMsg = Date.now();
    for (const e of JSON.parse(m.data)) {
      if (!remember(e)) continue;
      if (e.ws && !showTests && testWs.has(e.ws)) continue;          // (the tests': kept, shown only with Show tests)
      if (e.kind === "load") continue;                                 // (load samples: heat, not events)
      tick(e);
      if (e.ws && !lanes.has(e.ws) && !fieldAt.has(e.ws)) refreshFor(e.ws);   // (a workspace the screen hasn't heard of: drawn or not)
      if (!paused && !document.hidden) play(e);
    }
  });
  es.addEventListener("narration", (m) => { if (SHOW) narrate(JSON.parse(m.data)); });   // (narration: unattended screens only; here the AI answers questions)
  es.addEventListener("stats", (m) => { lastMsg = Date.now(); const s = JSON.parse(m.data); serverOffset = s.now * 1000 - Date.now(); stats = s; hud(); demoShown(s.demo); });
}
setInterval(() => { if (es && !retryTimer && Date.now() - lastMsg > 20000) reconnect("silent"); }, 5000);   // (the watchdog)
let stats = null, boot = null;
function remember(e) {
  if (seen.has(e.id)) return false;
  seen.add(e.id); log.push(e);
  const cut = Date.now() / 1000 + serverOffset / 1000 - 1800;
  while (log.length && (log[0].t < cut || log.length > 20000)) seen.delete(log.shift().id);
  return true;
}
function setLive() {
  const el = $("obs-live");
  el.classList.toggle("on", connected && !paused); el.classList.toggle("paused", paused);
}
setInterval(() => {
  const t = Date.now() + serverOffset;
  if (signedOut) return;
  $("obs-clock").textContent = !connected ? (away && Date.now() - away > 10000 ? `reconnecting… (${Math.round((Date.now() - away) / 1000)} s)` : "reconnecting…")
    : (paused ? "PAUSED · " : "LIVE · ") + hhmmss(t);
}, 500);
function hud() {
  if (!stats) return;
  const h = stats.hour || {}, who = (h.agents || 0) + (h.people || 0);
  $("obs-agents").textContent = who ? Math.round((100 * h.agents) / who) + "%" : "–";
  $("obs-people").textContent = who ? Math.round((100 * h.people) / who) + "%" : "–";
  const recent5 = log.filter((e) => e.t > Date.now() / 1000 + serverOffset / 1000 - 300).length;
  $("obs-share-of").textContent = recent5 < 5 ? `quiet: ${recent5} event${recent5 === 1 ? "" : "s"} in the last 5 minutes · of ${who} actions in the last hour`
    : `of ${fmt(who)} actions in the last hour (the platform's own work not counted)`;
  $("obs-epm").textContent = fmt(stats.events || 0);
  $("obs-calls").textContent = fmt(h.agents || 0);
  $("obs-acts").textContent = fmt(h.people || 0);
  $("obs-runs").textContent = fmt(h.runs || 0);
  $("obs-rows").textContent = fmt(h.rows || 0);
}
const VIA = { mcp: "MCP", api: "REST", studio: "Studio", pipelines: "the platform's pipelines", kafka: "an eventstream", git: "git", "": "the platform" };
function line(e) {
  if (e.thought) return `<b>${esc(SHOW ? "an agent" : e.who || "an agent")}</b> <i>“${esc(e.label)}”</i>`;
  if (e.actor === "agent") return `<b>${esc(SHOW ? "an agent" : e.who || "an agent")}</b> ${esc(e.tool || e.label)}`;
  if (e.actor === "person") return `<b>${esc(e.who || "someone")}</b>${SHOW ? " · " : " "}${esc(e.label)}`;
  if (e.ws) { const n = wsLabel(e.ws); return `<b class="own">${esc(n)}</b> ${esc(e.label)}`; }   // (a workspace on its own: which one)
  return esc(e.label);
}
function wsLabel(wsId) {
  return (wsId === demoWs ? "Showcase" : wsNames.get(wsId)) || (testWs.has(wsId) ? "a test workspace" : "a workspace");
}
let tickQueue = [], tickTimer = null;
const TICKER_KEEP = 40;
function tick(e) {
  tickQueue.push(e);
  if (tickTimer) return;
  tickTimer = setTimeout(() => {
    tickTimer = null;
    const ol = $("obs-ticker");
    for (const ev of tickQueue.slice(-6)) {
      const li = document.createElement("li");
      li.className = ev.ok === false ? "fail" : "";
      li.innerHTML = `<span class="a ${esc(ev.actor)}"></span><span class="t">${hhmmss(ev.t * 1000)}</span><span class="w">${line(ev)}</span>`;
      li.addEventListener("click", () => showEvent(ev));
      ol.prepend(li);
    }
    tickQueue = [];
    while (ol.children.length > TICKER_KEEP) ol.lastChild.remove();   // (the list scrolls: fitSide gives it the column's rest)
    firstOf(ol, ol.firstElementChild?.querySelector(".w")?.textContent || "");
    fitSoon();
  }, 160);
}

// ── the AI's voice: narration lines, questions ───────────────────────────
function named(text) {          // the items and workspaces a text names: [{start, end, id}]
  const cands = [];
  for (const n of nodes.values()) if (n.label && n.label.length >= 4) cands.push([n.label, n.id]);
  for (const L of lanes.values()) if (L.label && L.label.length >= 4) cands.push([L.label, "lane:" + L.ws]);
  cands.sort((a, b) => b[0].length - a[0].length);
  const low = text.toLowerCase(), hits = [];
  for (const [label, id] of cands) {
    let i = low.indexOf(label.toLowerCase());
    while (i >= 0) {
      const end = i + label.length;
      if (!hits.some((h) => i < h.end && end > h.start)) hits.push({ start: i, end, id });
      i = low.indexOf(label.toLowerCase(), end);
    }
  }
  return hits.sort((a, b) => a.start - b.start);
}
function chips(text) {
  let html = "", at = 0;
  for (const h of named(text)) { html += esc(text.slice(at, h.start)) + `<span class="chip" data-node="${esc(h.id)}">${esc(text.slice(h.start, h.end))}</span>`; at = h.end; }
  return html + esc(text.slice(at));
}
function frameOn(id) {
  if (id.startsWith("lane:")) { const L = lanes.get(id.slice(5)); if (L) focusOn(new THREE.Vector3(0, 0, L.z - L.depth / 2), 70); return; }
  const n = nodes.get(id); if (n) { heat(n, C.person, 1.2); ring(n.goal, simTime, 1.6, C.person, 12); focusOn(n.goal); }
}
function wireChips(el) { el.querySelectorAll(".chip[data-node]").forEach((c) => c.addEventListener("click", () => { userActed(); frameOn(c.dataset.node); })); }
function narrate(n) {
  const el = $("obs-narration");
  el.classList.remove("on");
  setTimeout(() => {
    el.innerHTML = `<span class="who">AI · ${esc(hhmmss(n.at * 1000))}</span>${chips(n.text)}`;   // (one line; all of it in the title)
    el.title = `The Observatory · AI · ${hhmmss(n.at * 1000)}: ${n.text}`;
    wireChips(el); el.classList.add("on"); fitSoon();
  }, 500);
}
const askForm = $("obs-ask"), answer = $("obs-answer");
let asking = null;
function closeAnswer() { answer.hidden = true; answer.innerHTML = ""; asking?.abort(); fitSoon(); $("obs-q")?.focus(); }   // (open only while there's an answer)
answer?.addEventListener("keydown", (e) => { if (e.key === "Escape") closeAnswer(); });
askForm?.addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const q = $("obs-q").value.trim();
  if (!q || asking) return;
  asking = new AbortController();
  const top = new THREE.Vector3(0, WALL_H - 4, wallZ(0));
  comet(gatePos(), top, simTime, 1.6, C.person, 3, 30, 8);          // the question flies to the wall
  setTimeout(() => { hits[hitNext] = new THREE.Vector4(top.x, top.y, simTime, 0); hitNext = (hitNext + 1) % 8; }, 1600);
  answer.hidden = false;
  answer.innerHTML = `<button type="button" class="close" aria-label="Close the answer" title="Close">×</button><div class="calls">Looking…</div><div class="text"></div>`;
  answer.querySelector(".close").addEventListener("click", closeAnswer);
  fitSoon();
  const callsEl = answer.querySelector(".calls"), textEl = answer.querySelector(".text"), used = [];
  let text = "";
  try {
    const r = await fetch("/admin/observatory/ask", { method: "POST", credentials: "same-origin", signal: asking.signal,
      headers: { "Content-Type": "application/json" }, body: JSON.stringify({ q, showcase: SHOW }) });
    const rd = r.body.getReader(), dec = new TextDecoder();
    let buf = "";
    for (;;) {
      const { value, done } = await rd.read();
      if (done) break;
      buf += dec.decode(value, { stream: true });
      let i;
      while ((i = buf.indexOf("\n")) >= 0) {
        const line = buf.slice(0, i); buf = buf.slice(i + 1);
        if (!line.trim()) continue;
        const e = JSON.parse(line);
        if (e.t === "tool") { used.push(e.name); callsEl.textContent = "Looked with: " + used.join(" · "); text = ""; textEl.textContent = ""; }   // (what it said before looking is superseded)
        else if (e.t === "text") { text += e.v; textEl.textContent = text; }
        else if (e.t === "error") { textEl.textContent = e.v; }
      }
    }
    if (!used.length) callsEl.textContent = "From the live picture";
    text = text.replace(/\*\*|`/g, "").trim();
    textEl.innerHTML = chips(text); wireChips(textEl);
    const first = named(text)[0];
    if (first) frameOn(first.id);
  } catch (e) {
    if (e.name !== "AbortError") textEl.textContent = "The question didn't get through.";
  } finally {
    asking = null;
  }
});

// ── inspect: every light traces back to a record ──────────────────────────
const panel = $("obs-inspect");
function link(n) {
  if (SHOW || !n) return "";
  const w = "/w/" + encodeURIComponent(n.ws), id = n.id.split(":").slice(1).join(":");
  const u = { lakehouse: `${w}/lh/${encodeURIComponent(id)}`, table: `${w}/lh/${encodeURIComponent(id.split(".")[0])}`, pipeline: `${w}/pipelines/${id}`,
    copyjob: `${w}/pipelines/${id}`, sparkjob: `${w}/pipelines/${id}`, mirror: `${w}/pipelines/${id}`, alert: `${w}/pipelines/${id}`,
    notebook: `${w}/nb/${encodeURIComponent(id.split("/").slice(1).join("/"))}`, eventstream: `${w}/eventstreams/${encodeURIComponent(id.split("/").slice(1).join("/"))}`,
    model: `${w}/models/${id}`, report: `${w}/report/${id}`, dataagent: `${w}/agents/${id}`, app: `${w}/apps/${id}` }[n.kind] || w;
  return `<a href="${esc(u)}" target="_blank" rel="noopener">Open in Studio ↗</a>`;
}
function evidence(e) {
  if (SHOW || !e.source) return "";
  const s = e.source;
  if (s.run) { const pl = (e.nodes || []).find((x) => x.startsWith("pl:")); return pl ? `<a href="/w/${encodeURIComponent(e.ws)}/pipelines/${pl.slice(3)}/runs/${encodeURIComponent(s.run)}" target="_blank" rel="noopener">The run ↗</a>` : ""; }
  if (s.query) return `<a href="/admin/queries?q=${encodeURIComponent(s.query)}" target="_blank" rel="noopener">The query, in Query insights ↗</a>`;
  if (s.audit || s.tool) return `<a href="/admin/audit?q=${encodeURIComponent(s.tool ? s.tool.replace(/_/g, " ") : e.target || e.label)}" target="_blank" rel="noopener">In the audit log ↗</a>`;
  return "";
}
function nodeName(id) { const n = nodes.get(id); return n ? n.label : id.startsWith("ws:") ? (wsNames.get(id.slice(3)) || "a workspace") : id.split(":").slice(1).join(":"); }
function showEvent(e) {
  const how = e.actor === "agent" ? `an AI agent, over ${VIA[e.via] || e.via || "MCP"}` : e.actor === "person" ? `a person, in ${VIA[e.via] || "Studio"}` : VIA[e.via] || "the platform";
  const where = (e.nodes || []).filter((x) => nodes.has(x));
  panel.innerHTML = `<button class="close" aria-label="Close">×</button><div class="k">${esc(e.kind)} · ${esc(hhmmss(e.t * 1000))}</div>
    <h2>${esc(e.tool || e.label)}</h2><dl>
    <dt>Who</dt><dd>${esc(e.who || "–")}</dd><dt>How</dt><dd>${esc(how)}</dd>
    ${e.tool ? `<dt>Call</dt><dd><code>${esc(e.tool)}(${esc(e.args || "")})</code></dd>` : ""}
    ${!SHOW && e.target ? `<dt>On</dt><dd>${esc(e.target)}</dd>` : ""}
    <dt>Result</dt><dd>${e.ok === false ? '<span style="color:var(--fail)">failed</span>' : "done"}${e.ms ? ` · ${fmt(e.ms)} ms` : ""}${e.rows ? ` · ${fmt(e.rows)} rows` : ""}${e.count ? ` · ${fmt(e.count)} events` : ""}</dd>
    ${where.length ? `<dt>Touches</dt><dd>${where.map((x) => `<a href="#" data-node="${esc(x)}">${esc(nodeName(x))}</a>`).join(", ")}</dd>` : ""}
    </dl>${evidence(e)}${e.actor === "agent" && agents.has(agentKey(e)) ? ` <button type="button" class="obs-follow" data-agent="${esc(agentKey(e))}">Follow this agent</button>` : ""}`;
  openPanel();
}
const agentKey = (e) => e.agent || "agent:" + (e.who || "?");
function showFollow() {                    // the followed agent's calls, live (the camera tracks it: cameraStep)
  const a = agents.get(follow);
  if (!a) { follow = null; return; }
  if (selected) selected = null;
  panel.innerHTML = `<button class="close" aria-label="Stop following">×</button><div class="k">Following · AI agent</div><h2>${esc(SHOW ? "An agent" : a.who)}</h2>
    ${a.thought && a.thought.until > simTime ? `<p class="muted"><i>“${esc(a.thought.text)}”</i></p>` : ""}
    <ol>${a.calls.slice(0, 16).map((c) => `<li class="${c.ok ? "" : "fail"}"><span class="muted">${hhmmss(c.t * 1000)}</span> <code>${esc(c.text)}</code></li>`).join("")}</ol>`;
  panel.hidden = false;
  panel.querySelector(".close").addEventListener("click", () => { follow = null; panel.hidden = true; userMoved = false; wide(); });
}
function showNode(n) {
  if (follow) { follow = null; tourFollow = false; }
  selected = n;
  const touches = (e) => e.kind !== "load" && (e.nodes || []).some((x) => fold(x) === n.id);
  const evs = log.filter(touches).slice(-12).reverse();
  const r = ranks.items.get(n.id);
  const heat = r ? `CPU ${cpuText(r.cpu)} in 15 min · ${[r.queries && `${r.queries} ${r.queries === 1 ? "query" : "queries"}`, r.runs && `${r.runs} ${r.runs === 1 ? "run" : "runs"}`,
    (r.n - r.queries - r.runs) > 0 && `${r.n - r.queries - r.runs} other`].filter(Boolean).join(", ") || "no actions"}` : "Nothing in 15 minutes";
  panel.innerHTML = `<button class="close" aria-label="Close">×</button><div class="k">${esc(NAMES[n.kind] || n.kind)}</div><h2>${esc(n.label)}</h2>
    <dl><dt>Workspace</dt><dd>${esc(wsNames.get(n.ws) || "–")}</dd>${n.rows ? `<dt>Rows</dt><dd>${fmt(n.rows)}</dd>` : ""}
    <dt>Heat</dt><dd>${esc(heat)}</dd>
    <dt>Last 30 min</dt><dd>${log.filter(touches).length} events</dd>
    <dt>Wired to</dt><dd>${(out.get(n.id) || []).length} out · ${(inn.get(n.id) || []).length} in</dd></dl>${link(n)}${tablesOf(n)}
    ${evs.length ? `<ol>${evs.map((e, i) => `<li data-ev="${i}"><span class="muted">${hhmmss(e.t * 1000)}</span> ${line(e)}</li>`).join("")}</ol>` : '<p class="muted">Nothing in the last 30 minutes.</p>'}`;
  panel.querySelectorAll("[data-ev]").forEach((li) => li.addEventListener("click", () => showEvent(evs[+li.dataset.ev])));
  panel.querySelector("[data-open-lh]")?.addEventListener("click", (ev) => openTables(ev.currentTarget.dataset.openLh, !n.open));
  openPanel();
}
// A lakehouse's tables in its panel: the busiest first (CPU in 15 minutes, then the last 30 minutes' traffic), and a button
// that puts them on the stage one by one, or groups them in the lakehouse again.
function tablesOf(n) {
  if (n.kind !== "lakehouse" || !n.table_count) return "";
  const list = (n.tables || []).map((t) => ({ ...t, r: ranks.tables.get(t.id) || ranks.items.get(t.id) }))
    .sort((a, b) => (b.r?.score || 0) - (a.r?.score || 0) || (b.busy || 0) - (a.busy || 0) || (a.label < b.label ? -1 : 1));
  const top = list.slice(0, 12), more = n.table_count - top.length;
  const what = (t) => t.r ? `CPU ${cpuText(t.r.cpu)} · ${t.r.n}×` : t.busy ? `${t.busy} in 30 min` : "quiet";
  return `<h3 class="obs-tables-h">${n.table_count} ${n.table_count === 1 ? "table" : "tables"}${n.open ? " · on the stage" : " · grouped here"}</h3>
    <ol class="obs-tables">${top.map((t) => `<li><span class="nm">${esc(t.label)}</span>${t.rows ? `<small>${fmt(t.rows)} rows</small>` : ""}<span class="sc">${esc(what(t))}</span></li>`).join("")}</ol>
    ${more > 0 ? `<p class="muted"><small>and ${more} more</small></p>` : ""}
    ${n.table_count > 0 ? `<button type="button" class="obs-btn" data-open-lh="${esc(n.id)}">${n.open ? "Group its tables" : "Show its tables"}</button>` : ""}`;
}
function openTables(id, on) {
  if (on) openLh.add(id); else openLh.delete(id);
  if (!SHOW) try { localStorage.setItem("obs.open", JSON.stringify([...openLh])); } catch (_) { /* (not kept) */ }
  panel.hidden = true; selected = null;
  loadGraph(false);
}
function openPanel() {
  panel.hidden = false;
  panel.querySelector(".obs-follow")?.addEventListener("click", (ev) => { follow = ev.currentTarget.dataset.agent; tourFollow = false; userActed(); want.on = true; showFollow(); });
  panel.querySelector(".close").addEventListener("click", () => { panel.hidden = true; selected = null; });
  panel.querySelectorAll("[data-node]").forEach((a) => a.addEventListener("click", (ev) => { ev.preventDefault(); const n = nodes.get(a.dataset.node); if (n) { showNode(n); focusOn(n.goal); } }));
}
addEventListener("keydown", (e) => { if (e.key === "Escape") { panel.hidden = true; selected = null; follow = null; userMoved = false; wide(); } });   // (Escape: back to the default view)
setInterval(() => { if (follow) showFollow(); }, 1000);

// picking
const ray = new THREE.Raycaster(), mouse = new THREE.Vector2();
let lastPick = 0, downAt = null;
function pick(ev) {
  mouse.set((ev.clientX / innerWidth) * 2 - 1, -(ev.clientY / innerHeight) * 2 + 1);
  ray.setFromCamera(mouse, camera);
  const hit = ray.intersectObjects([...meshes.values()], false)[0];
  return hit ? hit.object.userData.list[hit.instanceId] : null;
}
if (renderer) {
  canvas.addEventListener("pointermove", (ev) => { const t = performance.now(); if (t - lastPick > 90) { lastPick = t; hovered = pick(ev); canvas.style.cursor = hovered ? "pointer" : ""; } userActed(); });
  canvas.addEventListener("pointerdown", (ev) => { downAt = [ev.clientX, ev.clientY]; userActed(); });
  canvas.addEventListener("pointerup", (ev) => {
    if (!downAt || Math.hypot(ev.clientX - downAt[0], ev.clientY - downAt[1]) > 5) return;
    const n = pick(ev);
    const a = n ? null : agentAt(ev.clientX, ev.clientY);
    const f = n || a ? null : fieldAt_(ev.clientX, ev.clientY);
    if (f) { showField(f); return; }
    if (n) showNode(n);
    else if (a) { follow = a.id; tourFollow = false; want.on = true; showFollow(); }
    else if (!panel.hidden && !follow) { panel.hidden = true; selected = null; }
  });
  addEventListener("wheel", userActed, { passive: true });
}

function fieldAt_(x, y) {                  // a workspace's dot in the field within 10 px of a click
  let best = null, bd = 10;
  field.forEach((f, i) => {
    _v.copy(fieldPos(i)).project(camera);
    const d = Math.hypot((_v.x + 1) / 2 * innerWidth - x, (1 - _v.y) / 2 * innerHeight - y);
    if (d < bd) { bd = d; best = f; }
  });
  return best;
}
function showField(f) {
  const evs = log.filter((e) => e.ws === f.ws).slice(-10).reverse();
  panel.innerHTML = `<button class="close" aria-label="Close">×</button><div class="k">Workspace</div><h2>${esc(f.label)}</h2>
    <dl><dt>Last 30 min</dt><dd>${f.busy} events</dd></dl>${SHOW ? "" : `<a href="/w/${encodeURIComponent(f.ws)}" target="_blank" rel="noopener">Open in Studio ↗</a>`}
    <p class="muted"><small>Quiet workspaces are dots; one that gets busy gets a lane of its own.</small></p>
    ${evs.length ? `<ol>${evs.map((e) => `<li><span class="muted">${hhmmss(e.t * 1000)}</span> ${line(e)}</li>`).join("")}</ol>` : ""}`;
  openPanel();
}
function agentAt(x, y) {                   // an agent's spark within 18 px of a click
  let best = null, bd = 18;
  for (const a of agents.values()) {
    _v.copy(a.pos).project(camera);
    const d = Math.hypot((_v.x + 1) / 2 * innerWidth - x, (1 - _v.y) / 2 * innerHeight - y);
    if (d < bd) { bd = d; best = a; }
  }
  return best;
}

// ── labels (HTML, at most ~40; where two would touch only the more important shows: the lists at the right name the rest) ──────────────────────────
const labelBox = $("obs-labels"), labelEls = new Map();
const _v = new THREE.Vector3();
let covered = [], coveredAt = -1e9;               // the top strip (title, buttons, the line under them): no name goes there
function topStrip() {
  const t = performance.now();
  if (t - coveredAt > 500) {                     // (measured now and then: not a layout a frame)
    coveredAt = t;
    covered = [".obs-top", ".obs-mcp"].map((s) => document.querySelector(s).getBoundingClientRect()).filter((b) => b.width && b.height).map((b) => [b.left, b.top, b.right, b.bottom]);
  }
  return covered;
}
function labels(now) {
  const want = [];
  for (const L of lanes.values()) if (L.depth > 0) want.push({ id: "lane" + L.ws, text: L.label, pos: new THREE.Vector3(-80, 0, L.zs - L.depth / 2), cls: "lane" + (L.ws === demoWs ? " demo" : ""), p: 190, align: "right", force: true });   // (outside the floor, growing left: never over the sources)
  STAGES.forEach((s, i) => want.push({ id: "stage" + i, text: s, pos: new THREE.Vector3(STAGE_X[i], 0, zFront + 5), cls: "stage", p: 200, align: "center", force: true }));
  for (const p of ports.values()) want.push({ id: "port" + p.name, text: p.name, pos: p.pos.clone().add(new THREE.Vector3(0, p.i % 2 ? 3.8 : -3.8, 0)), cls: "port" + (p.heat > 0.2 ? " hot" : ""), p: 180, force: true, align: "center" });
  const head = (id, text, x, cls) => want.push({ id, text, pos: new THREE.Vector3(x, WALL_H + 22, wallZ(x) - 30), cls, p: 185, force: true, align: "center" });
  head("skyp", "PEOPLE · STUDIO AND REST", COL_X.person, "sky people");
  head("skyo", "WORKSPACES · ON THEIR OWN", COL_X.own, "sky own");
  head("sky", "AI AGENTS · MCP", COL_X.agent, "sky");
  for (const o of owns.values()) { const nm = (o.ws === demoWs ? "Showcase" : wsNames.get(o.ws)) || "a workspace";
    want.push({ id: "ow" + o.ws, text: "⏱ " + nm, pos: o.pos.clone().add(new THREE.Vector3(0, 2.6, 0)), cls: "call own name", p: 150, align: "center", force: true }); }
  if (!SHOW) for (const p of people.values()) if (p.shown) want.push({ id: "pp" + p.id, text: "● " + p.who, pos: p.pos.clone().add(new THREE.Vector3(0, 2.6, 0)), cls: "call person name", p: 150, align: "center", force: true });
  for (const c of calls) if (c.until > simTime) want.push({ id: c.id, text: c.text, pos: c.pos.clone().add(new THREE.Vector3(0, 3.2, 0)), cls: "call " + c.cls, p: 100, align: "center", fade: Math.min(1, (c.until - simTime) / 0.6) });
  for (const n of [hovered, selected]) if (n) want.push({ id: "n" + n.id, text: n.label + (n.table_count && !n.open ? ` · ${n.table_count} ${n.table_count === 1 ? "table" : "tables"}` : ""), pos: n.pos.clone().add(new THREE.Vector3(0, 2.2, 0)), cls: "node", p: 210, align: "center" });   // (what someone points at goes before every other)
  for (const a of agents.values()) if (a.thought && a.thought.until > simTime)
    want.push({ id: "th" + a.id, text: "“" + a.thought.text + "”", pos: a.pos.clone().add(new THREE.Vector3(0, 4.5, 0)), cls: "call thought", p: 95, align: "center", fade: Math.min(1, (a.thought.until - simTime) / 1.5) });
  if (!SHOW) for (const a of agents.values()) if (a.shown) want.push({ id: "ag" + a.id, text: "◆ " + a.who, pos: a.pos.clone().add(new THREE.Vector3(0, 2.6, 0)), cls: "call name", p: 150, align: "center", force: true });
  want.sort((a, b) => b.p - a.p);
  const strip = topStrip(), placed = [...strip], used = new Set();
  for (const w of want) {
    if (placed.length - strip.length >= 40 && !w.force) continue;
    _v.copy(w.pos).project(camera);
    if (_v.z > 1 || _v.x < -1.1 || _v.x > 1.1 || _v.y < -1.1 || _v.y > 1.1) continue;
    let el = labelEls.get(w.id);
    if (!el) { el = document.createElement("span"); labelBox.appendChild(el); labelEls.set(w.id, el); el._t = null; }
    if (el._t !== w.text) { el.textContent = w.text; el._t = w.text; el._w = 0; }
    el.className = "lbl3d " + w.cls;
    if (!el._w) { el.style.display = ""; el._w = el.offsetWidth; el._h = el.offsetHeight; }
    const sx = (_v.x + 1) / 2 * innerWidth, sy = (1 - _v.y) / 2 * innerHeight;
    const x = w.align === "right" ? sx - el._w : w.align === "center" ? sx - el._w / 2 : sx, y = sy - el._h / 2;
    const gap = el._on ? 1 : 5, r = [x - gap, y - gap, x + el._w + gap, y + el._h + gap];                    // (a hidden one needs more room to come back: no flicker at the edge)
    if (placed.some((q) => r[0] < q[2] && r[2] > q[0] && r[1] < q[3] && r[3] > q[1])) { el._on = false; continue; }
    placed.push(r); used.add(w.id); el._on = true;
    el.style.display = ""; el.style.opacity = w.fade ?? 1;
    el.style.transform = `translate(${x.toFixed(1)}px, ${y.toFixed(1)}px)`;
  }
  for (const [id, el] of labelEls) if (!used.has(id)) {
    if (/^(lane|stage|port|mcp|gate)/.test(id)) el.style.display = "none"; else { el.remove(); labelEls.delete(id); }
  }
  for (let i = calls.length - 1; i >= 0; i--) if (calls[i].until < simTime) calls.splice(i, 1);
}

// ── agents in the sky ─────────────────────────────────────────────────────
const AG = 64;
const aGeo = new THREE.BufferGeometry();
const aPos = new Float32Array(AG * 3), aHeat = new Float32Array(AG);
aGeo.setAttribute("position", new THREE.BufferAttribute(aPos, 3));
aGeo.setAttribute("aHeat", new THREE.BufferAttribute(aHeat, 1));
const aMat = new THREE.ShaderMaterial({
  transparent: true, depthWrite: false, blending: blend(), uniforms: { uScale: { value: innerHeight * 1.15 }, uCol: { value: C.agent }, uLight },
  vertexShader: `attribute float aHeat; varying float vH; uniform float uScale;
    void main() { vH = aHeat; vec4 mv = modelViewMatrix * vec4(position, 1.0); gl_Position = projectionMatrix * mv; gl_PointSize = (7.5 + aHeat * 7.0) * uScale / -mv.z; }`,
  fragmentShader: PAINT + `uniform vec3 uCol; varying float vH; void main() { float r = length(gl_PointCoord - 0.5) * 2.0;
    float a = (exp(-r * r * 6.0) * (0.35 + vH * 0.65) + 0.8 * exp(-r * r * 60.0)); if (a < 0.01 || vH < 0.0) discard; gl_FragColor = paint(uCol, a); }`,
});
const agentPoints = new THREE.Points(aGeo, aMat); agentPoints.frustumCulled = false; scene.add(agentPoints);

// ── people: a row in front of the stage (Studio UI and REST), as the agents are beyond the wall; the last 15 minutes ──
const people = new Map();       // "p:" + who -> {id, who, pos, goal, last (epoch s), heat}
const PPL = 40, PER_ROW = 5;
const pplGeo = new THREE.BufferGeometry(), pplPos = new Float32Array(PPL * 3), pplHeat = new Float32Array(PPL);
pplGeo.setAttribute("position", new THREE.BufferAttribute(pplPos, 3));
pplGeo.setAttribute("aHeat", new THREE.BufferAttribute(pplHeat, 1));
const pplMat = aMat.clone(); pplMat.uniforms = { uScale: aMat.uniforms.uScale, uCol: { value: C.person }, uLight };
const peoplePoints = new THREE.Points(pplGeo, pplMat); peoplePoints.frustumCulled = false; scene.add(peoplePoints);
const epochNow = () => Date.now() / 1000 + serverOffset / 1000;
// The 8 most active people (left) and AI agents (right) of the last 15 minutes, each in a place of their own above the wall:
// 4 rows of 2, staggered, the busiest at the top nearest the middle, names always shown. The rest are in the right column's list.
const TOP = 8;
// Above the wall, three columns over its whole width: people (left), workspaces on their own (middle), agents (right).
const COL_X = { person: -70, own: 0, agent: 70 };   // (the wall is 176 wide: six names across, each about 30 wide where they float)
function colSlot(center, i, n = 99) {           // (2 across, 34 apart, rows straight below each other; one alone in its row: centred)
  const row = Math.floor(i / 2), x = center + (i === n - 1 && i % 2 === 0 ? 0 : (i % 2) ? 17 : -17);
  return new THREE.Vector3(x, WALL_H + 14 - row * 9, wallZ(x) - 24 - row * 3);   // (9 apart: room for a name on two lines)
}
function slotPos(i, side, n) { return colSlot(side < 0 ? COL_X.person : COL_X.agent, i, n); }
// The 6 busiest workspaces working on their own (schedules, triggers, events arriving): the middle, between people and agents.
const OWN = 6, owns = new Map();               // ws -> {ws, pos, goal, last, heat, shown}
const ownGeo = new THREE.BufferGeometry(), ownPos = new Float32Array(OWN * 3), ownHeat = new Float32Array(OWN);
ownGeo.setAttribute("position", new THREE.BufferAttribute(ownPos, 3));
ownGeo.setAttribute("aHeat", new THREE.BufferAttribute(ownHeat, 1));
const ownMat = aMat.clone(); ownMat.uniforms = { uScale: aMat.uniforms.uScale, uCol: { value: C.data }, uLight };
const ownPoints = new THREE.Points(ownGeo, ownMat); ownPoints.frustumCulled = false; scene.add(ownPoints);
function ownSlot(i, n) { return colSlot(COL_X.own, i, n); }
function layoutOwn() {
  const list = [...(ranks.own || new Map()).values()].sort((a, b) => b.score - a.score).slice(0, OWN);
  const keep = new Set(list.map((r) => r.key));
  for (const [k, o] of owns) if (!keep.has(k)) owns.delete(k);
  list.forEach((r, i) => {
    let o = owns.get(r.key);
    if (!o) { o = { ws: r.key, pos: ownSlot(i).add(new THREE.Vector3(0, 6, 0)), goal: new THREE.Vector3(), heat: 0.8 }; owns.set(r.key, o); }
    o.goal.copy(ownSlot(i, list.length)); o.last = r.last || 0; o.i = i;
  });
}
function ownFrom(e) {        // where a workspace's own event starts: its figure (made now if it's new: the column's top meanwhile)
  const o = e.ws ? owns.get(e.ws) : null;
  if (!o && e.ws) relayout();
  if (o) { o.heat = 1; o.last = Math.max(o.last || 0, e.t || epochNow()); return o.pos.clone(); }
  return ownSlot(0, 1).add(new THREE.Vector3(0, 6, 0));
}
function updateOwn(dt) {
  const now = epochNow();
  let i = 0;
  for (const o of owns.values()) {
    if (i >= OWN) break;
    o.pos.lerp(o.goal, 1 - Math.exp(-dt * 2.5));
    o.heat *= Math.exp(-dt * 1.2);
    ownPos.set([o.pos.x, o.pos.y, o.pos.z], i * 3);
    ownHeat[i] = Math.max(0.4 * Math.max(0.35, 1 - (now - o.last) / WINDOW), o.heat);
    i++;
  }
  for (; i < OWN; i++) ownHeat[i] = -1;
  ownGeo.attributes.position.needsUpdate = true; ownGeo.attributes.aHeat.needsUpdate = true;
}
function layoutTop() {
  layoutOwn();
  const top = (actor) => [...ranks.who.values()].filter((r) => r.actor === actor).sort((a, b) => b.score - a.score).slice(0, TOP);
  const P = new Set(), A = new Set();
  const tp = top("person"), ta = top("agent");
  tp.forEach((r, i) => { const p = personOf({ who: r.who }, true); p.goal.copy(slotPos(i, -1, tp.length)); p.shown = true; P.add(p.id); });
  ta.forEach((r, i) => { const a = agentOf({ who: r.who }, true); a.goal.copy(slotPos(i, 1, ta.length)); a.shown = true; A.add(a.id); });
  for (const p of people.values()) if (!P.has(p.id)) { p.shown = false; p.goal.set(-47, WALL_H + 20, wallZ(-47) - 44); }
  for (const a of agents.values()) if (!A.has(a.id)) { a.shown = false; a.goal.set(47, WALL_H + 20, wallZ(47) - 44); }
}
let layoutSoon = null;
function relayout() { if (!layoutSoon) layoutSoon = setTimeout(() => { layoutSoon = null; recompute(); layoutTop(); }, 300); }
function personOf(e, quiet) {
  const id = "p:" + (e.who || "someone");
  let p = people.get(id);
  if (!p) {
    p = { id, who: e.who || "someone", pos: new THREE.Vector3(-47, WALL_H + 20, wallZ(-47) - 44), goal: new THREE.Vector3(-47, WALL_H + 20, wallZ(-47) - 44), last: 0, heat: 0, shown: false };
    people.set(id, p); if (!quiet) relayout();
  }
  return p;
}
function updatePeople(dt) {
  const now = epochNow();
  let gone = false;
  for (const [id, p] of people) if (now - p.last > WINDOW) { people.delete(id); gone = true; }
  if (gone) relayout();
  let i = 0;
  for (const p of people.values()) {
    if (i >= PPL) break;
    p.pos.lerp(p.goal, 1 - Math.exp(-dt * 2.5));                  // (glide into place)
    p.heat *= Math.exp(-dt * 1.2);
    if (!p.shown) continue;                                         // (not in the top 8: in the list only)
    pplPos.set([p.pos.x, p.pos.y, p.pos.z], i * 3);
    pplHeat[i] = Math.max(0.4 * Math.max(0.35, 1 - (now - p.last) / WINDOW), p.heat);
    i++;
  }
  for (; i < PPL; i++) pplHeat[i] = -1;
  pplGeo.attributes.position.needsUpdate = true; pplGeo.attributes.aHeat.needsUpdate = true;
}
function updateAgents(dt, now) {
  let i = 0;
  for (const [id, a] of agents) {
    if (now - a.last > WINDOW && !a.shown) { agents.delete(id); continue; }
    if (i >= AG) continue;
    a.pos.lerp(a.goal, 1 - Math.exp(-dt * 2.5));                  // (glide into place)
    a.heat *= Math.exp(-dt * 1.2);
    if (!a.shown) continue;
    const bob = reduced ? 0 : Math.sin(now * 0.6 + hash(id) * 6) * 0.6;
    aPos.set([a.pos.x, a.pos.y + bob, a.pos.z], i * 3);
    aHeat[i] = Math.max(0.45 + (reduced ? 0 : 0.12 * Math.sin(now * 1.6 + hash(id) * 6)), a.heat) * Math.max(0.5, 1 - (now - a.last) / WINDOW);
    i++;
  }
  for (; i < AG; i++) aHeat[i] = -1;
  aGeo.attributes.position.needsUpdate = true; aGeo.attributes.aHeat.needsUpdate = true;
}

// ── camera: a spring towards a shot; the tour when idle or on a showcase screen ──
let idleSince = performance.now() / 1000, tour = SHOW, shotUntil = 0, tourFollow = false;
const want = { pos: new THREE.Vector3(0, 80, 90), target: new THREE.Vector3(0, 9, -24), on: true };
function userActed() { idleSince = performance.now() / 1000; if (!SHOW && !follow) { tour = false; want.on = false; } document.body.classList.remove("idle"); }
if (controls) controls.addEventListener("start", () => { want.on = false; userMoved = true; tour = SHOW; if (follow) { follow = null; tourFollow = false; panel.hidden = true; } idleSince = performance.now() / 1000; shotUntil = performance.now() / 1000 + 20; });
let userMoved = false;                          // (someone moved the camera: their view stays, nothing refits it)
function freeRect() {                           // the part of the screen nothing covers: below the top bar, above the charts, left of the column
  const r = (sel) => { const el = document.querySelector(sel); if (!el) return null; const b = el.getBoundingClientRect(); return b.width && b.height ? b : null; };
  const side = r(".obs-side"), top = r(".obs-top"), lg = r(".obs-legend");
  const right = side && getComputedStyle(document.querySelector(".obs-side")).position === "fixed" ? side.left - 12 : innerWidth - 12;
  const over = ["#obs-machine", ".obs-stats"].map((s) => (getComputedStyle(document.querySelector(s) || document.body).position === "fixed" ? r(s) : null)).filter(Boolean);
  const bottom = (over.length ? Math.min(...over.map((b) => b.top)) - 12 : lg ? lg.top : innerHeight) - 14;     // (12: the stages' names on the floor's edge)
  return { left: Math.min(230, innerWidth * 0.18), right, top: (top ? top.bottom : 48) + 24, bottom };   // (left: room for the workspaces' names)
}
function fitAt(el, pts, f) {                    // the camera's distance and aim that fit pts into the free rect f, looking down at angle el
  const dir = new THREE.Vector3(0, Math.sin(el), Math.cos(el));
  const aw = Math.max(200, f.right - f.left), ah = Math.max(150, f.bottom - f.top), cx = (f.left + f.right) / 2, cy = (f.top + f.bottom) / 2;
  const cam = new THREE.PerspectiveCamera(camera.fov, innerWidth / innerHeight, 0.5, 2000);
  const target = new THREE.Vector3(0, 20, (zFront + zBack) / 2), right = new THREE.Vector3(), up = new THREE.Vector3(), v = new THREE.Vector3();
  let d = 220;
  for (let k = 0; k < 12; k++) {
    cam.position.copy(target).addScaledVector(dir, d); cam.lookAt(target); cam.updateMatrixWorld();
    let x0 = Infinity, x1 = -Infinity, y0 = Infinity, y1 = -Infinity;
    for (const p of pts) { v.copy(p).project(cam); const px = (v.x + 1) / 2 * innerWidth, py = (1 - v.y) / 2 * innerHeight; x0 = Math.min(x0, px); x1 = Math.max(x1, px); y0 = Math.min(y0, py); y1 = Math.max(y1, py); }
    const scale = Math.max((x1 - x0) / aw, (y1 - y0) / ah), perPx = 2 * d * Math.tan(THREE.MathUtils.degToRad(cam.fov) / 2) / innerHeight;
    right.setFromMatrixColumn(cam.matrixWorld, 0); up.setFromMatrixColumn(cam.matrixWorld, 1);
    target.addScaledVector(right, ((x0 + x1) / 2 - cx) * perPx).addScaledVector(up, (cy - (y0 + y1) / 2) * perPx);
    d *= scale;
  }
  return { d, target, pos: target.clone().addScaledVector(dir, d) };
}
function wide() {                               // the default view: the whole scene as large as the screen's free part allows, on any screen
  const pts = [];
  for (const x of [-80, 80]) {
    pts.push(new THREE.Vector3(x, 0, zFront + 9), new THREE.Vector3(x, 0, zBack - 2));                   // (the stage, its labels in front)
    pts.push(new THREE.Vector3(x * 1.1, WALL_H, wallZ(x * 1.1)));                                       // (the wall)
    pts.push(new THREE.Vector3(x, WALL_H + 24, wallZ(x) - 26));                                         // (people and agents, their headings)
  }
  const f = freeRect();
  let best = null;                              // (the tilt that shows it largest: steeper on a wide screen, flatter on a tall one)
  for (let el = 0.42; el <= 0.86; el += 0.04) { const r = fitAt(el, pts, f); if (!best || r.d < best.d) best = r; }
  if (controls) controls.maxDistance = Math.max(240, best.d * 1.15);            // (a small screen needs more: the floor would end under the charts)
  want.target.copy(best.target); want.pos.copy(best.pos); want.on = true;
}
function focusOn(p, d = 34) {
  const az = (hash(p.x + ":" + p.z) - 0.5) * 0.9;
  want.target.copy(p); want.pos.set(p.x + Math.sin(az) * d, p.y + d * 0.55, p.z + Math.cos(az) * d); want.on = true;
}
function nextShot(now) {
  shotUntil = now + 8 + Math.random() * 4;
  const hot = [...nodes.values()].filter((n) => n.heat > 0.15).sort((a, b) => b.heat - a.heat)[0];
  const ag = [...agents.values()].filter((a) => now - a.last < 8).sort((a, b) => b.last - a.last)[0];
  const r = Math.random();
  if (ag && r < 0.35) { follow = ag.id; tourFollow = true; showFollow(); }        // (the tour rides along with a busy agent for a shot)
  else if (hot && r < 0.75) focusOn(hot.goal, 30 + Math.random() * 14);
  else wide();
}
function cameraStep(dt, now) {
  if (!controls) return;
  if (follow) {
    const a = agents.get(follow);
    if (a) {                               // the agent's eye: from behind it, through the wall, onto the stage
      controls.minAzimuthAngle = -Infinity; controls.maxAzimuthAngle = Infinity; controls.maxPolarAngle = 1.5;
      want.target.set(a.pos.x * 0.55, 2, zMid + 6); want.pos.set(a.pos.x * 1.05, a.pos.y + 7, a.pos.z - 20); want.on = true;
    } else { follow = null; tourFollow = false; wide(); }      // (it went quiet and left: back to the wide view)
  } else if (controls.minAzimuthAngle === -Infinity && Math.abs(controls.getAzimuthalAngle()) < 0.6 && controls.getPolarAngle() < 1.4) {   // (back inside them: no snap)
    controls.minAzimuthAngle = -0.62; controls.maxAzimuthAngle = 0.62; controls.maxPolarAngle = 1.42;
  }
  // (no tour: the camera stays in the default view until someone moves it)
  if (want.on) {
    const k = 1 - Math.exp(-dt * (reduced ? 4 : 0.9));
    camera.position.lerp(want.pos, k); controls.target.lerp(want.target, k);
  }
  controls.update();
}

// ── sound: off by default; a hum that follows the load, a tone per agent call ──
const sound = {
  ctx: null, gain: null, on: false, last: 0,
  start() {
    this.ctx = new (window.AudioContext || window.webkitAudioContext)();
    const g = this.ctx.createGain(); g.gain.value = 0; g.connect(this.ctx.destination); this.master = g;
    const f = this.ctx.createBiquadFilter(); f.type = "lowpass"; f.frequency.value = 240; f.connect(g);
    for (const [hz, type] of [[55, "sine"], [82.4, "triangle"], [110.3, "sine"]]) { const o = this.ctx.createOscillator(); o.type = type; o.frequency.value = hz; o.connect(f); o.start(); }
    this.gain = g;
  },
  toggle() {
    this.on = !this.on;
    if (this.on && !this.ctx) this.start();
    if (this.ctx) this.ctx[this.on ? "resume" : "suspend"]();
  },
  level(rate) { if (this.on && this.gain) this.gain.gain.setTargetAtTime(0.015 + Math.min(0.06, rate * 0.003), this.ctx.currentTime, 1.5); },
  blip(i) {
    if (!this.on || !this.ctx) return;
    const t = this.ctx.currentTime; if (t - this.last < 0.09) return; this.last = t;
    const PENTA = [0, 2, 4, 7, 9], n = PENTA[i % 5] + 12 * Math.floor((i % 15) / 5);
    const o = this.ctx.createOscillator(), g = this.ctx.createGain();
    o.type = "sine"; o.frequency.value = 440 * Math.pow(2, n / 12);
    g.gain.setValueAtTime(0, t); g.gain.linearRampToValueAtTime(0.035, t + 0.01); g.gain.exponentialRampToValueAtTime(0.0001, t + 0.5);
    o.connect(g); g.connect(this.ctx.destination); o.start(t); o.stop(t + 0.55);
  },
};

// ── controls ──────────────────────────────────────────────────────────────
$("obs-tests")?.setAttribute("aria-pressed", showTests); showcaseLink();
$("obs-tests")?.addEventListener("click", (e) => {
  showTests = !showTests; e.currentTarget.setAttribute("aria-pressed", showTests); showcaseLink();
  try { localStorage.setItem("obs.tests", showTests ? "1" : "0"); } catch (_) { /* (private window: not remembered) */ }
  recompute(); renderRanks(); lastTop = ""; loadGraph(false);
});
$("obs-me")?.addEventListener("click", (e) => {
  meOnly = !meOnly; e.currentTarget.setAttribute("aria-pressed", meOnly); document.body.classList.toggle("me-only", meOnly);
  recompute(); renderRanks(); lastTop = ""; 
});
$("obs-pause")?.addEventListener("click", (e) => { paused = !paused; e.currentTarget.setAttribute("aria-pressed", paused); e.currentTarget.textContent = paused ? "Resume" : "Pause"; setLive(); });
$("obs-sound")?.addEventListener("click", (e) => { sound.toggle(); e.currentTarget.setAttribute("aria-pressed", sound.on); });
const demoBtn = $("obs-demo");
function demoShown(d) {
  if (demoBtn) { demoBtn.setAttribute("aria-pressed", !!d?.on); demoBtn.textContent = d?.on ? "Demo: on" : "Demo"; }
  let b = document.querySelector(".obs-banner");
  document.body.classList.toggle("demo-on", !!d?.on);
  if (d?.on && !b) { b = document.createElement("div"); b.className = "obs-banner"; b.textContent = "DEMO · SHOWCASE WORKSPACE: A REAL AI AGENT, REAL RUNS, SAMPLE DATA"; document.body.appendChild(b); }
  if (!d?.on && b) b.remove();
}
demoBtn?.addEventListener("click", async () => {
  const on = demoBtn.getAttribute("aria-pressed") !== "true";
  demoBtn.disabled = true; demoBtn.textContent = on ? "Starting…" : "Stopping…";
  try {
    const r = await fetch("/admin/observatory/demo", { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json", "HX-Request": "true" }, body: JSON.stringify({ on }) });
    const go = r.headers.get("HX-Redirect");                // (a sign-in with 2FA first: Keycloak, then back here)
    if (go && go.startsWith("/") && !go.startsWith("//")) { location.href = go; return; }
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || r.status);
    demoShown(d);
  } catch (e) { demoBtn.textContent = "Demo (failed)"; demoBtn.title = String(e.message || e); }
  finally { demoBtn.disabled = false; }
});
$("obs-quality")?.addEventListener("click", () => {
  const order = ["auto", "low", "medium", "high"], cur = tierAuto ? "auto" : tier, nx = order[(order.indexOf(cur) + 1) % order.length];
  tierAuto = nx === "auto"; setTier(tierAuto ? "medium" : nx);
});
// Light or dark: the Account setting (or the system's), unless the button here chose for this browser. The page's head script
// (observatory.html) decided it for the first picture; a switch recolours what is there: the camera and the events stay.
const systemLight = matchMedia("(prefers-color-scheme: light)");
function lookButton() {
  const b = $("obs-theme"); if (!b) return;
  b.textContent = "Theme: " + (LIGHT ? "light" : "dark"); b.title = `Switch to ${LIGHT ? "dark" : "light"}, in this browser (Account has the setting for all of Studio)`;
}
function applyLook(light) {
  LIGHT = light; root.dataset.mode = light ? "light" : "dark"; uLight.value = light ? 1 : 0;
  const p = look();
  for (const k of Object.keys(C)) C[k].set(p[k]);
  for (const [l, k] of [[ambient, "ambient"], [key, "key"], [rim, "rim"]]) { l.color.set(p[k][0]); l.intensity = p[k][1]; }
  for (const m of [pMat, fMat, aMat, pplMat, ownMat, membrane?.material]) if (m) m.blending = blend();
  fieldIdle();
  if (lanes.size) { buildFloors(); buildPorts(); paintEdges(0); }
  if (renderer) setTier(tier);
  lookButton();
}
const followed = () => (OBS.theme ? OBS.theme === "light" : systemLight.matches);
function chosenLook() { try { return SHOW ? "" : localStorage.getItem("obs.theme") || ""; } catch (_) { return ""; } }
$("obs-theme")?.addEventListener("click", () => {
  const light = !LIGHT;
  try { if (light === followed()) localStorage.removeItem("obs.theme"); else localStorage.setItem("obs.theme", light ? "light" : "dark"); } catch (_) { /* (private window: not remembered) */ }
  applyLook(light);
});
systemLight.addEventListener("change", () => { if (!chosenLook() && followed() !== LIGHT) applyLook(followed()); });
lookButton();
if (SHOW) {
  const nar = $("obs-narration");
  nar.innerHTML = '<span class="who">AI</span>Watching…'; nar.title = "The Observatory · AI"; nar.classList.add("on");
  const hint = document.createElement("div");
  hint.className = "obs-hint"; hint.textContent = "CLICK FOR FULLSCREEN";
  hint.addEventListener("click", () => { document.documentElement.requestFullscreen?.().catch(() => {}); hint.remove(); });
  document.body.appendChild(hint);
  setTimeout(() => hint.remove(), 9000);
  let t = null;
  addEventListener("pointermove", () => { document.body.classList.remove("idle"); clearTimeout(t); t = setTimeout(() => document.body.classList.add("idle"), 3000); });
}

// ── the loop ──────────────────────────────────────────────────────────────
const NARROW = matchMedia("(max-width: 820px)");
let prev = performance.now() / 1000, frames = 0, frameMs = 0, lastTierCheck = 0, lastPaint = 0;
function frame() {
  const now = performance.now() / 1000, dt = Math.min(0.1, now - prev); prev = now;
  if (!paused) simTime += dt;
  if (NARROW.matches) return;                    // (a phone gets the lists, not the picture: nothing to draw)
  pMat.uniforms.uTime.value = simTime;
  if (membrane) {
    membrane.material.uniforms.uTime.value = simTime;
    membrane.material.uniforms.uReveal.value = Math.min(1, Math.max(0, (now - started - 0.5) / 3));
  }
  for (const p of ports.values()) {
    p.heat *= Math.exp(-dt * 1.6);
    p.mesh.material.color.copy(C.port).lerp(C.agent, Math.min(1, p.heat));
    p.mesh.scale.setScalar(1 + p.heat * 0.35);
  }
  if (gate) gate.material.color.lerp(fade(C.person.clone(), 0.45), 1 - Math.exp(-dt * 2));
  updateNodes(dt, now); updateAgents(dt, now); updatePeople(dt); updateOwn(dt); cameraStep(dt, now);
  for (const L of lanes.values()) if (L.zs !== undefined && Math.abs(L.zs - L.z) > 0.01) L.zs += (L.z - L.zs) * (1 - Math.exp(-dt * 2.5));   // (lanes glide)
  for (const m of floors.children) if (m.userData.lane) m.position.z = m.userData.lane.zs - m.userData.lane.depth / 2;
  if (fHeat.length) { for (let i = 0; i < fHeat.length; i++) fHeat[i] *= Math.exp(-dt * 0.5); fGeo.attributes.aHeat.needsUpdate = true; fGeo.attributes.aCol.needsUpdate = true; }
  if (now - lastPaint > 0.25) { paintEdges(now - lastPaint); lastPaint = now; sound.level(stats ? stats.events / 60 : 0); }
  flushParticles();
  labels(now);
  const t0 = performance.now();
  if (composer && TIERS[tier].bloom && !LIGHT) composer.render(); else renderer.render(scene, camera);
  frameMs += performance.now() - t0 + dt * 1000 * 0; frames++;
  if (tierAuto && now - lastTierCheck > 4 && now - started > 12) {          // the frame rate picks the quality
    const fps = frames / (now - lastTierCheck);
    if (fps < 32 && tier !== "low") setTier(tier === "high" ? "medium" : "low");
    else if (fps > 57 && tier === "medium" && now - started > 20) setTier("high");
    else if (fps > 57 && tier === "low") setTier("medium");
    lastTierCheck = now; frames = 0; frameMs = 0;
  }
}
if (renderer) {
  renderer.setAnimationLoop(frame);
  document.addEventListener("visibilitychange", () => { renderer.setAnimationLoop(document.hidden ? null : frame); prev = performance.now() / 1000; });
  canvas.addEventListener("webglcontextlost", (e) => { e.preventDefault(); renderer.setAnimationLoop(null); });
  canvas.addEventListener("webglcontextrestored", () => location.reload());
}
loadGraph(true);
setInterval(() => loadGraph(false), 60000);

// ── the machine: CPU, network and disk over the same 15 minutes (sysmon, a sample every 5 s) ──
const bytes = (v) => v == null ? "–" : v >= 1e9 ? (v / 1e9).toFixed(1) + " GB" : v >= 1e6 ? (v / 1e6).toFixed(1) + " MB" : v >= 1e3 ? (v / 1e3).toFixed(0) + " KB" : v.toFixed(0) + " B";   // (per second: the card's title says so)
const MC = {
  cpu: { a: "cpu", b: "iowait", top: () => 100, fmt: (v) => v == null ? "–" : v.toFixed(0) + "%", na: "busy", nb: "disk wait" },
  mem: { a: "mem", top: () => 100, fmt: (v) => v == null ? "–" : v.toFixed(0) + "%", na: "in use" },     // (one series: no second line)
  net: { a: "rx", b: "tx", fmt: bytes, na: "in", nb: "out" },
  disk: { a: "read", b: "write", fmt: bytes, na: "read", nb: "write" },
};
let machine = null;
function mcPath(vals, n, top, close) {
  const pts = vals.map((v, i) => v == null ? null : [(i / Math.max(1, n - 1)) * 300, 54 - Math.min(1, v / top) * 50]);
  let d = "", on = false;
  for (const p of pts) { if (!p) { on = false; continue; } d += (on ? "L" : "M") + p[0].toFixed(1) + "," + p[1].toFixed(1); on = true; }
  if (close && d) { const f = pts.find(Boolean), l = [...pts].reverse().find(Boolean); d += `L${l[0].toFixed(1)},54L${f[0].toFixed(1)},54Z`; }
  return d;
}
function mcHead(el, c, m, i) {
  const at = i == null ? m.t.length - 1 : i, va = m[c.a][at], vb = c.b ? m[c.b][at] : null;
  const one = (color, name, v) => `<span>${color ? `<span class="k" style="background:var(${color})"></span>` : ""}${name} ${esc(v)}</span>`;
  el.querySelector(".at").textContent = i == null ? "" : hhmmss(m.t[at] * 1000);
  el.querySelector(".v").innerHTML = c.b ? one("--data", c.na, c.fmt(va)) + one("--ink-2", c.nb, c.fmt(vb)) : one("", c.na, c.fmt(va));                       // (a single series: the card's title names it, no key)
}
function drawMachine() {
  const m = machine;
  for (const el of document.querySelectorAll("#obs-machine .mc")) {
    const c = MC[el.dataset.k], svg = el.querySelector("svg");
    if (!m || !m.t || !m.t.length) { el.querySelector(".v").textContent = m && m.error ? "not available" : "–"; svg.innerHTML = ""; continue; }
    // (the window is always 15 minutes wide: a gap after a restart stays a gap, the newest sample on the right edge)
    const n = Math.round(m.window / 5) + 1, end = m.t[m.t.length - 1], idx = (t) => Math.round(n - 1 - (end - t) / 5);
    const A = new Array(n).fill(null), B = new Array(n).fill(null);
    m.t.forEach((t, i) => { const k = idx(t); if (k >= 0 && k < n) { A[k] = (m[c.a] || [])[i] ?? null; B[k] = c.b ? (m[c.b] || [])[i] ?? null : null; } });
    const top = c.top ? c.top() : Math.max(1024, ...A.filter((v) => v != null), ...B.filter((v) => v != null)) * 1.15;
    svg.innerHTML = `<line class="grid" x1="0" y1="54" x2="300" y2="54"/><line class="grid" x1="0" y1="29" x2="300" y2="29"/>` +
      `<path class="s1f" d="${mcPath(A, n, top, true)}"/><path class="s1" d="${mcPath(A, n, top)}"/>${c.b ? `<path class="s2" d="${mcPath(B, n, top)}"/>` : ""}<line class="cross" x1="-9" x2="-9" y1="0" y2="56"/>`;
    el._series = { A, B, n, end };
    if (!el._hover) mcHead(el, c, m);
  }
}
for (const el of document.querySelectorAll("#obs-machine .mc")) {
  const svg = el.querySelector("svg"), c = MC[el.dataset.k];
  svg.addEventListener("mousemove", (ev) => {
    if (!machine || !el._series) return;
    const r = svg.getBoundingClientRect(), k = Math.round(((ev.clientX - r.left) / r.width) * (el._series.n - 1));
    const t = el._series.end - (el._series.n - 1 - k) * 5, i = machine.t.findIndex((x) => Math.abs(x - t) < 3);
    el._hover = true;
    svg.querySelector(".cross")?.setAttribute("x1", (k / (el._series.n - 1)) * 300); svg.querySelector(".cross")?.setAttribute("x2", (k / (el._series.n - 1)) * 300);
    if (i >= 0) mcHead(el, c, machine, i);
  });
  svg.addEventListener("mouseleave", () => { el._hover = false; svg.querySelector(".cross")?.setAttribute("x1", -9); svg.querySelector(".cross")?.setAttribute("x2", -9); if (machine) mcHead(el, c, machine); });
}
function placeMachine() {                       // (the charts start where the hour's numbers end, whatever their width)
  const st = document.querySelector(".obs-stats"), mc = $("obs-machine");
  if (st && mc && innerWidth > 1100) mc.style.left = Math.round(st.getBoundingClientRect().right + 16) + "px";
}
addEventListener("resize", placeMachine);
let machinePlaced = false, coversTop = 0;
if (window.ResizeObserver) {                    // (the numbers fill in and the charts grow: the charts move over, the floor ends above both)
  const ro = new ResizeObserver(() => {
    placeMachine();
    const top = Math.round(freeRect().bottom);
    if (!machinePlaced || Math.abs(top - coversTop) < 3) return;
    coversTop = top;
    if (!userMoved && !follow) wide();
  });
  for (const el of [document.querySelector(".obs-stats"), $("obs-machine")]) if (el) ro.observe(el);
}
async function loadMachine() {
  try { const r = await fetch("/admin/observatory/machine", { headers: { accept: "application/json" } }); machine = await r.json(); }
  catch (_) { machine = { error: "offline" }; }
  drawMachine(); placeMachine();
  if (!machinePlaced) { machinePlaced = true; if (!userMoved && !follow) wide(); }   // (the charts' place known: the view fits above them)
}
loadMachine(); setInterval(loadMachine, 5000);
setInterval(hud, 5000);
window.__obs = { nodes, edges, agents, ports, log, play, lanes, field, stats: () => stats, tier: () => tier };   // (for the e2e test and debugging)

// ── the right column's width: dragged at its left edge, remembered per browser (double-click: back to the default) ──
(function () {
  const grip = document.getElementById("obs-side-grip"), root = document.documentElement;
  if (!grip) return;
  const set = (px) => root.style.setProperty("--obs-side", Math.round(Math.max(280, Math.min(innerWidth * 0.6, px))) + "px");
  try { const w = +localStorage.getItem("obs.side"); if (w) set(w); } catch (_) { /* (no storage: the default) */ }
  grip.addEventListener("pointerdown", (e) => {
    e.preventDefault(); grip.setPointerCapture(e.pointerId); document.body.classList.add("obs-resizing");
    const move = (ev) => set(innerWidth - ev.clientX);
    const up = () => {
      grip.removeEventListener("pointermove", move); grip.removeEventListener("pointerup", up); document.body.classList.remove("obs-resizing");
      try { localStorage.setItem("obs.side", String(parseInt(getComputedStyle(root).getPropertyValue("--obs-side")) || "")); } catch (_) { /* (not kept) */ }
    };
    grip.addEventListener("pointermove", move); grip.addEventListener("pointerup", up);
  });
  grip.addEventListener("dblclick", () => { root.style.removeProperty("--obs-side"); try { localStorage.removeItem("obs.side"); } catch (_) { /* */ } });
})();

// ── the right column fits the window (no scrolling of its own) ───────────────────────────────────────────────────────────
// Sections in order: busiest workspaces, items, who's active, on their own, just now. Each header toggles its section
// (collapsed: its #1 after the title); which are collapsed is remembered per browser (a showcase screen apart), "On their own"
// collapsed to start. fitSide: each open ranked section shows 3 rows; a collapsed ranked section's 3 rows go to the open ones
// (round robin, up to 10 each), and with "Just now" collapsed they fill the column. "Just now" takes the rest (at least 5
// lines) and scrolls inside. Rows wrap (two lines at most), so real heights are measured: one forced layout per fit, in a
// frame (fitSoon), on resize (ResizeObserver: the window, the column's grip, the answer and narration growing), renders and
// toggles. Too little room even for 3 each: rows go from the last section up, down to 1 each.
const SIDE = $("obs-side"), RANK_BASE = 3, NOW_MIN = 5;
const SHUT_KEY = "obs.shut" + (SHOW ? ".showcase" : "");
function firstOf(list, text) {
  const b = list.closest("section")?.querySelector(".obs-sec .first"); if (!b) return;
  if (b.textContent !== text) b.textContent = text;
  b.closest(".obs-sec").title = text ? "#1: " + text : "";
}
let fitFrame = 0;
function fitSoon() { if (SIDE && !fitFrame) fitFrame = requestAnimationFrame(() => { fitFrame = 0; fitSide(); }); }
function fitSide() {
  const secs = [...SIDE.querySelectorAll(":scope > section.obs-rank")], now = secs.find((s) => s.dataset.sec === "now");
  const ranked = secs.filter((s) => s !== now), open = ranked.filter((s) => !s.classList.contains("shut"));
  const rowsOf = (s) => [...s.querySelectorAll("ol > li.row")];
  for (const s of open) for (const li of rowsOf(s)) li.classList.remove("cut");          // (write: every row, to measure; no scrollbar meanwhile)
  SIDE.classList.add("fitting");
  const fixed = getComputedStyle(SIDE).position === "fixed";
  if (!fixed) {                                                                           // (a small screen: the page's flow, 3 each)
    for (const s of open) rowsOf(s).forEach((li, i) => li.classList.toggle("cut", i >= RANK_BASE));
    SIDE.classList.remove("fitting");
    return keepShown(ranked);
  }
  // read: the column's room, what doesn't vary (ask, answer, narration, headers, gaps), each row's height
  const cs = getComputedStyle(SIDE), gap = parseFloat(cs.rowGap) || 0;
  const room = SIDE.clientHeight - parseFloat(cs.paddingTop) - parseFloat(cs.paddingBottom);
  const kids = [...SIDE.children].filter((el) => el.getClientRects().length);
  let used = gap * Math.max(0, kids.length - 1);
  const h = new Map();                                                                   // section -> its rows' heights
  for (const el of kids) {
    const ol = el.matches("section.obs-rank") && el.querySelector(":scope > ol");
    if (!ol || ol.hidden) { used += el.getBoundingClientRect().height; continue; }
    used += ol.getBoundingClientRect().top - el.getBoundingClientRect().top;             // (its header)
    if (el === now) continue;
    const rows = rowsOf(el), other = [...ol.children].filter((li) => !li.classList.contains("row"));
    for (const li of other) used += li.getBoundingClientRect().height;                  // ("nothing in the last 15 minutes")
    h.set(el, rows.map((li) => li.getBoundingClientRect().height));
  }
  const all = [...h.values()].flat(), rowLine = all.length ? Math.min(...all) : 24;   // (a one-line row: what a collapsed section's 3 rows give)
  let nowMin = 0;
  if (now && !now.classList.contains("shut")) {
    const tl = [...now.querySelectorAll("ol > li")].slice(0, NOW_MIN).map((li) => li.getBoundingClientRect().height);
    const one = tl.length ? Math.min(...tl) : 20;
    nowMin = tl.reduce((a, b) => a + b, 0) + one * (NOW_MIN - tl.length);
  }
  // compute: 3 each, then the collapsed sections' rows (all the room with Just now collapsed), round robin
  const show = new Map(open.map((s) => [s, Math.min(RANK_BASE, h.get(s)?.length || 0)]));
  const sum = (s, n) => (h.get(s) || []).slice(0, n).reduce((a, b) => a + b, 0);
  let left = room - used - nowMin - open.reduce((a, s) => a + sum(s, show.get(s)), 0);
  for (let i = open.length - 1; left < 0 && open.some((s) => show.get(s) > 1); i = (i - 1 + open.length) % open.length) {
    const s = open[i], n = show.get(s); if (n > 1) { left += h.get(s)[n - 1]; show.set(s, n - 1); }
  }
  let give = Math.min(Math.max(0, left), now && !now.classList.contains("shut") ? (ranked.length - open.length) * RANK_BASE * rowLine : Infinity);
  for (let grew = true; grew;) {
    grew = false;
    for (const s of open) {
      const n = show.get(s), next = h.get(s)?.[n];
      if (n < RANK_MAX && next != null && next <= give) { give -= next; show.set(s, n + 1); grew = true; }
    }
  }
  for (const s of open) rowsOf(s).forEach((li, i) => li.classList.toggle("cut", i >= show.get(s)));   // (write)
  SIDE.classList.remove("fitting");
  keepShown(ranked);
}
function keepShown(ranked) {                       // (the rows on screen: a row that comes into view later pulses)
  const kind = { ws: "ws", items: "items", who: "who", own: "own" };
  for (const s of ranked) if (kind[s.dataset.sec])
    shown[kind[s.dataset.sec]] = [...s.querySelectorAll(s.classList.contains("shut") ? "ol > li.row" : "ol > li.row:not(.cut)")]   // (collapsed: all, so opening it doesn't pulse)
      .map((li) => li.dataset.ws || li.dataset.node || li.dataset.who || li.dataset.own);
}
(function () {
  if (!SIDE) return;
  let shut = null;
  try { const v = JSON.parse(localStorage.getItem(SHUT_KEY)); if (Array.isArray(v)) shut = new Set(v.filter((x) => typeof x === "string")); } catch (_) { /* (no storage: the default) */ }
  const sections = [...SIDE.querySelectorAll(":scope > section.obs-rank")];
  const setShut = (s, on) => {
    s.classList.toggle("shut", on);
    const b = s.querySelector(".obs-sec"), ol = s.querySelector(":scope > ol");
    b.setAttribute("aria-expanded", String(!on)); ol.hidden = on;
  };
  if (shut) for (const s of sections) setShut(s, shut.has(s.dataset.sec));           // (else the page's own: "On their own" collapsed)
  for (const s of sections) s.querySelector(".obs-sec").addEventListener("click", () => {
    setShut(s, !s.classList.contains("shut"));
    try { localStorage.setItem(SHUT_KEY, JSON.stringify(sections.filter((x) => x.classList.contains("shut")).map((x) => x.dataset.sec))); } catch (_) { /* (not kept) */ }
    fitSoon();
  });
  const ro = new ResizeObserver(fitSoon);
  ro.observe(SIDE);
  for (const el of [$("obs-answer"), $("obs-narration"), $("obs-ask")]) if (el) ro.observe(el);
  document.fonts?.ready.then(fitSoon);
  fitSoon();
})();
