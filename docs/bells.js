// Five front desk bells, seen from above. Each dome is also a clock face.
// The docs and the demo share this transparent watercolor.
(() => {
  if (document.querySelector("canvas.bells")) return;

  const PAINT = `
precision highp float;
uniform vec2 size;      // canvas in pixels
uniform float cell;     // one dither pixel
uniform float dark;     // 1 on a dark page
uniform float weight;   // thickens the hands for small marks
uniform vec2 fade;      // where rings dissolve: bottom edge, other edges
uniform vec4 bell[5];   // x, y and radius in canvas heights, then the hour
uniform float age[5];   // seconds since each bell last rang

const float PI = 3.14159265;
const vec3 AQUA = vec3(.04, .70, .74), COBALT = vec3(.14, .38, .94), GREEN = vec3(.12, .74, .50);
const vec3 VIOLET = vec3(.50, .30, .90), ROSE = vec3(.98, .32, .58), CORAL = vec3(1., .50, .36);
const vec3 GOLD = vec3(1., .80, .14), SKY = vec3(.22, .66, .98);

vec3 density, gold, light;  // pigment on paper, gold over the mask, glow on a dark page
float grain, threshold, gap, mask, edge, cover;
vec4 slow, mid, fine;

float hash(vec2 p) {
  p = fract(p * vec2(123.34, 456.21));
  p += dot(p, p + 45.32);
  return fract(p.x * p.y);
}
float noise(vec2 p) {
  vec2 i = floor(p), f = fract(p);
  f = f * f * f * (f * (f * 6. - 15.) + 10.);
  return mix(mix(hash(i), hash(i + vec2(1, 0)), f.x),
             mix(hash(i + vec2(0, 1)), hash(i + vec2(1, 1)), f.x), f.y);
}
const mat2 turn = mat2(.8, .6, -.6, .8);
float two(vec2 p) { return noise(p) * .62 + noise(turn * p * 2.1 + 9.) * .38; }
float four(vec2 p) {
  float a = .5, sum = 0.;
  for (int i = 0; i < 4; i++) { sum += a * noise(p); p = turn * p * 2.03 + 17.1; a *= .5; }
  return sum / .9375;
}
float bayer(vec2 c) {
  float v = 0., k = .5;
  for (int i = 0; i < 3; i++) {
    vec2 b = mod(floor(c), 2.);
    v += (b.x < .5 ? (b.y < .5 ? 0. : 3.) : (b.y < .5 ? 2. : 1.)) * k * .5;
    k *= .25;
    c = floor(c / 2.);
  }
  return v + .0078;
}

// Every brush stroke blends the same twelve noises with its own weights.
vec4 blend(float seed) {
  vec4 w = fract(sin(vec4(seed * 12.98 + 1., seed * 7.23 + 2., seed * 3.71 + 5., seed * 9.17 + 4.)) * 437.58);
  return w / (w.x + w.y + w.z + w.w);
}
float wobble(float seed) {
  vec4 w = blend(seed);
  return .022 * (dot(mid, w) - .5) + .006 * (dot(fine, w.wzyx) - .5);
}
// A transparent wash that pools at its edge. d is negative inside the shape.
float wash(float d, float seed) {
  d += wobble(seed);
  float n = dot(slow, blend(seed + 3.));
  float pool = .5 * exp(-pow((d + .0045) / .0042, 2.)) + .16 * exp(-pow((d + .012) / .014, 2.));
  float body = .18 + 1.05 * n + .12 * smoothstep(.018, 0., abs(n - .5));
  return smoothstep(edge, -edge, d) * (body + pool) * (1. + .9 * (grain - .5));
}
void glaze(float d, vec3 ink, float strength, float seed) {
  density -= log(ink) * strength * wash(d, seed);
}
// Masking fluid: leave bare paper inside the shape.
void keep(float d) { mask = max(mask, smoothstep(edge, -edge, d + .16 * wobble(9.))); }
float line(vec2 p, vec2 a, vec2 b) {
  vec2 q = p - a, d = b - a;
  return length(q - d * clamp(dot(q, d) / dot(d, d), 0., 1.));
}

void rings(float d, float r, float t, vec3 a, vec3 b, vec3 c, float seed, float reach) {
  for (int i = 0; i < 4; i++) {
    float f = float(i), at = t - f * .34;
    if (at <= 0.) continue;
    float life = exp(-at * .52), width = .016 + .01 * at, off = d - r * .98 - at * .2;
    if (life < .012 || abs(off) > width * 3. + .03) continue;
    vec3 ink = f < .5 ? a : f < 1.5 ? b : f < 2.5 ? c : a;
    float wet = .7 * life * wash(abs(off) - (.004 + width * (1.05 - .22 * f)) * sqrt(life), seed + f * 1.3);
    float dots = .45 * life * gap * step(threshold, 1.1 * life * (1. - .16 * f) * exp(-off * off / width / width));
    float amount = (wet + dots) * step(threshold, reach * 1.15 - .06) * mix(.45, 1., reach);
    density -= log(ink) * amount;
    light += mix(ink, vec3(1.), .12) * amount;
  }
}

void ring_bell(vec2 p, vec4 b, float t, float seed, vec3 a, vec3 c, vec3 e, float reach) {
  float r = b.z;
  if (r <= 0.) return;
  vec2 q = p - b.xy;
  float d = length(q), angle = atan(q.x, q.y);
  rings(d, r, t, a.b < .2 ? ROSE : a, c.b < .4 ? VIOLET : c, e, seed, reach);
  if (d > r * 1.08) return;
  cover = max(cover, smoothstep(edge, -edge, d - r + wobble(seed + 2.)));

  glaze(d - r, a, .6, seed + 2.);
  glaze(d - r * .75, c, .62, seed + 4.);
  glaze(length(q - r * vec2(.05, -.06)) - r * .54, e, .46, seed + 6.);
  float shade = .8 * smoothstep(-.5, .95, dot(q / r, vec2(.6, -.8))) * smoothstep(r * .74, r * .7, d);
  density -= log(e) * .3 * gap * step(threshold, shade);

  float hour = PI / 6., tick = mod(angle + hour * .5, hour) - hour * .5;
  float quarter = step(abs(mod(floor(angle / hour + .5) + 12., 3.)), .5);
  keep(max(abs(tick) * d - r * mix(.011, .018, quarter) * weight, abs(d - r * .875) - r * mix(.04, .062, quarter)));
  float m = fract(b.w) * 2. * PI, h = b.w * hour;
  vec2 minute = r * vec2(sin(m), cos(m)), hand = r * vec2(sin(h), cos(h));
  keep(line(q, minute * .2, minute * .66) - r * .017 * weight);
  keep(line(q, hand * .2, hand * .44) - r * .03 * weight);
  float glint = abs(angle + .85);
  keep(max(abs(d - r * .66) - r * .014 * smoothstep(.62, 0., glint), (glint - .6) * r));

  float press = .045 * exp(-t * 6.);  // the button dips when it rings
  keep(d - r * (.215 - press));
  float button = d - r * (.165 - press) + .25 * wobble(5.);
  gold = max(gold, -log(GOLD) * 1.1 * smoothstep(edge, -edge, button) * (1. + .7 * (grain - .5))
    * (.55 + .9 * slow.y + .35 * exp(-pow((button + .004) / .004, 2.))));
}

void main() {
  vec2 px = gl_FragCoord.xy, p = px / size.y, inside = fract(px / cell);
  float w = size.x / size.y;
  edge = 1.1 / size.y;
  grain = .72 * four(px / cell * .8) + .28 * noise(px / cell * 2.1);
  threshold = bayer(floor(px / cell));
  gap = step(.12, inside.x) * step(.12, inside.y);
  slow = vec4(four(p * 2.3), four(p * 2.9 + 31.), two(p * 4.7 + 57.), two(p * 1.3 + 83.));
  mid = vec4(two(p * 6.), two(p * 8. + 21.), two(p * 11. + 43.), two(p * 5. + 71.));
  fine = vec4(noise(p * 33.), noise(p * 41. + 7.), noise(p * 27. + 3.), noise(p * 52. + 5.));
  density = gold = light = vec3(0.);
  mask = cover = 0.;

  float reach = smoothstep(0., fade.x, p.y);
  if (fade.y > 0.) reach *= smoothstep(0., fade.y, min(1. - p.y, min(p.x, w - p.x)));
  ring_bell(p, bell[0], age[0], 0., AQUA, COBALT, VIOLET, reach);
  ring_bell(p, bell[1], age[1], 2., ROSE, VIOLET, COBALT, reach);
  ring_bell(p, bell[2], age[2], 6., GREEN, AQUA, COBALT, reach);
  ring_bell(p, bell[3], age[3], 4., GOLD, CORAL, ROSE, reach);
  ring_bell(p, bell[4], age[4], 5., SKY, GREEN, AQUA, reach);

  // On a light page, alpha lets the page show through as the paper.
  vec3 paint = exp(-density * (1. - .97 * mask) - gold);
  float clear = min(paint.r, min(paint.g, paint.b));
  vec4 day = vec4(paint - clear, 1. - clear);
  day = mix(day, vec4(paint, 1.), cover);
  // On a dark page, the bells stay on their own paper and the rings glow.
  vec3 glow = 1. - exp(-3.2 * light);
  vec4 night = mix(vec4(glow, max(glow.r, max(glow.g, glow.b))), vec4(paint, 1.), cover);
  gl_FragColor = mix(day, night, dark);
}`;

  // Position across the canvas, height, radius, hour, and when it rings in the eight-second round.
  const DESK = [
    [0.7, 0.63, 0.49, 7, 1.5],
    [0.89, 0.79, 0.33, 9.5, 2.1],
    [0.51, 0.86, 0.25, 1.25, 2.6],
    [0.115, 0.76, 0.31, 4.75, 5.9],
    [0.315, 0.9, 0.2, 11, 5.2],
  ];
  const ROUND = 8;

  const scene = document.createElement("canvas");
  scene.className = "bells";
  scene.setAttribute("aria-hidden", "true");
  const gl = scene.getContext("webgl", { antialias: false, preserveDrawingBuffer: true });
  if (!gl) return;
  const program = gl.createProgram();
  for (const [type, source] of [
    [gl.VERTEX_SHADER, "attribute vec2 a; void main() { gl_Position = vec4(a, 0, 1); }"],
    [gl.FRAGMENT_SHADER, PAINT],
  ]) {
    const shader = gl.createShader(type);
    gl.shaderSource(shader, source);
    gl.compileShader(shader);
    gl.attachShader(program, shader);
  }
  gl.linkProgram(program);
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) return;
  gl.useProgram(program);
  gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
  gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 3, -1, -1, 3]), gl.STATIC_DRAW);
  gl.enableVertexAttribArray(0);
  gl.vertexAttribPointer(gl.getAttribLocation(program, "a"), 2, gl.FLOAT, false, 0, 0);
  const uniform = (name) => gl.getUniformLocation(program, name);
  const [size, cell, dark, age, bell] = ["size", "cell", "dark", "age", "bell"].map(uniform);
  gl.uniform1f(uniform("weight"), 1);
  gl.uniform2f(uniform("fade"), 0.5, 0);

  const motion = matchMedia("(prefers-reduced-motion: reduce)");
  const demo = document.getElementById("demo");
  const start = performance.now();
  let rang = -Infinity;
  let frame, painted = 0, visible = false;

  function paint() {
    const now = motion.matches ? 3.9 : (performance.now() - start) / 1000;
    const ages = DESK.map(([, , , , at]) => (now - at + 2 * ROUND) % ROUND);
    // In the demo, the largest bell waits for a real callback.
    if (demo) ages[0] = motion.matches ? 60 : now - rang;
    const night = getComputedStyle(scene).getPropertyValue("--night").trim() === "1";
    gl.uniform1f(dark, night ? 1 : 0);
    gl.uniform1fv(age, ages.map((t) => Math.min(t, 60)));
    gl.drawArrays(gl.TRIANGLES, 0, 3);
  }
  function render() {
    cancelAnimationFrame(frame);
    if (!visible || document.hidden || !scene.width) return;
    if (motion.matches || performance.now() - painted > 30) {
      paint();
      painted = performance.now();
    }
    if (!motion.matches) frame = requestAnimationFrame(render);
  }

  new ResizeObserver(() => {
    const { clientWidth: w, clientHeight: h } = scene;
    if (!w || !h) return;
    const scale = Math.min(2, Math.max(1, Math.round(devicePixelRatio)));
    scene.width = w * scale;
    scene.height = h * scale;
    gl.viewport(0, 0, scene.width, scene.height);
    gl.uniform2f(size, scene.width, scene.height);
    gl.uniform1f(cell, (w < 700 ? 2 : 3) * scale);
    // Shrink the bells on narrow pages so they keep their distance.
    const fit = Math.min(1, Math.max(0.74, w / h / 5));
    gl.uniform4fv(bell, DESK.flatMap(([x, y, r, hour]) => [(x * w) / h, 1 - (1 - y) * fit, r * fit, hour]));
    render();
  }).observe(scene);
  new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    render();
  }).observe(scene);
  motion.addEventListener("change", render);
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", render);
  new MutationObserver(render).observe(document.documentElement, { attributes: true });
  document.addEventListener("visibilitychange", render);
  document.addEventListener("ring", () => {
    rang = (performance.now() - start) / 1000;
  });

  // Mintlify can replace the page shell on navigation.
  function mount() {
    if (!scene.isConnected) {
      (demo ?? document.querySelector('[data-layout-item="layout"]'))?.prepend(scene);
    }
  }
  mount();
  if (!demo) new MutationObserver(mount).observe(document.body, { childList: true, subtree: true });
})();
