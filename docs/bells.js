// Five front desk bells with a cron star for a button. Each ring sends up * * * * *.
// The docs and the demo share this transparent watercolor.
(() => {
  if (document.querySelector("canvas.bells")) return;

  const PAINT = `
precision highp float;
uniform vec2 size;      // canvas in pixels
uniform float cell;     // one dither pixel
uniform float dark;     // 1 on a dark page
uniform vec2 fade;      // where rings dissolve: bottom edge, other edges
uniform vec3 bell[5];   // x, y and radius in canvas heights
uniform float age[5];   // seconds since each bell last rang

const float PI = 3.14159265;
const vec3 AQUA = vec3(.04, .70, .74), COBALT = vec3(.14, .38, .94), GREEN = vec3(.12, .74, .50);
const vec3 VIOLET = vec3(.50, .30, .90), ROSE = vec3(.98, .32, .58), CORAL = vec3(1., .50, .36);
const vec3 GOLD = vec3(1., .80, .14), SKY = vec3(.22, .66, .98);

vec3 density, light;  // pigment on paper, glow on a dark page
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

float slab(vec2 p, vec2 half_size, float r) {
  vec2 q = abs(p) - half_size + r;
  return length(max(q, 0.)) + min(max(q.x, q.y), 0.) - r;
}
float star(vec2 p, float arm, float width) {
  float d = 9.;
  for (int i = 0; i < 3; i++) {
    float turn = float(i) * PI / 3.;
    vec2 tip = arm * vec2(sin(turn), cos(turn));
    d = min(d, line(p, -tip, tip));
  }
  return d - width;
}
// Five stars in an arc over the bell, one for each field of a cron expression.
void stars(vec2 q, float r, float t, float seed) {
  float show = smoothstep(0., .15, t) * smoothstep(3.6, 2.2, t);
  if (show <= 0.) return;
  float n = clamp(floor(atan(q.x, q.y) / .4 + .5), -2., 2.), rise = r * 1.5 + .13 * (1. - exp(-t * 1.3));
  float arm = .008 + r * .125, d = star(q - rise * vec2(sin(n * .4), cos(n * .4)), arm, arm * .27);
  if (d > .03) return;
  float clear = show * smoothstep(edge, -edge, d + .35 * wobble(seed));
  density *= 1. - clear;
  light *= 1. - clear;
  vec3 ink = n < -1.5 ? AQUA : n < -.5 ? COBALT : n < .5 ? VIOLET : n < 1.5 ? ROSE : CORAL;
  float amount = show * wash(d, seed + n);
  density -= log(ink) * amount * 1.05;
  light += mix(ink, vec3(1.), .1) * amount * .62;
}

void ring_bell(vec2 p, vec3 b, float t, float seed, vec3 dome_ink, vec3 shade_ink, vec3 base_ink, float reach) {
  float r = b.z;
  if (r <= 0.) return;
  rings(length(p - b.xy - vec2(0., r * .1)), r * 1.02, t, dome_ink.b < .2 ? ROSE : dome_ink,
        shade_ink.b < .4 ? VIOLET : shade_ink, base_ink, seed, reach);
  stars(p - b.xy + vec2(0., r * .42), r, t, seed);

  float sway = .05 * exp(-t * 2.2) * sin(t * 26.), press = .07 * exp(-t * 6.);
  vec2 u = mat2(cos(sway), sin(sway), -sin(sway), cos(sway)) * (p - b.xy) / r;
  if (length(u) > 1.5) return;
  vec2 q = u + vec2(0., .42);
  float dome = max(length(q) - .88, -q.y) * r;
  float base = slab(u + vec2(0., .6), vec2(1., .125), .11) * r;
  float stem = slab(u - vec2(0., .46 - press), vec2(.055, .07), .02) * r;
  float button = star(u - vec2(0., .735 - press), .225, .062) * r;
  float body = min(min(dome, base), min(stem, button));
  cover = max(cover, smoothstep(edge, -edge, body + .5 * wobble(seed + 2.)));
  density *= 1. - smoothstep(edge, -edge, body);

  glaze(dome, dome_ink, .85, seed + 2.);
  glaze(max(dome, (.72 - length(q - vec2(-.24, .22))) * r), shade_ink, .55, seed + 4.);
  float shade = .9 * smoothstep(-.1, .9, u.x - .3 * q.y) * smoothstep(edge, -edge, dome);
  density -= log(shade_ink) * .32 * gap * step(threshold, shade);
  if (button > 0.) glaze(stem, base_ink, .9, seed + 5.);
  glaze(base, base_ink, 1.05, seed + 6.);
  glaze(button, base_ink, 1.05, seed + 7.);
  float glint = abs(atan(q.y, -q.x) - .85);
  keep(max(abs(length(q) - .66) - .045 * smoothstep(.55, 0., glint), glint - .5) * r);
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
  density = light = vec3(0.);
  mask = cover = 0.;

  float reach = smoothstep(0., fade.x, p.y);
  if (fade.y > 0.) reach *= smoothstep(0., fade.y, min(1. - p.y, min(p.x, w - p.x)));
  ring_bell(p, bell[0], age[0], 0., GOLD, CORAL, COBALT, reach);
  ring_bell(p, bell[1], age[1], 2., ROSE, VIOLET, COBALT, reach);
  ring_bell(p, bell[2], age[2], 6., GREEN, AQUA, COBALT, reach);
  ring_bell(p, bell[3], age[3], 4., VIOLET, COBALT, ROSE, reach);
  ring_bell(p, bell[4], age[4], 5., SKY, AQUA, VIOLET, reach);

  // On a light page, alpha lets the page show through as the paper.
  vec3 paint = exp(-density * (1. - .97 * mask));
  float clear = min(paint.r, min(paint.g, paint.b));
  vec4 day = vec4(paint - clear, 1. - clear);
  day = mix(day, vec4(paint, 1.), cover);
  // On a dark page, the bells stay on their own paper and the rings glow.
  vec3 glow = 1. - exp(-3.2 * light);
  vec4 night = mix(vec4(glow, max(glow.r, max(glow.g, glow.b))), vec4(paint, 1.), cover);
  gl_FragColor = mix(day, night, dark);
}`;

  // Position across the canvas, height, radius, and when it rings in the eight-second round.
  const DESK = [
    [0.7, 0.35, 0.29, 1.5],
    [0.888, 0.38, 0.21, 2.2],
    [0.515, 0.28, 0.17, 2.9],
    [0.115, 0.36, 0.2, 5.9],
    [0.32, 0.24, 0.13, 5.2],
  ];
  const ROUND = 8;
  const pixel = new Uint8Array(4);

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
  gl.uniform2f(uniform("fade"), 0.5, 0);

  const motion = matchMedia("(prefers-reduced-motion: reduce)");
  const demo = document.getElementById("demo");
  const start = performance.now();
  let rang = -Infinity;
  let frame, next = 0, frames = 0, detail = 1, visible = false;

  function paint() {
    const now = motion.matches ? 3.9 : (performance.now() - start) / 1000;
    const ages = DESK.map(([, , , at]) => (now - at + 2 * ROUND) % ROUND);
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
    if (motion.matches) {
      if (detail < 1) return fit();
      return paint();
    }
    const began = performance.now();
    if (began >= next) {
      paint();
      gl.readPixels(0, 0, 1, 1, gl.RGBA, gl.UNSIGNED_BYTE, pixel); // Wait for the frame.
      const cost = performance.now() - began;
      // The first frame includes compiling. After that, a slow one means there is no GPU,
      // so draw fewer pixels and leave the CPU free between frames.
      if (frames++ && cost > 80 && detail > 0.25) fit(Math.max(0.25, detail * Math.sqrt(40 / cost)));
      next = performance.now() + Math.min(1000, Math.max(26, 7 * cost));
    }
    frame = requestAnimationFrame(render);
  }

  function fit(quality) {
    const { clientWidth: w, clientHeight: h } = scene;
    if (!w || !h) return;
    detail = typeof quality === "number" ? quality : 1;
    const scale = detail * Math.min(2, Math.max(1, Math.round(devicePixelRatio)));
    scene.width = w * scale;
    scene.height = h * scale;
    gl.viewport(0, 0, scene.width, scene.height);
    gl.uniform2f(size, scene.width, scene.height);
    gl.uniform1f(cell, Math.max(1, Math.round((w < 700 ? 2 : 3) * scale)));
    // Shrink the bells on narrow pages so they keep their distance.
    const narrow = Math.min(1, w / h / 3.6);
    gl.uniform3fv(bell, DESK.flatMap(([x, y, r]) => [(x * w) / h, y * narrow, r * narrow]));
    if (detail === 1) render();
    else paint();
  }

  new ResizeObserver(fit).observe(scene);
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
