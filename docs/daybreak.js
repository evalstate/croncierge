// The demo and the docs share this small, transparent, three-ink landscape.
// Paint at the dither resolution. CSS enlarges the pixels without smoothing.
(() => {
  if (document.querySelector("canvas.daybreak")) return;

  const { abs, exp, floor, round, sin, cos } = Math;
  const clamp = (x) => Math.max(0, Math.min(x, 1));
  const mix = (a, b, t) => a + (b - a) * t;
  const smooth = (x) => x * x * (3 - 2 * x);
  const fade = (a, b, x) => smooth(clamp((x - a) / (b - a)));
  const wash = (x) => exp(-x * x);

  // Fixed paper grain keeps the dither still as the pigment moves beneath it.
  let seed = 42;
  const paper = Float32Array.from({ length: 65536 }, () => {
    seed = (1664525 * seed + 1013904223) >>> 0;
    return seed / 2147483648 - 1;
  });
  const bayer = [0, 8, 2, 10, 12, 4, 14, 6, 3, 11, 1, 9, 15, 7, 13, 5];

  function noise(x, y) {
    const n = (floor(y) << 8) + floor(x);
    const u = smooth(x - floor(x));
    return mix(
      mix(paper[n & 65535], paper[(n + 1) & 65535], u),
      mix(paper[(n + 256) & 65535], paper[(n + 257) & 65535], u),
      smooth(y - floor(y)),
    );
  }

  function paint({ width, height, data }, t) {
    const sea = 0.583;
    const sunX = round(0.665 * width);
    const sunY = round((0.453 + 0.054 * sin(t / 4)) * height) / height;
    for (let i = 0; i < width; i++) {
      // Measure in heights to keep the sun round at any aspect ratio.
      const x = i / height;
      const dx = (i - sunX) / height;
      const distance = abs(dx);
      const edge = fade(0, 1.8, distance);
      const sky = 0.143 + 0.12 * noise(x * 0.85, 1) + 0.037 * cos(t * 0.3 + x * 2.4);
      const ridge = (scale, offset, base, relief) =>
        base + relief * noise(x * scale, offset) + 0.024 * noise(x * 5, offset + 3)
        + 0.012 * noise(x * 19, offset + 7) + 0.006 * noise(x * 43, offset);
      const far = sea - edge * ridge(0.93, 9, 0.193, 0.112);
      const middle = sea - fade(0.47, 2.1, distance) * ridge(0.91, 23, 0.152, 0.135);
      const near = sea - fade(0.92, 2.9, distance) * ridge(1, 17, 0.089, 0.067);

      for (let j = 0; j < height; j++) {
        const y = j / height;
        const grain = paper[(i + j * 443) & 65535];
        const texture = noise(x * 4, y * 7) + 0.46 * noise(x * 12, y * 18)
          + 0.21 * noise(x * 28, y * 37) + grain * 0.1;
        let blue = 0, coral = 0, indigo = 0;
        if (y >= sea) {
          // Broken reflections move along the scan lines.
          const depth = y - sea;
          const wave = noise(6 * x + 0.42 * sin(t * 0.43 + y * 31), j * 1.7 + 0.07 * t);
          const glint = noise(14 * x + 0.55 * sin(t * 0.36 + j), j * 32 + 0.062 * t);
          if (glint < 0.66 && (depth >= 0.025 || glint < 0.02)) {
            blue = 0.128 + 0.115 * edge + 0.075 * texture + 0.105 * wave;
            coral = 0.21 - 0.163 * edge + 0.037 * texture;
            indigo = 0.12 * fade(0.13, 0, depth) * edge;
            const reflection = (0.184 - depth * 0.26) * (1.23 - 0.9 * depth + 1.15 * wave);
            if (abs(dx + 0.088 * wave + 0.054 * glint) < reflection) {
              coral = 0.79 + 0.17 * glint;
              blue = 0;
            }
          }
        } else if (y >= near) {
          blue = 0.41 + 0.088 * texture;
          coral = 0.025;
          indigo = 0.31;
        } else if (y >= middle) {
          blue = 0.28 + 0.115 * texture + 0.08 * fade(0.08, 0, y - middle);
          coral = 0.066;
          indigo = 0.147;
        } else if (y >= far) {
          blue = 0.206 + 0.089 * texture + 0.067 * edge + 0.08 * fade(0.04, 0, y - far);
          coral = 0.109;
          indigo = 0.024;
        } else {
          const mist = noise(x - 0.025 * t, y * 5 + 1.4) + 0.25 * noise(x * 4 - 0.05 * t, y * 18)
            + 0.13 * texture;
          const a = y - sky - 0.078 * mist;
          const cloud = wash(a / 0.122) * (0.55 + 0.38 * mist)
            + 0.4 * wash((a - 0.09) / 0.023) + 0.13 * wash((a - 0.15) / 0.012);
          if (dx * dx + (y - sunY) ** 2 < 0.202 ** 2) {
            coral = 1 - 0.22 * fade(0.38, 0.59, y) - 0.32 * fade(0.19, 0.65, mist) * fade(0.37, 0.47, y);
          } else {
            blue = (0.23 - 0.45 * y + 0.33 * cloud + 0.054 * texture + 0.139 * mist) * (0.23 + 0.85 * edge);
            coral = (0.058 + 0.18 * cloud + 0.29 * y + 0.059 * texture - 0.078 * mist) * (1.26 - 1.09 * edge)
              + 0.19 * wash(dx / 0.68) * wash((y - sea) / 0.17);
          }
        }

        const strength = fade(1, 0.6, y);
        const threshold = (bayer[(j & 3) * 4 + (i & 3)] - 7.5) / 16;
        const d = (threshold * 0.18 + grain * 0.028) * fade(0, 0.29, strength * (blue + coral + indigo));
        blue = clamp(blue * strength + (blue > 0 ? d : 0));
        coral = clamp(coral * strength + (coral > 0 ? d / 3 : 0));
        indigo *= strength;
        const alpha = blue + coral + indigo;
        const k = 4 * (j * width + i);
        if (!alpha) {
          data[k + 3] = 0;
          continue;
        }
        data[k] = (75 * blue + 255 * coral + 33 * indigo) / alpha;
        data[k + 1] = (110 * blue + 94 * coral + 37 * indigo) / alpha;
        data[k + 2] = (245 * blue + 75 * coral + 116 * indigo) / alpha;
        data[k + 3] = 255 * alpha;
      }
    }
  }

  const scene = document.createElement("canvas");
  scene.className = "daybreak";
  scene.setAttribute("aria-hidden", "true");
  const ctx = scene.getContext("2d");
  if (!ctx) return;

  const motion = matchMedia("(prefers-reduced-motion: reduce)");
  let frame, timer, visible = false;
  const start = performance.now();
  function render() {
    clearTimeout(timer);
    if (!frame || !visible || document.hidden) return;
    paint(frame, motion.matches ? 0 : (performance.now() - start) / 1000);
    ctx.putImageData(frame, 0, 0);
    if (!motion.matches) timer = setTimeout(render, 100);
  }

  new ResizeObserver(() => {
    const { clientWidth: w, clientHeight: h } = scene;
    if (!w || !h) return;
    const pixel = Math.max(2, h / 80, w / 540);
    scene.width = Math.ceil(w / pixel);
    scene.height = Math.ceil(h / pixel);
    frame = ctx.createImageData(scene.width, scene.height);
    render();
  }).observe(scene);
  new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    render();
  }).observe(scene);
  motion.addEventListener("change", render);
  document.addEventListener("visibilitychange", render);

  // Mintlify can replace the page shell on navigation.
  function mount() {
    if (!scene.isConnected) {
      document.querySelector('[data-layout-item="layout"], #demo')?.prepend(scene);
    }
  }
  mount();
  if (!document.getElementById("demo")) {
    new MutationObserver(mount).observe(document.body, { childList: true, subtree: true });
  }
})();
