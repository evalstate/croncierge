// The live picture on the welcome page. News arrives from outside, the bell rings, and the
// agents that follow that kind of news wake up and start talking to each other.
(() => {
  const SHEET = "/images/agents.webp";
  // Where each painted piece is in the sheet: x, y, width, height.
  const PIECES = {
    "asleep0": [0, 0, 115, 139],
    "asleep1": [117, 0, 115, 139],
    "asleep2": [234, 0, 115, 139],
    "asleep3": [351, 0, 115, 139],
    "awake0": [468, 0, 115, 139],
    "awake1": [585, 0, 115, 139],
    "awake2": [702, 0, 115, 139],
    "awake3": [0, 141, 115, 139],
    "bell": [117, 141, 212, 186],
    "new release": [331, 141, 232, 60],
    "build failed": [565, 141, 250, 60],
    "new issue": [0, 329, 197, 60],
    "it’s 9:00": [199, 329, 197, 60],
    "review?": [398, 329, 162, 60],
    "on it": [562, 329, 127, 60],
    "fixed!": [691, 329, 144, 60],
    "2 bugs": [0, 391, 144, 60],
  };
  // Each color stands for one kind of news, and an agent follows the kind in its own color.
  const INKS = [[92, 173, 250], [255, 150, 98], [84, 204, 186], [170, 150, 244]];
  const SKY = [[255, 190, 70], [255, 146, 92], [242, 140, 180], [120, 190, 250]];
  const BAYER = [0, 8, 2, 10, 12, 4, 14, 6, 3, 11, 1, 9, 15, 7, 13, 5].map((v) => (v + 0.5) / 16);
  const NEWS = [
    { at: 0.8, text: "new release", ink: 0, from: -0.36 },
    { at: 4.2, text: "new issue", ink: 2, from: 0.37 },
    { at: 7, text: "it’s 9:00", ink: 3, from: -0.27 },
    { at: 9, text: "build failed", ink: 1, from: 0.27 },
    { at: 11, text: "new issue", ink: 2, from: -0.38 },
    { at: 12.2, text: "new release", ink: 0, from: 0.36 },
    { at: 13.4, text: "it’s 9:00", ink: 3, from: -0.24 },
  ];
  const TALK = ["review?", "on it", "2 bugs", "fixed!"];
  const ROUND = 23, REST = 16.5, FALL = 1.5, SPEED = 300;

  const clamp = (x) => Math.min(1, Math.max(0, x));
  const ease = (x) => ((x = clamp(x)), x * x * (3 - 2 * x));
  // The same crowd on every visit.
  const dice = (seed) => () => ((seed = (seed * 16807) % 2147483647) - 1) / 2147483646;

  const canvas = document.createElement("canvas");
  canvas.className = "world-canvas";
  canvas.setAttribute("aria-hidden", "true");
  const g = canvas.getContext("2d");
  const field = document.createElement("canvas"), f = field.getContext("2d");
  const sheet = new Image();
  const motion = matchMedia("(prefers-reduced-motion: reduce)");

  let W = 0, H = 0, bell, agents = [], cells, pixels, cell = 4;
  let clock = 0, before = 0, frame, seen = false, night = false;
  let rings = [], sparks = [], cards = [], words = [], struck = -9, dawn = 0, random = dice(7);
  let queue = [...NEWS], chat = 0;

  const horizon = (x) => bell.y + ((x - W / 2) / W) ** 2 * H * 0.24;
  // Rings lie flat on the ground and stand up in the sky.
  const reach = (x, y) => Math.hypot(x - bell.x, (y - bell.y) / (y > bell.y ? 0.42 : 0.86));

  function layout() {
    const w = canvas.clientWidth, h = canvas.clientHeight;
    if (!w || !h) return;
    const scale = Math.min(3, Math.max(1, devicePixelRatio || 1));
    canvas.width = w * scale;
    canvas.height = h * scale;
    W = w;
    H = h;
    const narrow = W < 520;
    bell = { x: W / 2, y: H * 0.52, size: narrow ? 62 : 92 };
    cell = narrow ? 3 : 4;
    const pick = dice(11), sizes = narrow ? [19, 25, 32] : [25, 31, 39, 49];
    agents = [];
    sizes.forEach((size, row) => {
      const step = size * (narrow ? 1.5 : 1.62), count = Math.floor((W - size) / step);
      for (let i = 0; i < count; i++) {
        const x = W / 2 + (i - (count - 1) / 2 + (pick() - 0.5) * 0.3) * step;
        const y = horizon(x) + H * (narrow ? [0.05, 0.18, 0.34][row] : [0.03, 0.12, 0.235, 0.365][row]) + (pick() - 0.5) * 6;
        if (y < bell.y + size * 1.5 + 4 && Math.abs(x - bell.x) < bell.size * 0.62 + size * 0.6) continue;
        agents.push({ x, y, size, ink: Math.floor(pick() * 4), far: reach(x, y), awake: 0, on: false, hop: 9, nap: REST + pick() * 4.5, beat: pick() * 6 });
      }
    });
    const cols = Math.ceil(W / cell), rows = Math.ceil(H / cell);
    field.width = cols;
    field.height = rows;
    pixels = f.createImageData(cols, rows);
    cells = [];
    for (let j = 0; j < rows; j++) {
      for (let i = 0; i < cols; i++) {
        const x = (i + 0.5) * cell, y = (j + 0.5) * cell, up = (horizon(x) - y) / H, side = Math.exp(-(((x - W / 2) / (W * 0.36)) ** 2));
        // Fade out before the edges of the picture.
        const edge = ease(Math.min(x, W - x) / (W * 0.1)) * ease(Math.min(y, H - y) / (H * 0.12));
        cells.push({ up, side, edge, far: reach(x, y), t: BAYER[(j % 4) * 4 + (i % 4)] });
      }
    }
  }

  function ring(ink, everyone) {
    struck = clock;
    rings.push({ at: clock, ink, everyone });
    if (rings.length > 7) rings.shift();
  }
  // A message travels to the bell, and the bell passes it on.
  function send(from) {
    sparks.push({ at: clock, from, to: bell, ink: from.ink, last: 0.75 });
  }
  function pass(ink, from) {
    const others = agents.filter((a) => a !== from && a.on);
    for (let i = 0; i < Math.min(3, others.length); i++) {
      sparks.push({ at: clock, from: bell, to: others[Math.floor(random() * others.length)], ink, last: 0.7 });
    }
  }
  const spot = (o) => (o === bell ? [bell.x, bell.y - bell.size * 0.45] : [o.x, o.y - o.size * 0.6]);
  function along(s, k) {
    const [ax, ay] = spot(s.from), [bx, by] = spot(s.to);
    return [ax + (bx - ax) * k, ay + (by - ay) * k - Math.sin(Math.PI * k) * (18 + Math.abs(bx - ax) * 0.16)];
  }

  function step(dt) {
    clock += dt;
    if (clock > ROUND) {
      clock -= ROUND;
      rings = [];
      sparks = [];
      cards = [];
      words = [];
      struck -= ROUND;
      queue = [...NEWS];
      for (const a of agents) a.on = false;
    }
    while (queue.length && queue[0].at <= clock) cards.push(queue.shift());
    cards = cards.filter((c) => {
      if (clock < c.at + FALL) return true;
      ring(c.ink);
      return false;
    });
    for (const r of rings) {
      const now = (clock - r.at) * SPEED, was = now - dt * SPEED;
      for (const a of agents) {
        if (a.on || a.far > now || a.far <= was - 1 || !(r.everyone || a.ink === r.ink) || clock > REST) continue;
        a.on = true;
        a.hop = 0;
        if (random() < 0.5) a.speak = clock + 0.3 + random() * 1.4;
      }
    }
    rings = rings.filter((r) => clock - r.at < 3.2);
    const up = agents.filter((a) => a.on), share = agents.length ? up.length / agents.length : 0;
    // The more agents are up, the more they talk.
    chat += dt * (clock < REST - 1 ? share * 13 : 0);
    while (chat > 1 && up.length) {
      chat--;
      send(up[Math.floor(random() * up.length)]);
    }
    for (const a of agents) {
      if (a.speak && a.speak < clock) {
        a.speak = 0;
        if (a.on) send(a);
        if (a.on && a.size > 30 && words.length < 3 && words.every((w) => Math.abs(w.who.x - a.x) > 130)) words.push({ who: a, at: clock, text: TALK[Math.floor(random() * 4)] });
      }
      if (a.on && clock > a.nap) a.on = false;
      a.awake += (Number(a.on) - a.awake) * Math.min(1, dt * 9);
      a.hop += dt;
    }
    words = words.filter((w) => clock - w.at < 1.9);
    if (clock < REST - 2 && share > 0.4 && words.length < 2 && random() < dt * 1.6) up[Math.floor(random() * up.length)].speak = clock;
    sparks = sparks.filter((s) => {
      if (clock - s.at < s.last) return true;
      if (s.to === bell) {
        pass(s.ink, s.from);
        if (clock - struck > 0.45) ring(s.ink);
      } else if (s.to.on) s.to.hop = Math.min(s.to.hop, 0.25);
      return false;
    });
    dawn += (0.16 + share * 0.84 - dawn) * Math.min(1, dt * 1.3);
  }

  function sprite(name, x, y, width, alpha = 1, turn = 0) {
    const [sx, sy, sw, sh] = PIECES[name], height = (width * sh) / sw;
    g.globalAlpha = alpha;
    g.save();
    g.translate(x, y);
    if (turn) g.rotate(turn);
    g.drawImage(sheet, sx, sy, sw, sh, -width / 2, -height, width, height);
    g.restore();
  }

  function paint() {
    const scale = canvas.width / W, data = pixels.data, wide = cell * 1.9;
    const waves = rings.map((r) => ({ d: (clock - r.at) * SPEED, ink: INKS[r.ink], amp: 1.15 * Math.exp(-(clock - r.at) * 1.1) }));
    for (let i = 0; i < cells.length; i++) {
      const c = cells[i];
      let best = 0, ink = SKY[0];
      const tall = 0.05 + 0.34 * dawn * (0.3 + 0.7 * c.side);
      if (c.up > 0) {
        best = Math.exp((-c.up / tall) * 1.7) * (0.25 + 0.75 * c.side) * (0.35 + 0.75 * dawn);
        const n = clamp((c.up / tall) * 0.62) * 3;
        ink = SKY[Math.min(3, Math.floor(n) + (n % 1 > c.t ? 1 : 0))];
      } else if (c.up > -0.012) best = 0.4 + 0.6 * c.side;
      for (const w of waves) {
        // Three thin circles, like the ones around the bells in the header.
        let v = 0;
        for (let k = 0; k < 3; k++) v = Math.max(v, w.amp * (1 - 0.25 * k) * Math.exp(-(((c.far - w.d + k * 17) / wide) ** 2)));
        if (w.d - 34 < 0 && c.far < 4) v = 0;
        if (v > best) ((best = v), (ink = w.ink));
      }
      best *= c.edge;
      const p = i * 4;
      data[p] = ink[0];
      data[p + 1] = ink[1];
      data[p + 2] = ink[2];
      data[p + 3] = best > c.t * 0.92 ? (night ? 90 + 140 * clamp(best) : 120 + 135 * clamp(best)) : 0;
    }
    f.putImageData(pixels, 0, 0);
    // Sparks are drawn in the same cells.
    for (const s of sparks) {
      const k = (clock - s.at) / s.last;
      for (let i = 0; i < 9; i++) {
        const q = k - i * 0.035;
        if (q < 0) break;
        const [x, y] = along(s, ease(q));
        f.fillStyle = `rgba(${INKS[s.ink]}, ${1 - i / 9})`;
        f.fillRect(Math.floor(x / cell), Math.floor(y / cell), 1, 1);
      }
    }
    g.setTransform(scale, 0, 0, scale, 0, 0);
    g.clearRect(0, 0, W, H);
    g.globalAlpha = 1;
    g.imageSmoothingEnabled = false;
    g.drawImage(field, 0, 0, field.width * cell, field.height * cell);
    // Leave a hairline between the cells.
    g.globalCompositeOperation = "destination-out";
    g.fillStyle = "#000";
    g.beginPath();
    for (let x = 0; x < W; x += cell) g.rect(x, 0, cell * 0.16, H);
    for (let y = 0; y < H; y += cell) g.rect(0, y, W, cell * 0.16);
    g.fill();
    g.globalCompositeOperation = "source-over";
    g.imageSmoothingEnabled = true;
    g.imageSmoothingQuality = "high";

    const shake = clock - struck, swing = shake < 1 ? Math.sin(shake * 34) * 0.05 * Math.exp(-shake * 5) : 0;
    sprite("bell", bell.x, bell.y + bell.size * 0.12, bell.size, 1, swing);
    for (const a of agents) {
      const jump = Math.abs(Math.sin(a.hop * 7.5)) * Math.exp(-a.hop * 2.6) * a.size * 0.5;
      const busy = a.awake * Math.sin(clock * 5 + a.beat) * a.size * 0.02;
      sprite(`${a.awake > 0.5 ? "awake" : "asleep"}${a.ink}`, a.x, a.y + a.size * 0.6 - jump + busy, a.size, 0.62 + 0.38 * a.awake);
      if (a.awake < 0.3 && a.size > 30) {
        const k = (clock * 0.45 + a.beat) % 1;
        g.globalAlpha = Math.sin(Math.PI * k) * 0.75 * (1 - a.awake * 3);
        g.fillStyle = night ? "#a1a1aa" : "#63636b";
        g.font = `600 ${8 + 5 * k}px ui-monospace, Menlo, monospace`;
        g.fillText("z", a.x + a.size * (0.42 + 0.2 * k), a.y - a.size * (0.45 + 0.45 * k));
      }
    }
    for (const w of words) {
      const age = clock - w.at, size = ease(age / 0.2) * (1 - ease((age - 1.65) / 0.25)), width = PIECES[w.text][2] * 0.43;
      if (size > 0.02) sprite(w.text, w.who.x, w.who.y - w.who.size * 0.72 - 4 * ease(age / 0.3), width * size, 1);
    }
    for (const c of cards) {
      const k = clamp((clock - c.at) / FALL), q = ease((k - 0.42) / 0.58), full = PIECES[c.text][2] * (W < 520 ? 0.46 : 0.62);
      const x0 = Math.min(W - full / 2 - 4, Math.max(full / 2 + 4, bell.x + c.from * W)), y0 = H * 0.2;
      const x = x0 + (bell.x - x0) * q, y = y0 + (bell.y - bell.size * 0.4 - y0) * q * q;
      const size = ease(k / 0.16) * (1 - 0.72 * q);
      if (size > 0.02) sprite(c.text, x, y, full * size, 1 - ease((q - 0.85) / 0.15), (c.from < 0 ? -0.05 : 0.05) * (1 - q));
    }
    g.globalAlpha = 1;
  }

  function still() {
    // For people who prefer less motion, one moment from the middle of the day.
    clock = 0;
    queue = [...NEWS];
    rings = [];
    random = dice(7);
    for (let i = 0; i < 640; i++) step(1 / 60);
    paint();
  }
  function render(now) {
    cancelAnimationFrame(frame);
    if (!W || !sheet.complete || !sheet.naturalWidth) return;
    night = document.documentElement.classList.contains("dark");
    if (motion.matches) return still();
    if (!seen || document.hidden) return;
    if (typeof now === "number") {
      step(Math.min(0.05, Math.max(0, (now - before) / 1000)));
      before = now;
      paint();
    }
    frame = requestAnimationFrame(render);
  }

  new ResizeObserver(() => {
    layout();
    render();
  }).observe(canvas);
  new IntersectionObserver(([entry]) => {
    seen = entry.isIntersecting;
    render();
  }).observe(canvas);
  motion.addEventListener("change", render);
  document.addEventListener("visibilitychange", render);
  new MutationObserver(render).observe(document.documentElement, { attributes: true, attributeFilter: ["class"] });
  sheet.onload = render;
  // A click rings the bell for everyone.
  canvas.addEventListener("click", () => ring(Math.floor(random() * 4), true));

  // Mintlify can replace the page on navigation.
  function mount() {
    const home = document.querySelector(".world");
    if (!home || canvas.parentNode === home) return;
    if (!sheet.src) sheet.src = SHEET;
    home.append(canvas);
  }
  mount();
  new MutationObserver(mount).observe(document.body, { childList: true, subtree: true });
})();
