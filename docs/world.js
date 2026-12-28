// The live picture on the welcome page. News arrives from outside, the bell rings, and the
// agents that follow that kind of news wake up. Then they message each other: each letter goes
// to the bell, and the bell sends it on to whoever it's for.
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
  const TALK = [["review?", "2 bugs", "fixed!"], ["review?", "on it"]];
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
  let rings = [], chats = [], cards = [], words = [], dawn = 0, random = dice(7);
  let queue = [...NEWS], ready = 0, live = 0, hush = 0, pace = 1, called = -9, lively = -9, swing = 0, spin = 0, popped = -9;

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
        agents.push({ x, y, size, ink: Math.floor(pick() * 4), far: reach(x, y), awake: 0, on: false, lean: 0, look: -9, chat: null, hop: 9, nap: REST + pick() * 4.5, beat: pick() * 6 });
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
    spin += everyone ? 2.4 : 1.7;
    rings.push({ at: live, ink, everyone });
    if (rings.length > 10) rings.shift();
  }
  // A click rings the bell for the whole crowd. Everybody stops to look up, and the rings
  // that are already out keep growing.
  function call() {
    if (live - called < 0.12) return;
    called = live;
    hush = 1.5;
    lively = clock + 3;
    ring(Math.floor(Math.random() * 4), true);
  }
  function wake(a) {
    kick(a);
    if (a.on) return;
    a.on = true;
    a.nap = REST + ((a.beat * 7) % 4.5);
  }
  const kick = (a) => {
    // Somebody who is still in the air finishes that jump first.
    if (a.hop > 1.1) a.hop = 0;
  };
  // Two or three agents talk, and Croncierge carries every letter.
  function talk(from) {
    // Most letters go to agents that are up. The others wake somebody.
    const free = agents.filter((a) => a !== from && !a.chat), up = free.filter((a) => a.on);
    const list = up.length && random() < 0.6 ? up : free;
    if (!list.length) return;
    const others = [list[Math.floor(random() * list.length)]];
    if (random() < 0.3) {
      const more = free.filter((a) => a !== others[0]);
      if (more.length) others.push(more[Math.floor(random() * more.length)]);
    }
    const c = { ink: from.ink, from, to: others, at: clock, turn: 0, turns: 3 + Math.floor(random() * 3), over: 0 };
    if (from.size > 30 && !chats.some((o) => o.lines)) c.lines = TALK[Math.floor(random() * TALK.length)];
    for (const a of [from, ...others]) a.chat = c;
    chats.push(c);
    speak(c);
  }
  function speak(c) {
    c.at = clock;
    c.landed = false;
    c.rung = false;
    // First the way to the bell, then the way to whoever it's for.
    c.out = 0.5 + Math.min(0.35, c.from.far / 1100);
    c.last = c.out + 0.65 + Math.min(0.4, Math.max(...c.to.map((a) => a.far)) / 1000);
    kick(c.from);
    const text = c.lines?.[c.turn];
    if (text) words.push({ who: c.from, at: clock, text });
  }
  function hear(c) {
    c.landed = true;
    for (const a of c.to) {
      wake(a);
      a.nap = Math.max(a.nap, clock + 2.5);
    }
  }
  const spot = (a) => [a.x, a.y - a.size * 0.95];
  const door = () => [bell.x, bell.y - bell.size * 0.42];
  function along([ax, ay], [bx, by], k) {
    const top = Math.min(ay, by) - 12 - Math.abs(bx - ax) * 0.16, q = 1 - k, my = 2 * top - (ay + by) / 2;
    return [ax + (bx - ax) * k, q * q * ay + 2 * q * k * my + k * k * by];
  }

  function step(time) {
    // The rings and the jumps run on `live`. Everything else runs on `clock`, which stops for a click.
    live += time;
    hush -= time;
    pace += (Number(hush <= 0) - pace) * Math.min(1, time * 12);
    const dt = time * pace;
    clock += dt;
    if (clock > ROUND) {
      // The next round starts under whatever is still going on.
      clock -= ROUND;
      for (const c of [...chats, ...cards, ...words]) c.at -= ROUND;
      for (const c of chats) c.over &&= c.over - ROUND;
      for (const a of agents) a.nap -= ROUND;
      popped -= ROUND;
      lively -= ROUND;
      queue = [...NEWS];
    }
    while (queue.length && queue[0].at <= clock) cards.push({ ...queue.shift() });
    cards = cards.filter((c) => {
      if (clock < c.at + FALL) return true;
      ring(c.ink);
      return false;
    });
    for (const r of rings) {
      const now = (live - r.at) * SPEED, was = now - time * SPEED;
      for (const a of agents) {
        if (a.far > now || a.far <= was - 1 || !(r.everyone || (a.ink === r.ink && !a.on && clock < REST))) continue;
        wake(a);
        if (!r.everyone) continue;
        a.nap = Math.max(a.nap, clock + 3 + a.beat * 0.4);
        a.look = live + 0.9;
      }
    }
    rings = rings.filter((r) => live - r.at < 3.2);
    const up = agents.filter((a) => a.on), share = agents.length ? up.length / agents.length : 0;
    // The more agents are up, the more conversations there are.
    ready += dt * (clock < Math.max(REST - 1.5, lively) ? 0.6 + share * 5 : 0);
    if (ready > 1) {
      ready = 0;
      const free = up.filter((a) => !a.chat && a.hop > 0.5 && live > a.look), most = Math.max(1, Math.round((W < 520 ? 3 : 6) * share + 0.8));
      if (free.length && chats.length < most) talk(free[Math.floor(random() * free.length)]);
    }
    for (const c of chats) {
      const age = clock - c.at;
      if (!c.landed && age > c.last) hear(c);
      if (!c.rung && age > c.out) ((c.rung = true), (spin += 0.5), (popped = clock));
      if (c.landed && !c.over && age > c.last + 0.95) {
        c.turn++;
        if (c.turn >= c.turns || clock > Math.max(REST + 0.5, lively + 1)) {
          c.over = clock;
          for (const a of [c.from, ...c.to]) a.chat = null;
        } else {
          // Somebody who got the message answers all the others.
          const i = Math.floor(random() * c.to.length), next = c.to[i];
          c.to = [c.from, ...c.to.filter((a) => a !== next)];
          c.from = next;
          speak(c);
        }
      }
    }
    chats = chats.filter((c) => !c.over || clock - c.over < 0.5);
    for (const a of agents) {
      if (a.on && clock > a.nap && !a.chat) a.on = false;
      // Lean towards whoever is on the other end.
      const c = a.chat, other = live < a.look ? bell : c && (c.from === a ? c.to[0] : c.from);
      a.lean += ((other ? Math.sign(other.x - a.x) * 0.11 : 0) - a.lean) * Math.min(1, time * 7);
      a.awake += (Number(a.on) - a.awake) * Math.min(1, time * 9);
      a.hop += time;
    }
    words = words.filter((w) => clock - w.at < 1.5);
    // The bell swings like a spring, so one ring can follow another.
    spin += (-swing * 1150 - spin * 9) * time;
    swing += spin * time;
    dawn += (0.16 + share * 0.84 - dawn) * Math.min(1, time * 1.3);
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
    const scale = canvas.width / W, data = pixels.data;
    const waves = rings.map((r) => ({ d: (live - r.at) * SPEED, ink: INKS[r.ink], amp: (r.everyone ? 2.2 : 1.15) * Math.exp(-(live - r.at) * 1.1), wide: cell * (r.everyone ? 3.4 : 1.9) }));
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
        for (let k = 0; k < 3; k++) v = Math.max(v, w.amp * (1 - 0.25 * k) * Math.exp(-(((c.far - w.d + k * 17) / w.wide) ** 2)));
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

    const pop = clock - popped < 0.4 ? Math.sin(((clock - popped) / 0.4) * Math.PI) * 0.035 : 0;
    sprite("bell", bell.x, bell.y + bell.size * 0.12, bell.size * (1 + pop), 1, swing);
    for (const a of agents) {
      const jump = Math.abs(Math.sin(a.hop * 7.5)) * Math.exp(-a.hop * 2.6) * a.size * 0.5;
      const busy = a.awake * Math.sin(clock * 5 + a.beat) * a.size * 0.02;
      sprite(`${a.awake > 0.5 ? "awake" : "asleep"}${a.ink}`, a.x, a.y + a.size * 0.6 - jump + busy, a.size, 0.62 + 0.38 * a.awake, a.lean);
      if (a.awake < 0.3 && a.size > 30) {
        const k = (clock * 0.45 + a.beat) % 1;
        g.globalAlpha = Math.sin(Math.PI * k) * 0.75 * (1 - a.awake * 3);
        g.fillStyle = night ? "#a1a1aa" : "#63636b";
        g.font = `600 ${8 + 5 * k}px ui-monospace, Menlo, monospace`;
        g.fillText("z", a.x + a.size * (0.42 + 0.2 * k), a.y - a.size * (0.45 + 0.45 * k));
      }
    }
    for (const c of chats) {
      const age = clock - c.at, rgb = INKS[c.ink], small = W < 520 ? 0.8 : 1, k = ease(age / c.out);
      if (age < c.out) {
        trail(spot(c.from), door(), k, rgb, 1);
        const [x, y] = along(spot(c.from), door(), k), size = ease(age / 0.15) * (1 - 0.5 * ease((k - 0.8) / 0.2));
        if (size > 0.02) envelope(x, y, small * size, rgb, Math.sin(age * 9) * 0.1);
        continue;
      }
      const q = ease((age - c.out) / (c.last - c.out)), after = age - c.last;
      for (const to of c.to) {
        if (after < 0.3) trail(door(), spot(to), q, rgb, 1 - ease(after / 0.3));
        const size = small * (0.45 + 0.55 * ease(q / 0.25)) * (1 - ease((after - 0.55) / 0.2));
        if (size < 0.02) continue;
        const [x, y] = along(door(), spot(to), q);
        if (after > 0) {
          // It chimes over the head of whoever it's for.
          g.strokeStyle = `rgb(${rgb})`;
          g.lineWidth = 2;
          for (const late of [0, 0.16]) {
            const t = (after - late) / 0.45;
            if (t < 0 || t > 1) continue;
            g.globalAlpha = 1 - t;
            g.beginPath();
            g.arc(x, y, (11 + 17 * t) * small, Math.PI * 1.08, Math.PI * 1.92);
            g.stroke();
          }
        }
        const bounce = after > 0 ? Math.abs(Math.sin(after * 9)) * Math.exp(-after * 4) * 7 * small : 0;
        envelope(x, y - bounce, size, rgb, after > 0 ? Math.sin(after * 30) * 0.2 * Math.exp(-after * 5) : Math.sin(age * 9) * 0.1);
      }
      // Whoever answers next is typing.
      if (after > 0.6 && !c.over && c.turn + 1 < c.turns) for (const a of c.to) if (!words.some((w) => w.who === a)) typing(a);
    }
    for (const w of words) {
      const age = clock - w.at, size = ease(age / 0.2) * (1 - ease((age - 1.25) / 0.25)), width = PIECES[w.text][2] * 0.43;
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

  // The way a letter has come, in the same cells as the sky.
  function trail(from, to, k, rgb, alpha) {
    const steps = Math.ceil(Math.hypot(to[0] - from[0], to[1] - from[1]) / (cell * 1.6)) + 4;
    g.fillStyle = `rgb(${rgb})`;
    for (let i = 1; i / steps < k; i++) {
      const [x, y] = along(from, to, i / steps);
      g.globalAlpha = alpha * 0.85 * Math.exp((i / steps - k) * 3.5);
      g.fillRect(Math.floor(x / cell) * cell + cell * 0.16, Math.floor(y / cell) * cell + cell * 0.16, cell * 0.84, cell * 0.84);
    }
  }
  // A white envelope, lightly shaded in the color of the conversation.
  function envelope(x, y, size, rgb, turn) {
    const w = 25, h = 17, tint = (k) => `rgb(${rgb.map((v) => Math.round(255 + (v - 255) * k))})`, ink = `rgb(${rgb.map((v) => Math.round(v * 0.62))})`;
    g.save();
    g.globalAlpha = 1;
    g.translate(x, y);
    g.rotate(turn);
    g.scale(size, size);
    g.lineJoin = g.lineCap = "round";
    g.beginPath();
    g.roundRect(-w / 2, -h / 2, w, h, 2.5);
    g.fillStyle = tint(0.36);
    g.fill();
    g.strokeStyle = ink;
    g.lineWidth = 1.5;
    g.stroke();
    // The flap is a little whiter than the body.
    g.beginPath();
    g.moveTo(-w / 2 + 1, -h / 2 + 1);
    g.lineTo(0, 2);
    g.lineTo(w / 2 - 1, -h / 2 + 1);
    g.fillStyle = "#fff";
    g.fill();
    g.stroke();
    g.restore();
  }
  function typing(a) {
    g.fillStyle = night ? "#f4f4f5" : "#3f3f46";
    for (let i = 0; i < 3; i++) {
      g.globalAlpha = 0.35 + 0.65 * Math.max(0, Math.sin(clock * 11 - i * 0.9));
      g.fillRect(a.x + (i - 1) * 5 - 1.5, a.y - a.size * 0.95, 3, 3);
    }
  }

  function still() {
    // For people who prefer less motion, one moment from the middle of the day.
    clock = 0;
    queue = [...NEWS];
    rings = [];
    chats = [];
    cards = [];
    words = [];
    called = lively = -9;
    live = hush = 0;
    pace = 1;
    random = dice(7);
    for (const a of agents) ((a.on = false), (a.chat = null), (a.look = -9), (a.nap = REST));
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
  canvas.addEventListener("click", call);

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
