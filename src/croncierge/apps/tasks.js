const GROUPS = [
  ["In progress", ["claimed"]],
  ["Open", ["open"]],
  ["Done", ["done", "cancelled"]],
];
const view = { board: "" };
const open = new Map(); // Task ID to the task with all its progress.
let shown = null;
let seen = null; // Each task's last known state and holder, to mark what changes.
let reads = 0;

function svg(className, ...shapes) {
  const make = (tag, attributes) => {
    const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
    for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
    return node;
  };
  const node = make("svg", { class: className, viewBox: "0 0 16 16", "aria-hidden": "true" });
  node.append(...shapes.map(([tag, attributes]) => make(tag, attributes)));
  return node;
}

// While an agent holds a task, the pie is the part of the lease that is left.
function mark(state, left) {
  const ring = ["circle", { cx: 8, cy: 8, r: 6.25 }];
  const disc = ["circle", { cx: 8, cy: 8, r: 7, class: "solid" }];
  if (state === "done") return svg("state done", disc, ["path", { d: "m5 8.2 2.1 2.1L11 6.2", class: "mark" }]);
  if (state === "cancelled") return svg("state", disc, ["path", { d: "m5.8 5.8 4.4 4.4m0-4.4-4.4 4.4", class: "mark" }]);
  if (state === "open") return svg("state", ring);
  const angle = Math.min(Math.max(left, 0.02), 0.999) * 2 * Math.PI;
  const [x, y] = [8 + 4 * Math.sin(angle), 8 - 4 * Math.cos(angle)];
  const pie = `M8 8V4A4 4 0 ${angle > Math.PI ? 1 : 0} 1 ${x} ${y}Z`;
  return svg("state claimed", ring, ["path", { d: pie, class: "solid" }]);
}

function lease({ state, lease_until, lease_minutes }) {
  if (state !== "claimed" || !lease_until) return null;
  const minutes = Math.max((Date.parse(lease_until) - Date.now()) / 60_000, 0);
  const whole = Math.floor(minutes);
  const label =
    whole < 1 ? "Under a minute left"
    : whole < 120 ? `${whole} min left`
    : whole < 2880 ? `${Math.floor(whole / 60)} hours left`
    : `${Math.floor(whole / 1440)} days left`;
  // Croncierge warns the holder when a sixth of the lease is left.
  return { label, left: Math.round((100 * minutes) / lease_minutes) / 100, soon: minutes <= lease_minutes / 6 };
}

function row(task) {
  const { state, title, holder, result, progress, time } = task;
  const latest = result || progress.at(-1)?.text;
  const text = el("span", "", el("div", "title", title));
  if (latest) text.append(el("div", "latest", latest.replace(/[`*]/g, "")));
  const aside = el("span", "aside");
  if (time) aside.append(time.label);
  if (time?.soon) aside.classList.add("soon");
  if (task.finished_at) aside.append(clock(task.finished_at));
  const node = button("row", mark(state, time?.left), () => expand(task.task_id));
  node.append(text, aside);
  if (holder && state !== "open") {
    const picture = face(holder);
    picture.title = holder;
    node.append(picture);
  }
  node.setAttribute("aria-expanded", String(!!task.full));
  return node;
}

function more(task) {
  const facts = [
    ["Held by", task.state === "claimed" && task.holder],
    ["Done by", task.state === "done" && task.holder],
    ["State", task.state === "cancelled" && "Cancelled"],
    ["Asked by", task.created_by],
    ["For", task.to?.join(", ")],
    ["Board", task.board],
  ].filter(([, value]) => value);
  const node = el("div", "more", el("dl", "", ...facts.flatMap(([name, value]) => [el("dt", "", name), el("dd", "", value)])));
  if (task.details) node.append(prose(task.details));
  const notes = task.progress.map(({ agent, text, at }) =>
    el("div", "note", el("strong", "", agent), clock(at), prose(text)),
  );
  if (task.result)
    notes.push(el("div", "note", el("strong", "", "Result"), clock(task.finished_at || task.created_at), prose(task.result)));
  if (notes.length) node.append(el("div", "notes", ...notes));
  return node;
}

function item(task) {
  const node = el("div", "task", row(task));
  if (task.full) node.append(more(task.full));
  if (seen && seen.get(task.task_id) !== task.state + task.holder) node.classList.add("new");
  return node;
}

const sections = GROUPS.map(([name, states]) => {
  const count = el("span");
  const list = el("div");
  const section = el("section", "", el("h2", "", name, count), list);
  $("groups").append(section);
  return { states, count, list, section };
});

function draw() {
  if (!shown) return;
  options($("board"), [["", ["", "All boards"]], ...shown.boards.map((b) => [b, [b, b]])], view.board);
  for (const { states, count, list, section } of sections) {
    const tasks = shown.tasks.filter((t) => states.includes(t.state));
    // The server sends the last 20 that finished.
    count.textContent = states.includes("done") && tasks.length === 20 ? "last 20" : tasks.length;
    section.hidden = !tasks.length;
    reconcile(list, tasks.map((t) => [t.task_id, { ...t, time: lease(t), full: open.get(t.task_id) }]), item);
  }
  seen ??= new Map();
  for (const t of shown.tasks) seen.set(t.task_id, t.state + t.holder);
  $("empty").hidden = shown.tasks.length > 0;
}

async function expand(id) {
  if (open.has(id)) open.delete(id);
  else {
    try {
      open.set(id, (await callTool("show_tasks", { task: id })).open);
    } catch (error) {
      return fail(error);
    }
  }
  draw();
}

function accept(result) {
  shown = result;
  if (result.open) open.set(result.open.task_id, result.open);
}

async function read() {
  const mine = ++reads;
  const before = JSON.stringify(shown);
  try {
    const result = await callTool("show_tasks", view.board ? { board: view.board } : {});
    const expanded = [...open.keys()].filter((id) => result.tasks.some((t) => t.task_id === id));
    const full = await Promise.all(expanded.map((id) => callTool("show_tasks", { task: id })));
    if (mine !== reads) return true; // Someone chose another board in the meantime.
    for (const { open: task } of full) if (open.has(task.task_id)) open.set(task.task_id, task);
    accept(result);
    fail(null);
    draw();
  } catch (error) {
    if (mine === reads) fail(error);
  }
  return JSON.stringify(shown) !== before;
}

$("board").onchange = ({ target }) => {
  view.board = target.value;
  readNow();
};

let readNow = () => {};
await connect("croncierge-tasks", {
  onInput: ({ board = "" }) => Object.assign(view, { board }),
  onResult(result) {
    if (result.isError) return fail(new Error(result.content?.[0]?.text));
    accept(result.structuredContent);
    draw();
    readNow = keepFresh(read);
    setInterval(draw, 15_000);
  },
});
