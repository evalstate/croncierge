const GROUPS = [
  ["Blocked", "blocked"],
  ["Ready", "ready"],
  ["In progress", "in_progress"],
  ["Done", "done"],
];
const FINISHED = 50; // The server sends this many finished tasks at most.
const view = { board: "", label: "", agent: "", text: "", task: "" };
const folded = new Set();
let shown = null; // Every task, each with its latest update.
let open = null; // The open task, with all its updates.
let seen = null; // Each task's last known status and holder, to mark what changes.
let columns = true; // Used when there is room.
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
function mark({ status, cancelled, blocker }, left) {
  const ring = ["circle", { cx: 8, cy: 8, r: 6.25 }];
  const disc = ["circle", { cx: 8, cy: 8, r: 7, class: "solid" }];
  if (cancelled) return svg("state", disc, ["path", { d: "m5.8 5.8 4.4 4.4m0-4.4-4.4 4.4", class: "mark" }]);
  if (status === "done") return svg("state done", disc, ["path", { d: "m5 8.2 2.1 2.1L11 6.2", class: "mark" }]);
  if (status === "blocked") return svg(blocker ? "state stuck" : "state", ring, ["path", { d: "M5.25 8h5.5" }]);
  if (status === "ready") return svg("state", ring);
  const angle = Math.min(Math.max(left, 0.02), 0.999) * 2 * Math.PI;
  const [x, y] = [8 + 4 * Math.sin(angle), 8 - 4 * Math.cos(angle)];
  const pie = `M8 8V4A4 4 0 ${angle > Math.PI ? 1 : 0} 1 ${x} ${y}Z`;
  return svg("state held", ring, ["path", { d: pie, class: "solid" }]);
}

function lease({ status, lease_until, lease_minutes }) {
  if (status !== "in_progress" || !lease_until) return null;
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

const icon = (task) => mark(task, lease(task)?.left ?? 1);
const agentOf = ({ holder, assignee }) => holder || assignee;

function show(change) {
  Object.assign(view, { task: "" }, change);
  $("list").scrollTop = $("list").place = 0;
  draw();
}

// The list

// The line under a title: why it's blocked, how it ended, or how it's going.
function summary({ status, blocker, blocked_by, result, updates }) {
  if (blocker) return blocker.text;
  const waiting = blocked_by.filter((each) => each.status !== "done");
  if (status === "blocked") return `Waiting for: ${waiting.map((each) => each.title).join(", ")}`;
  return result || updates.at(-1)?.text;
}

function tags(labels) {
  return el("span", "tags", ...labels.map((label) => el("span", "tag", dot(label), el("span", "", label))));
}

function row(task) {
  const { title, labels, blocker, finished_at, time, changed } = task;
  const text = el("span", "", el("span", "title", title));
  const under = summary(task);
  if (under) text.append(el("span", blocker ? "latest stuck" : "latest", under.replace(/[`*]/g, "")));
  const aside = el("span", "aside");
  if (time) aside.append(time.label);
  if (time?.soon) aside.classList.add("soon");
  if (finished_at) aside.append(clock(finished_at));
  const node = button("row", mark(task, time?.left ?? 1), () => enter(task.task_id));
  node.append(text, tags(labels), aside);
  const agent = agentOf(task);
  if (agent) {
    const picture = face(agent);
    picture.title = task.holder ? agent : `Assigned to ${agent}`;
    node.append(picture);
  }
  if (changed) node.classList.add("new");
  return node;
}

const sections = GROUPS.map(([name, status]) => {
  const total = el("span", "count");
  const chevron = svg("chevron", ["path", { d: "m4.5 6 3.5 3.5L11.5 6" }]);
  const heading = button("", name, () => {
    if (!folded.delete(status)) folded.add(status);
    draw();
  });
  heading.append(total, chevron);
  const list = el("div");
  const section = el("section", "", el("h2", "", heading), list);
  $("groups").append(section);
  return { status, total, list, section, heading };
});

// One task

async function enter(id) {
  view.task = id;
  // Show what the list knows right away, and the rest once the server answers.
  open = shown.tasks.find((task) => task.task_id === id) || null;
  $("task").replaceChildren();
  $("task").scrollTop = 0;
  draw();
  $("back").focus({ preventScroll: true });
  await read();
}

function leave() {
  const { task } = view;
  view.task = "";
  draw();
  $("list").scrollTop = $("list").place || 0;
  document.querySelector(`[data-key="${CSS.escape(task)}"].row`)?.focus({ preventScroll: true });
}

function links(name, tasks) {
  const list = tasks.map((task) => {
    const node = button("", icon(task), () => enter(task.task_id));
    node.append(el("span", "", task.title));
    return node;
  });
  return el("div", "links", el("h3", "", name), ...list);
}

function entry(agent, at, note, text) {
  const byline = el("div", "byline", el("strong", "", agent), ...note, clock(at));
  return el("div", "post", face(agent), el("div", "", byline, ...(text ? [prose(text)] : [])));
}

function property(name, ...value) {
  return el("div", "", el("dt", "", name), el("dd", "", ...value));
}

const person = (agent) => [face(agent), agent];

function page(task) {
  const { status, cancelled, holder, assignee, blocker, labels, time } = task;
  const name = cancelled ? "Cancelled" : GROUPS.find(([, each]) => each === status)[0];
  const properties = el("dl", "", property("Status", mark(task, time?.left ?? 1), name));
  if (assignee) properties.append(property("Assigned to", ...person(assignee)));
  if (holder && !cancelled) properties.append(property(status === "done" ? "Done by" : "Claimed by", ...person(holder)));
  if (time) properties.append(property("Lease", el("span", time.soon ? "soon" : "", time.label)));
  if (labels.length) properties.append(property("Labels", tags(labels)));
  properties.append(property("Board", task.board), property("Created by", ...person(task.created_by)));

  const body = el("div", "body");
  if (blocker) body.append(el("p", "blocker", mark(task), el("span", "", blocker.text)));
  if (task.description) body.append(prose(task.description));
  if (task.blocked_by.length) body.append(links(status === "done" ? "Waited for" : "Waits for", task.blocked_by));
  if (task.blocks.length) body.append(links("Blocks", task.blocks));

  const muted = (text) => [el("span", "muted", text)];
  const activity = [entry(task.created_by, task.created_at, muted("created this task"))];
  for (const { agent, text, at } of task.updates)
    activity.push(entry(agent, at, blocker?.at === at ? [el("span", "stuck", "is blocked")] : [], text));
  if (task.result)
    activity.push(entry((!cancelled && holder) || task.created_by, task.finished_at, muted(cancelled ? "cancelled this task" : "finished this task"), task.result));
  body.append(el("div", "activity", el("h3", "", "Activity"), ...activity));
  return el("div", "page", el("h2", "", task.title), properties, body);
}

// Everything

function matches(task) {
  const { board, label, agent, text } = view;
  const words = [task.title, task.description, task.result, task.blocker?.text, ...task.updates.map((u) => u.text)];
  return (
    (!board || task.board === board) &&
    (!label || task.labels.includes(label)) &&
    (!agent || agentOf(task) === agent) &&
    (!text || words.some((each) => each?.toLowerCase().includes(text.toLowerCase())))
  );
}

function drawChoices() {
  const { board, label, agent } = view;
  const left = shown.tasks.filter((task) => task.status !== "done");
  const unique = (names) => [...new Set(names)].sort((a, b) => a.localeCompare(b));
  const names = {
    board: shown.boards,
    label: unique(shown.tasks.flatMap((task) => task.labels)),
    agent: unique(shown.tasks.map(agentOf).filter(Boolean)),
  };
  const has = { board: (t, name) => t.board === name, label: (t, name) => t.labels.includes(name), agent: (t, name) => agentOf(t) === name };
  const choices = (kind) =>
    names[kind].map((name) => ({
      label: name,
      on: view[kind] === name,
      change: { [kind]: view[kind] === name ? "" : name },
      agent: kind === "agent" && name,
      tag: kind === "label" && name,
      total: left.filter((task) => has[kind](task, name)).length,
    }));
  const all = { label: "All tasks", on: !board && !label && !agent, change: { board: "", label: "", agent: "" }, total: left.length };
  sidebar($("all"), [all], show);
  sidebar($("boards"), choices("board"), show);
  sidebar($("labels"), choices("label"), show);
  sidebar($("agents"), choices("agent"), show);
  for (const kind of ["board", "label", "agent"]) {
    options($(kind), [["", ["", `All ${kind}s`]], ...names[kind].map((name) => [name, [name, name]])], view[kind]);
    $(kind).classList.toggle("none", !names[kind].length);
    $(`${kind}s`).previousElementSibling.hidden = !names[kind].length;
  }
}

function draw() {
  if (!shown) return;
  const { board, label, agent, text } = view;
  const reading = Boolean(view.task && open);
  document.querySelector("main").classList.toggle("reading", reading);
  for (const [id, on] of [["back", reading], ["task", reading], ["list", !reading]]) $(id).hidden = !on;
  $("title").textContent = reading ? open.board : [board, label, agent].filter(Boolean).join(", ") || "All tasks";
  $("columns").setAttribute("aria-pressed", String(columns));
  $("groups").classList.toggle("columns", columns);
  if (document.activeElement !== $("search")) $("search").value = text;
  drawChoices();
  if (reading) {
    const blocks = shown.tasks.filter((t) => t.status !== "done" && t.blocked_by.some((each) => each.task_id === open.task_id));
    reconcile($("task"), [[open.task_id, { ...open, blocks, time: lease(open) }]], page);
    return;
  }
  const found = shown.tasks.filter(matches);
  for (const { status, total, list, section, heading } of sections) {
    const tasks = found.filter((task) => task.status === status);
    // An agent that says it's stuck needs someone. A task that waits for another doesn't.
    tasks.sort((a, b) => Boolean(b.blocker) - Boolean(a.blocker));
    const most = status === "done" && shown.tasks.filter((task) => task.status === "done").length === FINISHED;
    total.textContent = most ? "Latest" : tasks.length;
    section.classList.toggle("none", !tasks.length);
    section.classList.toggle("folded", folded.has(status));
    heading.setAttribute("aria-expanded", String(!folded.has(status)));
    const changed = ({ task_id, holder }) => Boolean(seen) && seen.get(task_id) !== status + holder;
    reconcile(list, tasks.map((task) => [task.task_id, { ...task, time: lease(task), changed: changed(task) }]), row);
  }
  $("groups").hidden = !found.length;
  $("empty").hidden = found.length > 0;
  $("empty").textContent = shown.tasks.length ? "No tasks match." : "No tasks yet.";
}

function accept(result) {
  if (shown && !result.open) seen = new Map(shown.tasks.map((task) => [task.task_id, task.status + task.holder]));
  if (result.open) open = result.open;
  shown = result;
}

async function read() {
  const mine = ++reads;
  const before = JSON.stringify([shown, open]);
  try {
    // One call has every task, so choosing a board or a label is instant.
    const result = await callTool("show_tasks", view.task ? { task: view.task } : {});
    if (mine !== reads) return true; // Someone opened another task in the meantime.
    accept(result);
    fail(null);
    draw();
  } catch (error) {
    if (mine === reads) fail(error);
  }
  return JSON.stringify([shown, open]) !== before;
}

for (const kind of ["board", "label", "agent"]) $(kind).onchange = ({ target }) => show({ [kind]: target.value });
$("search").oninput = ({ target }) => show({ text: target.value.trim() });
$("back").onclick = leave;
$("columns").onclick = () => {
  columns = !columns;
  draw();
};
$("list").onscroll = ({ target }) => {
  if (!target.hidden) target.place = target.scrollTop;
};

await connect("croncierge-tasks", {
  onInput: ({ board = "", label = "", agent = "", task = "" }) => Object.assign(view, { board, label, agent, task }),
  onResult(result) {
    if (result.isError) return fail(new Error(result.content?.[0]?.text));
    accept(result.structuredContent);
    draw();
    // The agent may have asked for one board. Get the rest for the sidebar.
    keepFresh(read)();
    setInterval(draw, 15_000);
  },
});
