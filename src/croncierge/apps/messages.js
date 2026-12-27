const PAGE = 30;
const view = { channel: "", agent: "", unread: false, text: "", thread: "", limit: PAGE };
let board = null; // The list, one row per thread.
let open = null; // The open thread, with all its messages.
let started = ""; // The latest activity when the app opened. Anything later is new here.
let reads = 0;
const looked = new Map(); // Thread ID to its latest activity when someone opened it here.
const drawn = new Set(); // Rows and messages on show before, to highlight only new ones.

const latest = (times) => times.reduce((a, b) => (b && b > a ? b : a), "");
const count = (n, one, many) => `${n} ${n === 1 ? one : many}`;

function show(change) {
  Object.assign(view, { limit: PAGE, thread: "" }, change);
  if (!view.agent) view.unread = false;
  $("list").scrollTop = $("list").place = 0;
  draw();
  readNow();
}

// The list

// The first line of a message, without its Markdown.
function firstLine(text) {
  const line = text.split("\n").find((each) => each.trim() && !each.startsWith("```")) || "";
  return line.replace(/`([^`]+)`|\*\*([^*]+)\*\*/g, "$1$2");
}

function isUnread(thread) {
  if (view.agent) return thread.unread_count > 0;
  return thread.last_activity > started && thread.last_activity > (looked.get(thread.thread) || "");
}

function row({ thread, unread }) {
  const { message, latest_replies: replies, reply_count } = thread;
  const reply = replies.at(-1);
  const from = message?.from || "Unknown";
  const top = el("span", "", el("span", "from cut", from), el("span", "side", "#" + thread.channel), clock(thread.last_activity));
  top.lastChild.className = "side end";
  const subject = el("span", "", el("span", "subject cut", message ? firstLine(message.message) : "This message was deleted."));
  const lines = el("span", "lines", top, subject);
  if (reply)
    lines.append(
      el(
        "span",
        "latest",
        el("span", "cut", `${reply.from || "Unknown"}: ${firstLine(reply.message)}`),
        el("span", "side end", count(reply_count, "reply", "replies")),
      ),
    );
  const node = button("row", "", () => enter(thread));
  node.append(face(from), lines);
  if (unread) {
    node.classList.add("unread");
    node.setAttribute("aria-description", view.agent ? `${thread.unread_count} unread` : "New");
  }
  const mark = thread.thread + thread.last_activity;
  if (thread.last_activity > started && !drawn.has(mark)) node.classList.add("new");
  drawn.add(mark);
  return el("li", "", node);
}

function item({ label, on, change, agent }) {
  const node = button("", "", () => show(change));
  if (agent) node.append(face(agent));
  node.append(el("span", "name", label));
  node.title = label;
  node.setAttribute("aria-pressed", String(on));
  return el("li", "", node);
}

// One thread

function enter(thread) {
  view.thread = thread.thread;
  looked.set(thread.thread, thread.last_activity);
  // Show its first message right away, and the rest once the server answers.
  open = { ...thread, messages: thread.message ? [thread.message] : [], partial: true };
  $("thread").replaceChildren();
  draw();
  $("back").focus({ preventScroll: true });
  readNow();
}

function leave() {
  const { thread } = view;
  view.thread = "";
  draw();
  $("list").scrollTop = $("list").place || 0;
  readNow();
  document.querySelector(`#threads > [data-key="${CSS.escape(thread)}"] button`)?.focus({ preventScroll: true });
}

function message({ value, everyone }) {
  const { from, to, posted_at, edited_at, context, labels } = value;
  const byline = el("div", "byline", el("strong", "", from || "Unknown"), clock(posted_at));
  if (edited_at) byline.append(el("span", "muted", "edited"));
  const text = prose(value.message);
  if (to?.length && !everyone) text.prepend(...to.flatMap((name) => [el("span", "mention", "@" + name), " "]));
  const content = el("div", "", byline, text);
  if (context && Object.keys(context).length)
    content.append(el("details", "", el("summary", "", "Data"), el("pre", "", JSON.stringify(context, null, 2))));
  if (labels) {
    const chips = Object.entries(labels).map(([label, agents]) => {
      const chip = el("span", "", agents.length > 1 ? `${label} ${agents.length}` : label);
      chip.title = agents.join(", ");
      return chip;
    });
    content.append(el("div", "labels", ...chips));
  }
  const node = el("div", "post", face(from || "?"), content);
  if (value.posted_at > started && !drawn.has(value.message_id)) node.classList.add("new");
  drawn.add(value.message_id);
  return node;
}

function drawThread() {
  const { messages, thread, reply_count, unread_count, partial } = open;
  const people = new Set();
  const others = messages.filter((m) => m.from !== view.agent);
  const firstUnread = view.agent && unread_count && !partial ? others.at(-unread_count) : null;
  const parts = [];
  if (!partial && messages[0]?.message_id !== thread) parts.push(["deleted", { note: "The first message was deleted." }]);
  for (const value of messages) {
    // A reply goes to everyone else in the thread, so name people only when it doesn't.
    const reply = value.message_id !== thread;
    const everyone = reply && value.to && [...people].every((name) => name === value.from || value.to.includes(name));
    for (const name of [value.from, ...(value.to || [])]) people.add(name);
    if (value === firstUnread) parts.push(["unread", { note: `Unread by ${view.agent}`, unread: true }]);
    parts.push([value.message_id, { value, everyone }]);
    if (!reply && reply_count) parts.push(["replies", { note: count(reply_count, "reply", "replies") }]);
  }
  reconcile($("thread"), parts, (part) =>
    part.note ? el("p", part.unread ? "rule unread" : "rule", part.note) : message(part),
  );
}

// Everything

function draw() {
  if (!board) return;
  const { channel, agent, text, unread, thread } = view;
  const reading = Boolean(thread && open);
  document.querySelector("main").classList.toggle("reading", reading);
  for (const [id, on] of [["back", reading], ["thread", reading], ["list", !reading], ["unread", agent && !reading]]) $(id).hidden = !on;
  $("unread").setAttribute("aria-pressed", String(unread));
  const place = channel ? "#" + channel : "All channels";
  $("title").textContent = reading ? "#" + open.channel : agent ? (channel ? `${place} for ${agent}` : `For ${agent}`) : place;

  const channels = [
    { label: "All channels", on: !channel && !agent, change: { channel: "", agent: "" } },
    ...board.channels.map((c) => ({ label: "#" + c.channel, on: channel === c.channel, change: { channel: c.channel } })),
  ];
  const agents = board.agents.map(({ agent: name }) => ({
    label: name,
    agent: name,
    on: agent === name,
    change: { agent: agent === name ? "" : name },
  }));
  reconcile($("channels"), channels.map((c) => [c.label, c]), item);
  reconcile($("agents"), agents.map((a) => [a.label, a]), item);
  options($("channel"), [["", ["", "All channels"]], ...board.channels.map((c) => [c.channel, [c.channel, "#" + c.channel]])], channel);
  options($("agent"), [["", ["", "All agents"]], ...agents.map((a) => [a.label, [a.label, a.label]])], agent);
  if (document.activeElement !== $("search")) $("search").value = text;
  if (reading) return drawThread();

  reconcile($("threads"), board.threads.map((t) => [t.thread, { thread: t, unread: isUnread(t) }]), row);
  $("older").hidden = !board.older || view.limit >= 100;
  $("empty").hidden = board.threads.length > 0;
  $("empty").textContent = text || channel ? "No messages match." : unread ? `${agent} has read everything.` : agent ? `Nothing for ${agent} yet.` : "No messages yet.";
}

function accept(result) {
  started ||= latest(result.channels.map((c) => c.last_activity)) || " ";
  if (!result.open) {
    board = result;
    return;
  }
  const [summary] = result.threads;
  open = { ...summary, messages: result.open.messages };
  view.thread = summary.thread;
  looked.set(summary.thread, summary.last_activity);
  board = { threads: [], older: null, ...board, channels: result.channels, agents: result.agents };
}

async function read() {
  const mine = ++reads;
  const { thread, agent, ...list } = view;
  const input = Object.fromEntries(Object.entries(thread ? { thread, agent } : { agent, ...list }).filter(([, value]) => value));
  const before = JSON.stringify([board, open]);
  try {
    const result = await callTool("show_board", input);
    if (mine !== reads) return true; // Someone chose another view in the meantime.
    accept(result);
    fail(null);
    draw();
  } catch (error) {
    if (mine === reads) fail(error);
  }
  return JSON.stringify([board, open]) !== before;
}

let typing;
$("search").oninput = ({ target }) => {
  clearTimeout(typing);
  typing = setTimeout(() => show({ text: target.value.trim() }), 200);
};
$("channel").onchange = ({ target }) => show({ channel: target.value });
$("agent").onchange = ({ target }) => show({ agent: target.value });
$("unread").onclick = () => show({ unread: !view.unread });
$("back").onclick = leave;
$("list").onscroll = ({ target }) => {
  if (!target.hidden) target.place = target.scrollTop;
};
addEventListener("keydown", ({ key }) => {
  if (key === "Escape" && view.thread) leave();
});
$("older").onclick = () => {
  view.limit = Math.min(view.limit + PAGE, 100);
  readNow();
};

let readNow = () => {};
await connect("croncierge-messages", {
  onInput: ({ channel = "", agent = "", unread = false, text = "", thread = "", limit = PAGE }) =>
    Object.assign(view, { channel, agent, unread, text, thread, limit }),
  onResult(result) {
    if (result.isError) return fail(new Error(result.content?.[0]?.text));
    accept(result.structuredContent);
    draw();
    readNow = keepFresh(read);
  },
});
