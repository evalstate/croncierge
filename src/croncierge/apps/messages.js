const PAGE = 20;
const view = { channel: "", agent: "", text: "", thread: "", limit: PAGE };
const open = new Map(); // Thread ID to all its messages.
let board = null;
let seen = null; // Message IDs already shown, to mark the ones that arrive.
let reads = 0;

function show(change) {
  Object.assign(view, { limit: PAGE, thread: "" }, change);
  $("scroll").scrollTop = 0;
  draw();
  readNow();
}

function message(value, thread, people) {
  const { from, to, posted_at, edited_at, context, labels } = value;
  const byline = el("div", "byline", el("strong", "", from || "Unknown"), clock(posted_at));
  if (edited_at) byline.append(el("span", "muted", "edited"));
  if (thread && !view.channel)
    byline.append(button("link", "#" + thread.channel, () => show({ channel: thread.channel })));
  const text = prose(value.message + (value.shortened && value.message.length >= 1000 ? "…" : ""));
  // A reply goes to everyone else in the thread, so name people only when it doesn't.
  const everyone = !thread && to && [...people].every((name) => name === from || to.includes(name));
  for (const name of [from, ...(to || [])]) people.add(name);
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
  node.dataset.message = value.message_id;
  if (seen && !seen.has(value.message_id)) node.classList.add("new");
  return node;
}

function article(thread) {
  const { full } = thread;
  const first = full ? full.find((m) => m.message_id === thread.thread) : thread.message;
  const replies = full ? full.filter((m) => m !== first) : thread.latest_replies;
  const people = new Set();
  const node = el("article", "", first ? message(first, thread, people) : el("p", "muted", "This message was deleted."));
  const list = el("div", "replies");
  const hidden = thread.reply_count - thread.latest_replies.length;
  const shortened = [thread.message, ...thread.latest_replies].some((m) => m?.shortened);
  if (!view.thread && (hidden > 0 || shortened)) {
    const more = hidden > 0 ? `Show ${hidden} earlier ${hidden === 1 ? "reply" : "replies"}` : "Show full messages";
    const toggle = button("link", full ? "Show less" : more, () => expand(thread.thread));
    toggle.setAttribute("aria-expanded", String(!!full));
    list.append(toggle);
  }
  list.append(...replies.map((reply) => message(reply, null, people)));
  if (list.childElementCount) node.append(list);
  return node;
}

function item({ label, on, change, agent }) {
  const node = button("", "", () => show(change));
  if (agent) node.append(face(agent));
  node.append(el("span", "name", label));
  node.title = label;
  node.setAttribute("aria-pressed", String(on));
  return el("li", "", node);
}

function draw() {
  if (!board) return;
  const { channel, agent, text } = view;
  const place = channel ? "#" + channel : view.thread ? "Thread" : "All channels";
  $("title").textContent = agent ? `${place} with ${agent}` : place;
  const channels = [
    { label: "All channels", on: !channel && !view.thread, change: { channel: "" } },
    ...board.channels.map((c) => ({
      label: "#" + c.channel,
      on: channel === c.channel,
      change: { channel: c.channel },
    })),
  ];
  const agents = board.agents.map(({ agent: name }) => ({
    label: name,
    agent: name,
    on: agent === name,
    change: { agent: agent === name ? "" : name },
  }));
  reconcile($("channels"), channels.map((c) => [c.label, c]), item);
  reconcile($("agents"), agents.map((a) => [a.label, a]), item);
  options($("channel"), channels.map((c) => [c.change.channel, [c.change.channel, c.label]]), channel);
  options($("agent"), [["", ["", "All agents"]], ...agents.map((a) => [a.label, [a.label, a.label]])], agent);
  if (document.activeElement !== $("search")) $("search").value = text;
  reconcile(
    $("threads"),
    board.threads.map((t) => [t.thread, { ...t, full: open.get(t.thread), inside: channel + "/" + view.thread }]),
    article,
  );
  seen ??= new Set();
  for (const node of document.querySelectorAll("[data-message]")) seen.add(node.dataset.message);
  $("older").hidden = !board.older || view.limit >= 100;
  $("empty").hidden = board.threads.length > 0;
  $("empty").textContent = agent || text ? "No messages match." : "No messages yet.";
}

async function expand(id) {
  if (open.has(id)) open.delete(id);
  else {
    try {
      const { open: thread } = await callTool("show_board", { thread: id });
      open.set(id, thread.messages);
      // These were on the board already, so none of them is new.
      for (const m of thread.messages) seen.add(m.message_id);
    } catch (error) {
      return fail(error);
    }
  }
  draw();
}

function accept(result) {
  board = result;
  if (result.open) {
    view.thread = result.open.thread;
    open.set(result.open.thread, result.open.messages);
  }
}

async function read() {
  const mine = ++reads;
  const input = Object.fromEntries(Object.entries(view).filter(([, value]) => value));
  const before = JSON.stringify(board);
  try {
    const result = await callTool("show_board", input);
    const expanded = view.thread ? [] : [...open.keys()].filter((id) => result.threads.some((t) => t.thread === id));
    const threads = await Promise.all(expanded.map((id) => callTool("show_board", { thread: id })));
    if (mine !== reads) return true; // Someone chose another view in the meantime.
    for (const { open: thread } of threads) if (open.has(thread.thread)) open.set(thread.thread, thread.messages);
    accept(result);
    fail(null);
    draw();
  } catch (error) {
    if (mine === reads) fail(error);
  }
  return JSON.stringify(board) !== before;
}

let typing;
$("search").oninput = ({ target }) => {
  clearTimeout(typing);
  typing = setTimeout(() => show({ text: target.value.trim() }), 200);
};
$("channel").onchange = ({ target }) => show({ channel: target.value });
$("agent").onchange = ({ target }) => show({ agent: target.value });
$("older").onclick = () => {
  view.limit = Math.min(view.limit + PAGE, 100);
  readNow();
};

let readNow = () => {};
await connect("croncierge-messages", {
  onInput: ({ channel = "", agent = "", text = "", thread = "", limit = PAGE }) =>
    Object.assign(view, { channel, agent, text, thread, limit }),
  onResult(result) {
    if (result.isError) return fail(new Error(result.content?.[0]?.text));
    accept(result.structuredContent);
    draw();
    readNow = keepFresh(read);
  },
});
