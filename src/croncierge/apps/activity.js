const MOST = 2000; // Events kept here, also after the server drops them.
const PAGE = 100;
const view = { group: "", stream: "", agent: "", text: "", event: "", connections: false };
const events = new Map(); // Event ID to event. It only grows until it holds the most.
const bottom = new Map(); // Name or group, or "" for all, to where older events start.
const whole = new Map(); // Events someone opened, with their whole payload.
const drawn = new Set();
let shown = null; // The latest names, subscriptions, and clients.
let newest = null; // The time of the last event when the app opened. Anything later is new here.
let reads = 0;

const ICONS = {
  clock: ["path", { d: "M8 4.5V8l2.2 1.3M14 8A6 6 0 1 1 2 8a6 6 0 0 1 12 0" }],
  task: ["path", { d: "m5.4 8.2 1.8 1.8 3.4-3.6M14 8A6 6 0 1 1 2 8a6 6 0 0 1 12 0" }],
  release: ["path", { d: "M2.5 5 8 2l5.5 3v6L8 14l-5.5-3zM2.5 5 8 8l5.5-3M8 8v6" }],
  other: ["path", { d: "M8.8 1.8 3 9h4.4l-.6 5.2L13 7H8.4z" }],
};

// The groups in the sidebar, and what one name in each is called.
const ORDER = ["messages", "tasks", "clocks"];
const ONE = { messages: "Channel", tasks: "Board", clocks: "Clock", "decision-monitors": "Monitor", "agent-monitors": "Monitor", "code-monitors": "Monitor" };
// What a subscription to each one calls its list of names.
const NAMES = { messages: "channels", tasks: "boards", pings: "pings", clocks: "clocks", "decision-monitors": "monitors", "agent-monitors": "monitors", "code-monitors": "monitors" };
const MANY = 10; // A group with more names than this starts collapsed.
const folds = new Map(); // Group to whether it is collapsed.
// The small label beside a name. Others show their type as it is.
const KINDS = { github: "GitHub", installed: "Custom", json: "JSON", npm: "npm", pypi: "PyPI" };
const titleOf = (name) => name[0].toUpperCase() + name.slice(1).replace(/[-_]/g, " ");
const kindOf = (kind) => KINDS[kind] || titleOf(kind);
const label = (name, group) => (group === "messages" ? `#${name}` : name);

function grouped() {
  const names = [...new Set(shown.names.map(({ group }) => group))];
  // Plugins someone else built come after these, and outside sources come last.
  const place = (name) => (name.endsWith("-monitors") ? 9 : ORDER.indexOf(name) + 1 || 8);
  names.sort((a, b) => place(a) - place(b) || a.localeCompare(b));
  return names.map((name) => ({
    name,
    title: titleOf(name),
    streams: shown.names.filter(({ group }) => group === name),
  }));
}

// A group, or one name in it. Two groups can each use the same name.
const key = (group, stream = "") => (group || stream ? `${group}/${stream}` : "");
const where = () => key(view.group, view.stream);

// One plugin in the sidebar. Its name shows all of its events.
function section({ name, title }) {
  const choose = button("", "", () => show({ group: view.group === name && !view.stream ? "" : name, stream: "" }));
  choose.append(el("span", "name", title));
  const fold = button("fold", "", ({ currentTarget }) => {
    folds.set(name, currentTarget.getAttribute("aria-expanded") === "true");
    draw();
  });
  fold.setAttribute("aria-label", title);
  fold.append(svg("chevron", ["path", { d: "m4.5 6 3.5 3.5L11.5 6" }]));
  return el("section", "", el("div", "head", choose, fold), el("ul"));
}

function glyph({ type, payload }) {
  const kind = type.startsWith("clock.") ? "clock" : type.startsWith("task.") ? "task" : payload.version ? "release" : "other";
  return el("span", "glyph", svg("", ICONS[kind]));
}

function show(change) {
  Object.assign(view, { event: "", connections: false }, change);
  $("list").scrollTop = $("list").place = 0;
  draw();
  readNow();
}

// The list

const matches = ({ name: stream, group, type, agent, receipts, summary }) =>
  (!view.stream || stream === view.stream) &&
  (!view.group || group === view.group) &&
  (!view.agent || agent === view.agent || receipts.some((each) => each.agent === view.agent)) &&
  (!view.text || [stream, type, agent, summary].some((each) => each?.toLowerCase().includes(view.text.toLowerCase())));

function line(picture, name, notes, end, text, aside) {
  const top = el("span", "", el("span", "from cut", name), ...notes.map((note) => el("span", "side cut", note)), end);
  const under = el("span", "latest", el("span", "cut", text), el("span", "side end", aside));
  const node = button("row line", picture);
  node.append(el("span", "lines", top, under));
  return node;
}

function row(event) {
  const { event_id, time: at, agent, name: stream, group, type, summary, receipts, timestamp } = event;
  const from = label(stream, group);
  const time = clock(timestamp);
  time.className = "side end";
  const sent = receipts.length ? `Sent to ${receipts.length}` : "";
  const node = line(agent ? face(agent) : glyph(event), agent || from, agent ? [from, type] : [type], time, summary, sent);
  node.onclick = () => enter(event_id);
  if (at > newest && !drawn.has(event_id)) node.classList.add("new");
  drawn.add(event_id);
  return el("li", "", node);
}

// Connections

function selects({ event, arguments: input }) {
  const { agent, types, kinds, labels, threads, all, ...rest } = input;
  const names = rest[NAMES[event] || "names"];
  delete rest[NAMES[event] || "names"];
  const parts = [titleOf(event)];
  if (all) parts.push("every event");
  if (agent) parts.push(`sent to ${agent}`);
  if (names) parts.push((agent ? "plus " : "") + names.map((name) => label(name, event)).join(", "));
  for (const [name, list] of Object.entries({ types, kinds, labels }))
    if (list) parts.push(`${list.length === 1 ? name.slice(0, -1) : name} ${list.join(", ")}`);
  if (threads) parts.push(count(threads.length, "thread", "threads"));
  for (const [name, value] of Object.entries(rest)) parts.push(`${name} ${value}`);
  const text = parts.join(", ");
  return text[0].toUpperCase() + text.slice(1);
}

function subscriber(each) {
  const { agent, client, delivery, sent, last_seen, error } = each;
  const name = agent || client || "Unknown client";
  const state = error ? el("span", "side end failing", error)
    : delivery === "stream" ? el("span", "side end live", "Connected")
    : el("span", "side end", delivery === "poll" ? "Polls" : "Webhook");
  const aside = sent !== null ? `${count(sent, "event", "events")} sent` : last_seen ? clock(last_seen) : "";
  const node = line(face(name), name, agent && client ? [client] : [], state, selects(each), aside);
  if (agent) node.onclick = () => show({ agent, group: "", stream: "" });
  else node.disabled = true;
  return el("li", "", node);
}

function caller({ client, calls, last_tool, last_seen }) {
  const node = line(face(client), client, [], el("span", "side end", clock(last_seen)), `Last called ${last_tool}`, count(calls, "call", "calls"));
  node.disabled = true;
  return el("li", "", node);
}

const lists = [
  ["Subscriptions", "subscriptions", "id", subscriber],
  ["Clients that called a tool in the last hour", "clients", "client", caller],
].map(([title, from, key, draw]) => {
  const total = el("span", "count");
  const list = el("ul", "rows");
  const section = el("section", "", el("h2", "", title, total), list);
  $("clients").append(section);
  return { from, key, draw, total, list, section };
});

// One event

function enter(id) {
  view.event = id;
  $("event").scrollTop = 0;
  draw();
  $("back").focus({ preventScroll: true });
  // Long text was cut in the list. The server may have dropped the event since.
  if (events.get(id)?.shortened && !whole.has(id))
    callTool("show_activity", { event_id: id }).then(
      ({ events: [event] }) => {
        whole.set(id, event.payload);
        draw();
      },
      () => {},
    );
}

function leave() {
  const { event } = view;
  view.event = "";
  draw();
  $("list").scrollTop = $("list").place || 0;
  document.querySelector(`[data-key="${CSS.escape(event)}"] .row`)?.focus({ preventScroll: true });
}

function page(event) {
  const { agent, name: stream, group, type, source, timestamp, event_id, summary, payload, receipts, cut } = event;
  const body = el("div", "body");
  const sent = receipts.map(({ agent, client, delivery, at }) =>
    el("div", "receipt", face(agent || client || "?"), agent || client || "Unknown client", el("span", "muted", delivery === "poll" ? "polled" : "stream"), clock(at)),
  );
  const nobody = el("p", "muted", "No open subscription has received this since the server started.");
  body.append(
    el("section", "", el("h3", "", "Sent to"), ...(sent.length ? sent : [nobody])),
    el("section", "", el("h3", "", cut ? "Payload, shortened" : "Payload"), el("pre", "", JSON.stringify(payload, null, 2))),
  );
  const properties = el("dl");
  if (agent) properties.append(property("From", face(agent), agent));
  properties.append(property(ONE[group] || "Name", label(stream, group)), property("Type", type));
  if (source) properties.append(property("Copied from", source));
  properties.append(property("Time", clock(timestamp)), property("ID", el("span", "id", event_id)));
  return el("div", "page", el("h2", "", summary || type), properties, body);
}

// Everything

function draw() {
  if (!shown) return;
  const { group, stream, agent, text, connections } = view;
  const event = events.get(view.event);
  const reading = Boolean(event);
  document.querySelector("main").classList.toggle("reading", reading);
  for (const [id, on] of [["back", reading], ["event", reading], ["list", !reading], ["events", !connections], ["clients", connections], ["search", !connections && !reading]]) $(id).hidden = !on;
  $("title").textContent = reading ? label(event.name, event.group) : connections ? "Connections" : [stream ? label(stream, group) : group && titleOf(group), agent].filter(Boolean).join(", ") || "All events";
  $("connections").setAttribute("aria-pressed", String(connections));
  if (document.activeElement !== $("search")) $("search").value = text;

  const all = [...events.values()].sort((a, b) => b.time - a.time);
  const agents = [...new Set([...all.map((e) => e.agent), ...shown.subscriptions.map((s) => s.agent)].filter(Boolean))].sort();
  const listening = new Set(shown.subscriptions.filter((s) => s.delivery === "stream").map((s) => s.agent));
  sidebar(
    $("views"),
    [
      { label: "All events", on: !group && !stream && !agent && !connections, change: { group: "", stream: "", agent: "" } },
      { label: "Connections", on: connections, change: { connections: true, group: "", stream: "", agent: "" }, total: shown.subscriptions.length },
    ],
    show,
  );
  const groups = grouped();
  reconcile($("streams"), groups.map(({ name, title }) => [name, { name, title }]), section);
  groups.forEach(({ name, streams }, index) => {
    const [head, list] = $("streams").children[index].children;
    const folded = folds.get(name) ?? streams.length > MANY;
    head.firstChild.setAttribute("aria-pressed", String(group === name && !stream));
    head.lastChild.setAttribute("aria-expanded", String(!folded));
    list.hidden = folded;
    const choices = streams.map((each) => {
      const on = stream === each.name && group === name;
      return {
        label: label(each.name, name),
        on,
        change: on ? { group: "", stream: "" } : { group: name, stream: each.name },
        total: each.status !== "active" ? each.status : name.endsWith("-monitors") ? kindOf(each.kind) : "",
      };
    });
    sidebar(list, choices, show);
  });
  sidebar($("agents"), agents.map((name) => ({ label: name, agent: name, on: agent === name, change: { agent: agent === name ? "" : name }, live: listening.has(name) })), show);
  $("agents").previousElementSibling.hidden = !agents.length;
  const everything = [["", { name: "" }], ...groups.map((group) => [group.title, group])];
  reconcile($("stream"), everything, ({ name, title, streams }) => {
    if (!title) return new Option("All events", "");
    const node = el("optgroup", "", new Option(`All ${title.toLowerCase()}`, key(name)), ...streams.map((each) => new Option(label(each.name, name), key(name, each.name))));
    node.label = title;
    return node;
  });
  $("stream").value = where();
  options($("agent"), [["", ["", "All agents"]], ...agents.map((name) => [name, [name, name]])], agent);

  if (reading) {
    const payload = whole.get(event.event_id) || event.payload;
    reconcile($("event"), [[event.event_id, { ...event, payload, cut: event.shortened && !whole.has(event.event_id) }]], page);
    return;
  }
  if (connections) {
    for (const { from, key, draw: item, total, list, section } of lists) {
      total.textContent = shown[from].length;
      section.hidden = !shown[from].length;
      reconcile(list, shown[from].map((each) => [each[key], each]), item);
    }
  }
  const found = all.filter(matches);
  if (!connections) reconcile($("events"), found.map((each) => [each.event_id, each]), row);
  $("older").hidden = connections || !bottom.get(where());
  $("empty").hidden = connections ? shown.subscriptions.length + shown.clients.length > 0 : found.length > 0;
  $("empty").textContent = connections ? "Nobody is connected." : group || stream || agent || text ? "No events match." : "No events yet.";
}

function accept(result, from, back = false) {
  shown = result;
  for (const event of result.events) events.set(event.event_id, { ...event, time: Date.parse(event.timestamp) });
  newest ??= events.get(result.events[0]?.event_id)?.time ?? 0;
  if (!bottom.has(from) || back) bottom.set(from, result.older);
  if (events.size <= MOST) return;
  const oldest = [...events.values()].sort((a, b) => a.time - b.time).slice(0, events.size - MOST);
  for (const { event_id } of oldest) if (event_id !== view.event) events.delete(event_id);
}

async function read(more = {}) {
  const mine = ++reads;
  const { group, stream } = view;
  const from = where();
  const before = JSON.stringify(shown);
  try {
    const result = await callTool("show_activity", { limit: PAGE, ...(stream && { name: stream }), ...(group && { plugin: group }), ...more });
    if (mine !== reads) return true; // Someone chose something else in the meantime.
    accept(result, from, "before" in more);
    fail(null);
    draw();
  } catch (error) {
    if (mine === reads) fail(error);
  }
  return JSON.stringify(shown) !== before;
}

$("stream").onchange = ({ target }) => {
  const [group, ...stream] = target.value.split("/"); // A name can have slashes too.
  show({ group, stream: stream.join("/") });
};
$("agent").onchange = ({ target }) => show({ agent: target.value });
$("connections").onclick = () => show({ connections: !view.connections, group: "", stream: "", agent: "" });
$("search").oninput = ({ target }) => {
  view.text = target.value.trim();
  draw();
};
$("older").onclick = () => read({ before: bottom.get(where()) });
$("back").onclick = leave;
$("list").onscroll = ({ target }) => {
  if (!target.hidden) target.place = target.scrollTop;
};

let readNow = () => {};
await connect("croncierge-activity", {
  onInput: ({ plugin = "", name: stream = "", event_id = "" }) => Object.assign(view, { group: plugin, stream, event: event_id }),
  onResult(result) {
    if (result.isError) return fail(new Error(result.content?.[0]?.text));
    accept(result.structuredContent, where());
    if (view.event) whole.set(view.event, result.structuredContent.events[0]?.payload);
    draw();
    readNow = keepFresh(() => read(), 2_000, 15_000);
  },
});
