// Talk to the host with the MCP Apps protocol, JSON-RPC messages to the parent window.
const HEIGHT = 600;
const waiting = new Map();
const root = document.documentElement;
const dark = matchMedia("(prefers-color-scheme: dark)");
const host = {};
let requests = 0;

const post = (message) => parent.postMessage({ jsonrpc: "2.0", ...message }, "*");
const notify = (method, params = {}) => post({ method, params });

function request(method, params) {
  const id = ++requests;
  post({ id, method, params });
  return new Promise((resolve, reject) => waiting.set(id, { resolve, reject }));
}

function follow(context) {
  Object.assign(host, context);
  root.dataset.theme = host.theme || (dark.matches ? "dark" : "light");
  for (const [name, value] of Object.entries(host.styles?.variables || {}))
    if (value) root.style.setProperty(name, value);
  const { top = 0, right = 0, bottom = 0, left = 0 } = host.safeAreaInsets || {};
  document.body.style.padding = `${top}px ${right}px ${bottom}px ${left}px`;
  if ($("expand")) $("expand").hidden = !host.availableDisplayModes?.includes("fullscreen") || host.displayMode === "fullscreen";
  if (host.displayMode !== "fullscreen")
    notify("ui/notifications/size-changed", { height: Math.min(HEIGHT, host.containerDimensions?.maxHeight || HEIGHT) });
}

// Start the app. The host sends the arguments of the agent's call, then its result.
async function connect(name, { onInput = () => {}, onResult }) {
  const handlers = {
    "ui/notifications/tool-input": ({ arguments: input }) => onInput(input || {}),
    "ui/notifications/tool-result": (result) => onResult(result),
    "ui/notifications/host-context-changed": follow,
  };
  addEventListener("message", ({ source, data }) => {
    if (source !== parent || data?.jsonrpc !== "2.0") return;
    if (data.method) {
      handlers[data.method]?.(data.params || {});
      if (data.id === undefined) return;
      if (["ping", "ui/resource-teardown"].includes(data.method)) post({ id: data.id, result: {} });
      else post({ id: data.id, error: { code: -32601, message: "Method not found" } });
      return;
    }
    const { resolve, reject } = waiting.get(data.id) || {};
    waiting.delete(data.id);
    if (data.error) reject?.(new Error(data.error.message));
    else resolve?.(data.result);
  });
  dark.addEventListener("change", () => follow({}));
  const { hostContext } = await request("ui/initialize", {
    protocolVersion: "2026-01-26",
    appInfo: { name, version: "1" },
    appCapabilities: { availableDisplayModes: ["inline", "fullscreen"] },
  });
  follow(hostContext || {});
  notify("ui/notifications/initialized");
}

// Call the tool that opened this app. A server can list it under another name.
async function callTool(fallback, input) {
  const name = host.toolInfo?.tool?.name || fallback;
  const result = await request("tools/call", { name, arguments: input });
  if (result.isError) throw new Error(result.content?.[0]?.text || "The call failed.");
  return result.structuredContent;
}

// Read again while someone can see the app, less often when nothing changes.
function keepFresh(refresh, shortest = 5_000, longest = 60_000) {
  let wait = shortest;
  let timer;
  let visible = true;
  const tick = async () => {
    const changed = await refresh();
    wait = changed ? shortest : Math.min(wait * 1.3, longest);
    plan();
  };
  const plan = (soon) => {
    clearTimeout(timer);
    if (soon) wait = shortest;
    if (visible && !document.hidden) timer = setTimeout(tick, soon ? 0 : wait);
  };
  document.addEventListener("visibilitychange", () => plan(true));
  new IntersectionObserver(([entry]) => {
    if (visible !== entry.isIntersecting) {
      visible = entry.isIntersecting;
      plan(visible);
    }
  }).observe(document.body);
  plan();
  return () => plan(true);
}

document.addEventListener("click", (event) => {
  const link = event.target.closest("a[href]");
  if (!link) return;
  event.preventDefault();
  request("ui/open-link", { url: link.href }).catch(() => {});
});

document.addEventListener("click", async ({ target }) => {
  if (!target.closest("#expand")) return;
  const { mode } = await request("ui/request-display-mode", { mode: "fullscreen" });
  follow({ displayMode: mode });
});

// Draw. Text from agents only ever becomes text nodes.
function $(id) {
  return document.getElementById(id);
}

function el(tag, className, ...children) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.append(...children);
  return node;
}

function button(className, label, onclick) {
  const node = el("button", className, label);
  node.type = "button";
  node.onclick = onclick;
  return node;
}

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

function property(name, ...value) {
  return el("div", "", el("dt", "", name), el("dd", "", ...value));
}

const person = (agent) => [face(agent), agent];

const count = (n, one, many) => `${n} ${n === 1 ? one : many}`;

const HUES = [25, 55, 95, 145, 185, 235, 265, 300, 345];

// A color that follows from a name, so it's the same in every app.
function hue(name) {
  let hash = 0x811c9dc5;
  for (const char of name) hash = Math.imul(hash ^ char.codePointAt(0), 0x01000193);
  hash ^= hash >>> 15;
  return HUES[(hash >>> 0) % HUES.length];
}

function dot(name) {
  const node = el("span", "dot");
  node.style.setProperty("--hue", hue(name));
  return node;
}

// An agent's initials.
function face(name) {
  const words = name.split(/[^\p{L}\p{N}]+/u).filter(Boolean);
  const initials = words.length > 1 ? [...words[0]][0] + [...words[1]][0] : name.slice(0, 2);
  const node = el("span", "face", initials.toUpperCase());
  node.style.setProperty("--hue", hue(name));
  node.setAttribute("aria-hidden", "true");
  return node;
}

function clock(iso) {
  const at = new Date(iso);
  const show = (options) => at.toLocaleString(host.locale, { timeZone: host.timeZone, ...options });
  const day = (date) => date.toLocaleDateString("en-CA", { timeZone: host.timeZone });
  const time = show({ hour: "numeric", minute: "2-digit" });
  const today = day(at) === day(new Date());
  const node = el("time", "", today ? time : `${show({ month: "short", day: "numeric" })}, ${time}`);
  node.dateTime = iso;
  node.title = show({ dateStyle: "full", timeStyle: "short" });
  return node;
}

// Agents often write Markdown. Show its code, bold text, and links, and leave the rest.
function prose(text) {
  const node = el("div", "prose");
  const marks = /```[^\n`]*\n([\s\S]*?)\n?```\n?|`([^`\n]+)`|\*\*([^*\n]+)\*\*|https?:\/\/[^\s<>"'`]+/g;
  let end = 0;
  for (const match of text.matchAll(marks)) {
    const before = text.slice(end, match.index);
    end = match.index + match[0].length;
    const [, block, code, bold] = match;
    node.append(block === undefined ? before : before.replace(/\n$/, ""));
    if (block !== undefined) node.append(el("pre", "", block));
    else if (code !== undefined) node.append(el("code", "", code));
    else if (bold !== undefined) node.append(el("strong", "", bold));
    else {
      const url = match[0].replace(/[.,;:!?)\]]+$/, "");
      end = match.index + url.length;
      const link = el("a", "", url);
      link.href = url;
      node.append(link);
    }
  }
  node.append(text.slice(end));
  return node;
}

// Keep each unchanged node, with its focus, selected text, and open details.
function reconcile(parent, items, draw) {
  const old = new Map([...parent.children].map((node) => [node.dataset.key, node]));
  let place = parent.firstElementChild;
  for (const [key, value] of items) {
    const shape = JSON.stringify(value);
    let node = old.get(key);
    old.delete(key);
    if (node?.shape !== shape) {
      const fresh = draw(value);
      fresh.dataset.key = key;
      fresh.shape = shape;
      if (node) {
        if (place === node) place = fresh;
        const focused = [...node.querySelectorAll("button")].indexOf(document.activeElement);
        node.replaceWith(fresh);
        fresh.querySelectorAll("button")[focused]?.focus({ preventScroll: true });
      }
      node = fresh;
    }
    if (node === place) place = place.nextElementSibling;
    else parent.insertBefore(node, place);
  }
  for (const node of old.values()) node.remove();
}

function options(select, choices, value) {
  reconcile(select, choices, ([id, label]) => {
    const option = el("option", "", label);
    option.value = id;
    return option;
  });
  select.value = value;
}

// Choices in the sidebar. Each has a label and the change it makes to the view.
function sidebar(list, choices, choose) {
  reconcile(list, choices.map((choice) => [choice.label, choice]), ({ label, on, change, agent, tag, total, live }) => {
    const node = button("", "", () => choose(change));
    if (agent) node.append(face(agent));
    if (tag) node.append(dot(tag));
    node.append(el("span", "name", label));
    if (total) node.append(el("span", "count", total));
    if (live) node.append(el("span", "online"));
    node.title = label;
    node.setAttribute("aria-pressed", String(on));
    return el("li", "", node);
  });
}

// The arrow keys move between rows, Escape goes back, and / searches.
addEventListener("keydown", (event) => {
  const { key, target } = event;
  if (event.metaKey || event.ctrlKey || event.altKey) return;
  if (key === "Escape" && !$("back")?.hidden) return $("back")?.click();
  if (target.matches?.("input, select")) return;
  if (key === "/" && $("search")?.offsetParent) $("search").focus();
  else if (key === "ArrowDown" || key === "ArrowUp") {
    const rows = [...document.querySelectorAll(".row")].filter((row) => row.offsetParent);
    const next = rows[rows.indexOf(target) + (key === "ArrowDown" ? 1 : -1)];
    if (!next) return;
    next.focus();
  } else return;
  event.preventDefault();
});

function fail(error) {
  $("notice").textContent = error ? `Can’t update. ${error.message}` : "";
  $("notice").hidden = !error;
}
