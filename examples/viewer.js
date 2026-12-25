const $ = (id) => document.getElementById(id);
const text = (id, value) => {
  $(id).textContent = value;
};
const time = (iso) => new Date(iso).toTimeString().slice(0, 8);
const duration = (seconds) => (seconds % 60 === 0 ? seconds / 60 + "m" : seconds + "s");
const feed = new EventSource("/trace");
let online = false;
let pending = false;
let detailed = false;
let records = [];
let state = { schedules: {}, interval: 5 };
let session = null;

function summary(row) {
  switch (row.stage) {
    case "ready":
      return "Croncierge and inbox ready";
    case "connected":
      return "Worker connected";
    case "listening":
      return "Subscribed to feed.event";
    case "created":
      return row.receipt.name + " created";
    case "observed": {
      const { feed, type, payload } = row.event.data;
      return feed + " · " + (payload.title || payload.version || type);
    }
    case "unwatched":
      return row.removed ? row.name + " removed" : "Stopped listening to " + row.name;
    case "account":
      return row.plan.name + " plan";
    case "caller":
      return row.request.name.endsWith("/ping") ? "Pings requested" : "Wake-up requested";
    case "exit":
      return "Caller exited";
    case "received":
      return row.kind === "ping" ? "Ping " + row.number + " received" : "Wake-up received";
    case "saved":
      return "Saved to inbox";
    case "inspected":
      return row.schedules.length === 1 ? "1 schedule" : row.schedules.length + " schedules";
    case "updated":
      return { pause: "Pings paused", resume: "Pings resumed", snooze: "Wake-up delayed 10s" }[
        row.action
      ];
    case "cancelled":
      return row.kind === "ping" ? "Pings stopped" : "Wake-up cancelled";
    case "next":
      return "Next ping";
    case "failed":
      return row.reason;
    case "ignored":
      return "Callback ignored";
  }
}

function detail(row) {
  if (row.tool) return row.tool;
  switch (row.stage) {
    case "ready":
      return "tools/list";
    case "connected":
      return "events/list";
    case "listening":
      return "feed.event · push";
    case "exit":
      return "create_feed · result";
    case "observed":
    case "received":
      return row.event.name;
    default:
      return summary(row);
  }
}

function renderRow(row) {
  const el = document.createElement("details");
  el.dataset.stage = row.stage;
  el.dataset.id = row.id;
  const line = document.createElement("summary");
  const title = document.createElement("span");
  title.textContent = detailed ? detail(row) : summary(row);
  const stamp = document.createElement("time");
  stamp.dateTime = stamp.title = row.at;
  stamp.textContent = time(row.at);
  const chevron = document.createElement("span");
  chevron.className = "chevron";
  const json = document.createElement("pre");
  json.textContent = JSON.stringify(row, null, 2);
  line.append(title, stamp, chevron);
  el.append(line, json);
  el.open = detailed;
  el.ontoggle = () => {
    if (!el.open || detailed) return;
    const list = $("log");
    const end = el.offsetTop + el.offsetHeight - list.clientHeight;
    if (end > list.scrollTop) list.scrollTop = Math.min(el.offsetTop, end);
  };
  return el;
}

const list = $("log");
let following = true;
list.onscroll = () => {
  following =
    list.scrollHeight - list.clientHeight - list.scrollTop < 24 ||
    (detailed && Math.abs(list.lastElementChild.offsetTop - list.scrollTop) < 12);
};

function followLatest() {
  if (following && list.lastElementChild)
    list.scrollTop = detailed ? list.lastElementChild.offsetTop : list.scrollHeight;
}
new ResizeObserver(followLatest).observe(list);

function log(reset = false) {
  if (reset) {
    following = true;
    list.replaceChildren();
  }
  const visible = detailed
    ? records
    : records.filter((r) => !["next", "account"].includes(r.stage));
  const ids = new Set(visible.map((row) => String(row.id)));
  // Keep each existing node, including its focus, text selection and open state.
  for (const row of Array.from(list.children)) if (!ids.has(row.dataset.id)) row.remove();
  const last = Number(list.lastElementChild?.dataset.id || 0);
  for (const row of visible) if (row.id > last) list.append(renderRow(row));
  followLatest();
}

function mode(value) {
  if (detailed === value) return;
  detailed = value;
  $("summary").setAttribute("aria-pressed", String(!detailed));
  $("details").setAttribute("aria-pressed", String(detailed));
  log(true);
}
$("summary").onclick = () => mode(false);
$("details").onclick = () => mode(true);

function clocks() {
  for (const [kind, item] of Object.entries(state.schedules)) {
    const delta = Date.parse(item.next_at) - Date.now();
    text(
      kind + "Time",
      item.status === "paused"
        ? "paused"
        : delta <= 0
          ? "…"
          : delta >= 60000
            ? time(item.next_at)
            : (delta / 1000).toFixed(1) + "s",
    );
  }
}

function controls() {
  const { wake, ping } = state.schedules;
  const disabled = !online || pending || state.disconnected;
  for (const node of document.querySelectorAll("form button, form select, #inspect, #refresh, #addFeed, #watches button"))
    node.disabled = disabled;
  $("wakeAction").hidden = !!wake;
  $("wakeStatus").hidden = !wake;
  $("ping").hidden = !!ping;
  $("pingStatus").hidden = !ping;
  text("pause", ping?.status === "paused" ? "Resume" : "Pause");
  text("delay", duration(Number($("seconds").value)));
  text("interval", duration(state.interval));
  clocks();
}
$("seconds").onchange = controls;
setInterval(clocks, 100);

function showReceipt() {
  const saved = records.findLast((row) => row.stage === "saved");
  if (!saved || $("proof").dataset.id === String(saved.id)) return;
  const received = records.findLast(
    (row) => row.stage === "received" && row.event.eventId === saved.event_id,
  );
  const note = received?.event.data.payload.note;
  text("memo", note || (saved.kind === "ping" ? "Ping receipt" : "Wake-up receipt"));
  $("memo").title = note || "";
  $("proof").dataset.id = saved.id;
  $("proof").hidden = false;
  text("copy", "Copy receipt path");
  $("copy").title = saved.path;
}

function showAgenda(row) {
  const entries = $("entries");
  entries.replaceChildren();
  if (!row.schedules.length) text("entries", "No schedules in this demo.");
  for (const item of row.schedules) {
    const p = document.createElement("p");
    const name = document.createElement("strong");
    const status = document.createElement("span");
    name.textContent = item.name.endsWith("/ping") ? "Ping" : "Wake-up call";
    const label = item.status === "paused" ? "Paused" : "Next at " + time(item.next_at);
    status.textContent =
      label +
      (item.name.endsWith("/ping") ? " · Every " + duration(state.interval) : "");
    p.append(name, status);
    entries.append(p);
  }
  text("topic", row.request.names.join(", "));
}

function update() {
  if (state.feeds) renderWatches();
  const live = online && !state.disconnected;
  $("connection").classList.toggle("live", live);
  text("connection", live ? new URL(records[0].scheduler.url).host : "Disconnected");
  controls();
}

// A callback that arrives while the page is open rings the largest bell.
function ring(snapshot) {
  const last = Math.max(...records.map((row) => row.id));
  if (snapshot.some((row) => row.stage === "received" && row.id > last))
    document.dispatchEvent(new Event("ring"));
}

feed.onmessage = (event) => {
  const snapshot = JSON.parse(event.data);
  state = snapshot.pop();
  const ready = snapshot[0];
  if (session === ready.at) ring(snapshot);
  else {
    $("seconds").replaceChildren();
    $("log").replaceChildren();
    $("proof").hidden = true;
    delete $("proof").dataset.id;
    session = ready.at;
    $("note").value = ready.note;
    const values = new Set([5, 8, 10, 15, 30, 60, 120, ready.seconds]);
    for (const value of [...values].sort((a, b) => a - b)) {
      $("seconds").add(new Option(duration(value), value, false, value === ready.seconds));
    }
    text("scheduler", ready.scheduler.url);
    text("inbox", ready.inbox.url);
  }
  records = snapshot;
  online = true;
  update();
  showReceipt();
  log();
};
feed.onerror = () => {
  online = false;
  update();
};

async function command(method, kind, action) {
  if (pending || !online) return;
  const body = kind === "inspect" ? {} : { kind };
  if (method === "POST" && kind !== "inspect") {
    body.note = $("note").value.trim();
    if (kind === "wake") body.seconds = Number($("seconds").value);
  } else if (method !== "POST") {
    body.schedule_id = state.schedules[kind].config.context.run_id;
    if (action) body.action = action;
  }
  text("notice", "");
  pending = true;
  controls();
  try {
    const response = await fetch(kind === "inspect" ? "/schedules" : "/call", {
      method,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (!response.ok) throw Error((await response.text()) || "Could not update the schedule.");
    if (kind === "inspect") showAgenda(await response.json());
  } catch (error) {
    $("agenda").close();
    text("notice", error.message);
  } finally {
    pending = false;
    controls();
  }
}

$("form").onsubmit = (event) => {
  event.preventDefault();
  if (!state.schedules.wake) command("POST", "wake");
};
$("ping").onclick = () => command("POST", "ping");
$("cancel").onclick = () => command("DELETE", "wake");
$("snooze").onclick = () => command("PATCH", "wake", "snooze");
$("pause").onclick = () =>
  command("PATCH", "ping", state.schedules.ping.status === "paused" ? "resume" : "pause");
$("stop").onclick = () => command("DELETE", "ping");
$("inspect").onclick = () => {
  text("entries", "Loading…");
  $("agenda").showModal();
  command("POST", "inspect");
};
$("refresh").onclick = () => command("POST", "inspect");
$("close").onclick = () => $("agenda").close();
$("copy").onclick = async () => {
  try {
    await navigator.clipboard.writeText($("copy").title);
    text("copy", "Copied");
  } catch {
    window.prompt("Inbox file", $("copy").title);
  }
};

const typeLabels = {
  pypi: "PyPI releases",
  github: "GitHub releases",
  npm: "npm releases",
  incidents: "Service incidents",
  earthquake: "Earthquakes",
  rain: "Rain forecast (US)",
};

function targetControl(target, field) {
  const label = document.createElement("label");
  const title = document.createElement("span");
  const titles = { min_magnitude: "Minimum magnitude", threshold: "Rain chance (%)" };
  title.textContent = titles[target] || field.title;
  title.id = "label-" + target;
  const input = document.createElement(field.enum ? "select" : "input");
  input.name = target;
  input.required = true;
  input.setAttribute("aria-describedby", "targetHint");
  input.setAttribute("aria-labelledby", title.id);
  if (field.enum) {
    for (const choice of field.enum) input.add(new Option(choice, choice));
    input.value = field.default ?? field.examples?.[0] ?? field.enum[0];
  } else if (field.type === "number" || field.type === "integer") {
    input.type = "number";
    input.min = field.minimum;
    input.max = field.maximum;
    input.step = field.multipleOf ?? (field.type === "integer" ? "1" : "any");
    input.value = field.default ?? "";
    input.placeholder = field.examples?.[0] ?? "";
  } else {
    input.autocomplete = "off";
    input.spellcheck = false;
    input.placeholder = field.examples?.[0] || "";
  }
  label.append(title, input);
  return label;
}

function configureTarget() {
  const type = $("feedType").value;
  const { targets, fields } = state.forms[type];
  const group = $("feedTargets");
  group.classList.toggle("coordinates", type === "rain");
  group.replaceChildren(...targets.map((key) => targetControl(key, fields[key])));
  const field = fields[targets[0]];
  let hint = field.description;
  if (type === "earthquake")
    hint = "Choose a threshold from " + field.minimum + " to " + field.maximum + " in steps of " + field.multipleOf + ".";
  if (type === "rain")
    hint = "US coordinates are shared with the National Weather Service. Uses the location’s local day.";
  text("targetHint", hint);
  const first = type === "rain"
    ? "A matching forecast can appear on the first check. "
    : "Only changes after the first check appear here. ";
  text("feedScope", first +
    (state.external ? "The server keeps checking after you stop listening or exit." :
    "This feed runs until you remove it or exit the demo."));
  const every = fields.every;
  $("feedEvery").value = every.default || "";
  $("feedEvery").required = every.default != null;
  $("feedEvery").placeholder = "Source default";
  const interval = every.anyOf?.find((item) => item.type === "string") || every;
  text("intervalHint", interval.examples?.length ? "Examples · " + interval.examples.join(", ") : interval.description);
  text("feedError", "");
}

$("feedType").onchange = configureTarget;
$("addFeed").onclick = () => {
  $("feedForm").reset();
  $("feedType").replaceChildren();
  for (const [kind, label] of Object.entries(typeLabels)) {
    if (state.forms[kind]) $("feedType").add(new Option(label, kind));
  }
  configureTarget();
  $("feedDialog").showModal();
};
$("closeFeed").onclick = () => $("feedDialog").close();

async function changeWatch(method, data, path = "/feeds") {
  if (pending || !online) return;
  pending = true;
  controls();
  text("feedError", "");
  text("notice", "");
  try {
    const result = await fetch(path, {
      method,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(data),
    });
    if (!result.ok) throw Error((await result.text()) || "Could not update the feed.");
    if (method === "POST" && path === "/feeds") $("feedDialog").close();
  } catch (error) {
    text($("feedDialog").open ? "feedError" : "notice", error.message);
  } finally {
    pending = false;
    controls();
  }
}

$("feedForm").onsubmit = (event) => {
  event.preventDefault();
  const type = $("feedType").value;
  const config = {};
  for (const input of $("feedTargets").querySelectorAll("input, select"))
    config[input.name] = input.type === "number" ? input.valueAsNumber : input.value.trim();
  const every = $("feedEvery").value.trim();
  if (every) config.every = every;
  changeWatch("POST", { type, config, name: $("feedName").value.trim(), inbox: $("feedInbox").checked });
};

function renderWatches() {
  $("addFeed").hidden = !Object.keys(state.forms).length;
  const watches = $("watches");
  const key = JSON.stringify([state.feeds, online, state.disconnected]);
  if (key === watches.dataset.snapshot) return;
  watches.dataset.snapshot = key;
  watches.replaceChildren();
  for (const item of state.feeds) {
    const row = document.createElement("div");
    row.className = "line";
    const name = document.createElement("span");
    const refresh = document.createElement("button");
    refresh.className = "checkStatus";
    refresh.setAttribute("aria-label", "Refresh status for " + item.name);
    refresh.title = "Refresh from the server";
    refresh.onclick = () => changeWatch("POST", { id: item.id }, "/feeds/status");
    const check = item.check;
    const statuses = {
      pending: "Waiting for first check",
      retrying: "Retrying",
      changed: "Feed changed",
      unavailable: "Status unavailable",
    };
    const last = check.last_success_at;
    const checked = last && new Date(last);
    const stamp = checked && (checked.toDateString() === new Date().toDateString()
      ? time(last) : checked.toLocaleString());
    const status = check.status === "ok" && stamp ? "Checked " + stamp : statuses[check.status];
    refresh.textContent = (status || "Status unavailable") + " ↻";
    const live = online && item.listening && !state.disconnected;
    name.textContent = item.name + " · " + item.config.every + (live ? " · Listening" : " · Disconnected");
    name.append(refresh);
    const stop = document.createElement("button");
    stop.textContent = state.external ? "Stop listening" : "Remove";
    stop.setAttribute("aria-label", stop.textContent + " " + item.name);
    stop.onclick = () => {
      if (state.external || window.confirm("Remove " + item.name + " and its event history?"))
        changeWatch("DELETE", { id: item.id });
    };
    row.append(name, stop);
    watches.append(row);
  }
}
