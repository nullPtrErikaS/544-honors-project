// MapReduce UI: Pipeline (learn), Code (browse), Cluster (drive). No frameworks, no build.
// Everything from the server (file contents, job output, keys) is inserted with textContent,
// never as HTML.
"use strict";

/* ===================================================================== helpers */

const $ = (sel, root = document) => root.querySelector(sel);
const SVG_NS = "http://www.w3.org/2000/svg";

function setProps(el, props) {
  if (!props) return;
  for (const [k, v] of Object.entries(props)) {
    if (v === undefined || v === null || v === false) continue;
    if (k === "class") el.setAttribute("class", v);
    else if (k === "text") el.textContent = v;
    else if (k === "dataset") Object.assign(el.dataset, v);
    else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, v === true ? "" : String(v));
  }
}
function addChildren(el, children) {
  for (const c of children.flat(Infinity)) {
    if (c === null || c === undefined || c === false) continue;
    el.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
}
function h(tag, props, ...children) {
  const el = document.createElement(tag);
  setProps(el, props);
  addChildren(el, children);
  return el;
}
function s(tag, props, ...children) {
  const el = document.createElementNS(SVG_NS, tag);
  setProps(el, props);
  addChildren(el, children);
  return el;
}
// Like el.replaceChildren(...), but flattens arrays and skips null/false the way h() does.
function fill(el, ...children) {
  el.replaceChildren();
  addChildren(el, children);
  return el;
}

// `code`, **bold**, and *italic* in teaching text, built as nodes (never innerHTML).
function rich(text) {
  return text.split(/(`[^`]+`|\*\*[^*]+\*\*|\*[^*\s][^*]*\*)/).map((part) => {
    if (part.length > 2 && part.startsWith("`") && part.endsWith("`")) return h("code", null, part.slice(1, -1));
    if (part.length > 4 && part.startsWith("**") && part.endsWith("**")) return h("strong", null, part.slice(2, -2));
    if (part.length > 2 && part.startsWith("*") && part.endsWith("*")) return h("em", null, part.slice(1, -1));
    return part;
  });
}

async function api(path, body) {
  const init = body === undefined ? {} : {
    method: "POST",
    headers: { "Content-Type": "application/json", "X-MR-UI": "1" },
    body: JSON.stringify(body),
  };
  const res = await fetch(path, init);
  let data;
  try {
    data = await res.json();
  } catch {
    throw new Error(`${res.status} ${res.statusText}`);
  }
  if (!res.ok) throw new Error(data.error || `${res.status} ${res.statusText}`);
  return data;
}
const qs = (params) => new URLSearchParams(params).toString();

const num = (n) => Number(n).toLocaleString("en-US");
const plural = (n, one, many = `${one}s`) => `${num(n)} ${n === 1 ? one : many}`;
const show = (v) => (typeof v === "string" ? v : JSON.stringify(v));
const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
const range = (n) => Array.from({ length: n }, (_, i) => i);
const basename = (p) => p.split("/").pop();
const short = (t, n = 48) => (t.length > n ? `${t.slice(0, n - 1)}…` : t);
function bytes(n) {
  if (n < 1024) return `${num(n)} B`;
  const units = ["KiB", "MiB", "GiB"];
  let i = -1;
  do { n /= 1024; i += 1; } while (n >= 1024 && i < units.length - 1);
  return `${n.toFixed(1)} ${units[i]}`;
}
function debounce(fn, ms) {
  let t;
  return (...args) => { clearTimeout(t); t = setTimeout(() => fn(...args), ms); };
}
const arg = (v) => (/^[\w./:@=-]+$/.test(v) ? v : `"${v.replace(/(["\\$`])/g, "\\$1")}"`);
const CLI = "python -m mapreduce.client";

function toast(message) {
  const el = $("#toast");
  el.textContent = message;
  el.hidden = false;
  clearTimeout(toast.t);
  toast.t = setTimeout(() => { el.hidden = true; }, 2600);
}

// A terminal command with a copy button. `.set(text)` updates it.
function cmdLine(label = "Terminal") {
  const code = h("code");
  const btn = h("button", { type: "button", text: "Copy", "aria-label": "Copy command" });
  btn.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(code.textContent);
      btn.textContent = "Copied";
    } catch {
      getSelection().selectAllChildren(code);
      btn.textContent = "Press Ctrl+C";
    }
    setTimeout(() => { btn.textContent = "Copy"; }, 1400);
  });
  const el = h("div", { class: "cmd" }, h("span", { class: "cmd-label", text: label }), code, btn);
  el.set = (text) => { code.textContent = text; };
  return el;
}

/* ---- tooltip: one element, positioned at the pointer (or under a focused mark) */

function showTip(evt, content) {
  const el = $("#tooltip");
  fill(el, content);
  el.hidden = false;
  placeTip(evt);
}
function placeTip(evt) {
  const el = $("#tooltip");
  let x;
  let y;
  if (evt.type === "focus" || evt.clientX === undefined) {
    const r = evt.target.getBoundingClientRect();
    x = r.left + r.width / 2;
    y = r.bottom + 8;
  } else {
    x = evt.clientX + 14;
    y = evt.clientY + 14;
  }
  if (x + el.offsetWidth > innerWidth - 8) x = Math.max(8, x - el.offsetWidth - 28);
  if (y + el.offsetHeight > innerHeight - 8) y = Math.max(8, y - el.offsetHeight - 28);
  el.style.left = `${x}px`;
  el.style.top = `${y}px`;
}
function hideTip() { $("#tooltip").hidden = true; }
function withTip(el, content) {
  el.addEventListener("pointerenter", (e) => showTip(e, content()));
  el.addEventListener("pointermove", placeTip);
  el.addEventListener("pointerleave", hideTip);
  el.addEventListener("focus", (e) => showTip(e, content()));
  el.addEventListener("blur", hideTip);
  return el;
}
const tipTitle = (t) => h("div", { class: "tip-title", text: t });
const tipRow = (value, label) => h("div", { class: "tip-row" }, h("strong", { text: value }), h("span", { class: "muted", text: label }));

const rSwatch = (r) => h("span", { class: `sw r${r}`, "aria-hidden": "true" });

/* ===================================================================== state & routing */

const state = {
  view: "pipeline",
  info: null,
  sim: null,
  stage: 0,
  mapSel: 0,
  reduceSel: 0,
  codeReady: false,
  codeRequested: false,
  codePath: null,
  tour: -1,
  drawer: null,
  cluster: null,
  wasReachable: false,
  selectedJob: null,
  jobCount: 0,
  jobDetail: null,
  storagePath: "",
};
const VIEWS = ["pipeline", "code", "cluster"];

function route() {
  const view = VIEWS.includes(location.hash.slice(1)) ? location.hash.slice(1) : "pipeline";
  state.view = view;
  for (const v of VIEWS) {
    $(`#view-${v}`).hidden = v !== view;
    $(`.tabs [data-view="${v}"]`).setAttribute("aria-selected", String(v === view));
  }
  if (view === "code") ensureCode();
  if (view === "cluster") pollCluster();
}

function setupTheme() {
  const btn = $("#theme");
  const modes = ["auto", "light", "dark"];
  let mode = "auto";
  try { mode = localStorage.getItem("mr-ui-theme") || "auto"; } catch { /* private mode */ }
  const apply = () => {
    if (mode === "auto") delete document.documentElement.dataset.theme;
    else document.documentElement.dataset.theme = mode;
    btn.textContent = `Theme: ${mode}`;
  };
  btn.addEventListener("click", () => {
    mode = modes[(modes.indexOf(mode) + 1) % modes.length];
    try { localStorage.setItem("mr-ui-theme", mode); } catch { /* ignore */ }
    apply();
  });
  apply();
}

function onKey(e) {
  if (e.altKey || e.ctrlKey || e.metaKey) return;
  if (e.key === "Escape") { closeDrawer(); return; }
  if (e.target.closest("input, select, textarea")) return;
  const step = e.key === "ArrowRight" ? 1 : e.key === "ArrowLeft" ? -1 : 0;
  if (!step) return;
  if (state.view === "pipeline" && state.sim) { goStage(state.stage + step); e.preventDefault(); }
  if (state.view === "code" && state.tour >= 0) { showTourStop(state.tour + step); e.preventDefault(); }
}

/* ===================================================================== source code */

const sourceCache = new Map();
function loadSource(path) {
  if (!sourceCache.has(path)) {
    const p = api(`/api/source?${qs({ path })}`).then((src) => ({ ...src, lines: highlight(src.text, path) }));
    p.catch(() => sourceCache.delete(path));
    sourceCache.set(path, p);
  }
  return sourceCache.get(path);
}
function findSymbol(src, name) {
  return name ? src.symbols.find((x) => x.name === name) : null;
}

const PY_KW = new Set(("False None True and as assert async await break class continue def del elif else "
  + "except finally for from global if import in is lambda nonlocal not or pass raise return try "
  + "while with yield match case").split(" "));
const PY_BI = new Set(("print len range list dict set tuple str int float bool bytes sorted enumerate zip "
  + "min max sum any all isinstance open super iter next map filter getattr setattr hasattr callable "
  + "object type repr round abs Exception BaseException ValueError TypeError KeyError OSError "
  + "AssertionError StopIteration FileNotFoundError NotImplementedError").split(" "));
const PY_RE = /(#[^\n]*)|([rRbBuUfF]{0,2}(?:"""[\s\S]*?"""|'''[\s\S]*?'''|"(?:\\.|[^"\\\n])*"|'(?:\\.|[^'\\\n])*'))|(@[A-Za-z_][\w.]*)|(\b\d[\d_]*(?:\.\d+)?(?:[eE][+-]?\d+)?\b)|([A-Za-z_]\w*)/g;

function tokenizePython(text) {
  const out = [];
  let last = 0;
  let prev = "";
  for (const m of text.matchAll(PY_RE)) {
    if (m.index > last) out.push(["", text.slice(last, m.index)]);
    const t = m[0];
    let cls = "";
    if (m[1]) cls = "com";
    else if (m[2]) cls = "str";
    else if (m[3]) cls = "dec";
    else if (m[4]) cls = "num";
    else if (PY_KW.has(t)) cls = "kw";
    else if (prev === "def" || prev === "class") cls = "fn";
    else if (t === "self" || t === "cls") cls = "self";
    else if (PY_BI.has(t)) cls = "bi";
    out.push([cls, t]);
    if (m[5]) prev = t;
    last = m.index + t.length;
  }
  if (last < text.length) out.push(["", text.slice(last)]);
  return out;
}

// Light highlighting for everything that isn't Python: comments, strings, Markdown headings.
function tokenizeOther(text, path) {
  const comment = path.endsWith(".proto") ? "//[^\\n]*" : path.endsWith(".md") ? "^#{1,6} [^\\n]*" : "#[^\\n]*";
  const re = new RegExp(`(${comment})|("(?:\\\\.|[^"\\\\\\n])*")`, "gm");
  const out = [];
  let last = 0;
  for (const m of text.matchAll(re)) {
    if (m.index > last) out.push(["", text.slice(last, m.index)]);
    out.push([m[1] ? (path.endsWith(".md") ? "head" : "com") : "str", m[0]]);
    last = m.index + m[0].length;
  }
  if (last < text.length) out.push(["", text.slice(last)]);
  return out;
}

function highlight(text, path) {
  const tokens = path.endsWith(".py") ? tokenizePython(text) : tokenizeOther(text, path);
  const lines = [[]];
  for (const [cls, t] of tokens) {
    t.split("\n").forEach((piece, i) => {
      if (i > 0) lines.push([]);
      if (piece) lines[lines.length - 1].push([cls, piece]);
    });
  }
  if (text.endsWith("\n") && lines.length > 1 && lines[lines.length - 1].length === 0) lines.pop();
  return lines;
}

function renderCode(src, { from = 1, to = Infinity, hl = null } = {}) {
  const box = h("div", { class: "code-lines" });
  const end = Math.min(src.lines.length, to);
  for (let i = from - 1; i < end; i += 1) {
    const n = i + 1;
    const lit = hl && n >= hl[0] && n <= hl[1];
    box.append(h("div", { class: lit ? "row hl" : "row", dataset: { line: n } },
      h("span", { class: "ln", text: n }),
      h("span", { class: "src" }, src.lines[i].map(([cls, t]) => (cls ? h("span", { class: `t-${cls}`, text: t }) : t)))));
  }
  return box;
}

function scrollToLine(container, line) {
  const row = container.querySelector(`[data-line="${line}"]`);
  container.scrollTop = row ? Math.max(0, row.offsetTop - 48) : 0;
}

/* ---- the code drawer (opened from the pipeline's "In the code" chips) */

function codeChip(ref) {
  const [path, symbol] = ref.split("::");
  const label = symbol ? `${symbol.split(".").pop()}${/^[A-Z]/.test(symbol.split(".").pop()) ? "" : "()"}` : basename(path);
  const owner = symbol && symbol.includes(".") ? `${symbol.split(".")[0]} · ` : "";
  return h("button", { type: "button", class: "chip code-chip", onclick: () => openDrawer(ref), title: `Show ${ref.replace("::", " → ")}` },
    label, h("span", { class: "file", text: `${owner}${basename(path)}` }));
}

async function openDrawer(ref) {
  const [path, symbol] = ref.split("::");
  try {
    const src = await loadSource(path);
    const sym = findSymbol(src, symbol);
    const from = sym ? sym.start : 1;
    const to = sym ? sym.end : Infinity;
    $("#drawer-file").textContent = sym ? `${path} · lines ${from}–${to}` : path;
    $("#drawer-title").textContent = sym ? sym.name : basename(path);
    $("#drawer-code").replaceChildren(renderCode(src, { from, to }));
    $("#drawer-code").scrollTop = 0;
    state.drawer = { path, range: sym ? [sym.start, sym.end] : null };
    $("#drawer").classList.add("open");
    $("#drawer").setAttribute("aria-hidden", "false");
    $("#drawer-close").focus();
  } catch (e) {
    toast(`Couldn't load ${path}: ${e.message}`);
  }
}
function closeDrawer() {
  $("#drawer").classList.remove("open");
  $("#drawer").setAttribute("aria-hidden", "true");
}
function setupDrawer() {
  $("#drawer-close").addEventListener("click", closeDrawer);
  $("#drawer-open").addEventListener("click", () => {
    if (!state.drawer) return;
    closeDrawer();
    state.codeRequested = true; // don't let the tour's first stop replace this file
    location.hash = "code";
    route(); // show the view now, so the code can scroll to the function
    showFile(state.drawer.path, state.drawer.range);
  });
}

/* ===================================================================== pipeline */

const JOB_NOTES = {
  "wordcount.py": "Word count's mapper lowercases the line, finds the words, and yields `(word, 1)` for each one.",
  "inverted_index.py": "The inverted index's mapper yields `(word, file path)` once per distinct word on the line. It's the example that uses the mapper's `key`.",
};

function midLineCut(sim) {
  // A cut that lands inside a line: the best example of the "first byte" rule.
  let base = 0;
  for (const f of sim.files) {
    for (let i = 0; i < f.lines.length; i += 1) {
      const start = base + f.lines[i].offset;
      const end = base + (i + 1 < f.lines.length ? f.lines[i + 1].offset : f.size);
      for (let m = 1; m < sim.maps; m += 1) {
        const cut = sim.bounds[m];
        if (start < cut && cut < end - 1 && f.lines[i].text) return { file: f.path, line: f.lines[i], cut, next: m };
      }
    }
    base += f.size;
  }
  return null;
}

const STAGES = [
  {
    title: "Input",
    metric: (sim) => `${plural(sim.totals.files, "file")} · ${plural(sim.totals.lines, "line")}`,
    text: (sim) => [
      `A job reads **text files** from shared storage: here ${plural(sim.totals.files, "file")} with ${plural(sim.totals.lines, "line")} in total.`,
      "The mapper is called **once per line**. `mapper(key, value)` gets the file's path as `key` and the line, without its line ending, as `value`.",
      "On the cluster, files get into storage with `upload`. When you `submit`, the boss lists them, skipping names that start with `_` or `.`.",
    ],
    code: (sim) => ["mapreduce/storage.py::list_input_files", "mapreduce/client.py::Client.upload", `${sim.job}::mapper`],
    render: (sim) => [
      stats([[sim.totals.files, "input files"], [bytes(sim.totals.bytes), "of text"], [sim.totals.lines, "lines"]]),
      h("div", { class: "files" }, sim.files.map((f) => h("div", { class: "file-card" },
        h("header", null, h("span", { class: "mono", text: f.path }), h("span", { class: "muted", text: `${bytes(f.size)} · ${plural(f.line_count, "line")}` })),
        h("div", { class: "lines scroll" }, f.lines.map((l) => h("div", { class: "line plain" }, h("span", { class: "txt", text: l.text || " " })))),
        truncNote(f.lines.length, f.line_count, "lines")))),
    ],
  },
  {
    title: "Split",
    metric: (sim) => plural(sim.maps, "map task"),
    text: (sim) => {
      const ex = midLineCut(sim);
      return [
        `The boss treats all input files as **one long byte stream** (${num(sim.total_bytes)} bytes) and cuts it into ${plural(sim.maps, "range")} of nearly equal size, one per map task: split *i* covers bytes \`i·T/M\` up to \`(i+1)·T/M\`.`,
        "So the number of map tasks doesn't depend on the number of files. A split can cover several small files, and a big file can be spread over several splits.",
        "Cuts usually land mid-line. The fix: **a line belongs to the split its first byte falls in.** Each map task skips the partial line at its start and finishes the line it's in at its end, so every line is read exactly once.",
        ex
          ? `Here, the cut at byte ${num(ex.cut)} lands inside “${short(ex.line.text, 40)}” (${basename(ex.file)}). That line starts in m${ex.line.map}'s range, so m${ex.line.map} reads all of it and m${ex.next} skips ahead to the next line.`
          : "Try more map tasks to see a cut land in the middle of a line.",
      ];
    },
    code: () => ["mapreduce/splits.py::compute_splits", "mapreduce/splits.py::read_segment", "mapreduce/boss.py::BossService._validate"],
    render: (sim) => [
      h("p", { class: "viz-title", text: "The input as one byte stream" }),
      h("p", { class: "viz-sub", text: "Top: the files. Bottom: the map tasks' byte ranges. Hover for exact offsets." }),
      byteStream(sim),
      h("p", { class: "viz-title", text: "Which map task reads each line" }),
      h("div", { class: "files" }, sim.files.map((f) => {
        let prev = -1;
        return h("div", { class: "file-card" },
          h("header", null, h("span", { class: "mono", text: f.path }), h("span", { class: "muted", text: bytes(f.size) })),
          h("div", { class: "lines scroll" }, f.lines.map((l) => {
            const first = l.map !== prev;
            prev = l.map;
            return h("div", { class: `line ${l.map % 2 ? "band-b" : "band-a"}${first ? " first-of-split" : ""}` },
              h("span", { class: "who", text: `m${l.map}` }),
              h("span", { class: "off", text: `@${num(l.offset)}` }),
              h("span", { class: "txt", text: l.text || " " }));
          })),
          truncNote(f.lines.length, f.line_count, "lines"));
      })),
    ],
  },
  {
    title: "Map",
    metric: (sim) => plural(sim.totals.emitted, "pair"),
    text: (sim) => {
      const t = sim.map_tasks[state.mapSel];
      return [
        "Each map task runs on a worker. It reads the lines of its split and calls the job's `mapper` on every one. Whatever the mapper `yield`s are intermediate **(key, value) pairs**.",
        JOB_NOTES[basename(sim.job)] || "",
        "Each pair's color is the reduce task it will go to, decided by its key alone (next stage).",
        `Map task m${t.index} read ${plural(t.line_count, "line")} and emitted ${plural(t.counters.map_output_records, "pair")}.`,
      ].filter(Boolean);
    },
    code: (sim) => ["mapreduce/tasks.py::run_map_task", `${sim.job}::mapper`, "mapreduce/worker.py::Worker._run"],
    render: (sim) => {
      const t = sim.map_tasks[state.mapSel];
      const seg = t.segments.map((g) => `${basename(g.path)} bytes ${num(g.start)}–${num(g.end)}`).join(", ");
      return [
        mapPicker(sim),
        reducerLegend(sim.reduces, "Pair color: the reduce task the pair goes to"),
        h("p", { class: "viz-sub", text: seg ? `m${t.index} reads ${seg}.` : `m${t.index}'s range holds no line starts, so it reads nothing.` }),
        h("div", { class: "trace scroll" }, t.lines.length ? t.lines.map((l) => h("div", { class: "trace-row" },
          h("div", { class: "src" }, h("span", { class: "file", text: basename(l.file) }), l.line || " "),
          h("div", { class: "arrow", text: "→" }),
          h("div", { class: "pairs" }, l.pairs.length ? l.pairs.map(pairChip) : h("span", { class: "muted", text: "no pairs" }))))
          : h("p", { class: "empty", text: "No lines in this split." })),
        truncNote(t.lines.length, t.line_count, "lines"),
      ];
    },
  },
  {
    title: "Partition & sort",
    metric: (sim) => plural(sim.totals.intermediate, "record"),
    text: (sim) => {
      const saved = sim.totals.emitted ? Math.round(100 * (1 - sim.totals.intermediate / sim.totals.emitted)) : 0;
      return [
        "A map task doesn't send pairs anywhere yet. It keeps **one buffer per reduce task** and puts each pair in buffer `crc32(json(key)) mod R`.",
        "Why CRC32 and not Python's `hash()`? `hash()` is randomized per process, so two workers would disagree about where a key goes. With a stable hash, the same key reaches the same reduce task no matter which map task produced it.",
        "When the task ends (or a buffer fills up), each buffer is **sorted by key** and written to its own file, `part-0000r.kv`.",
        sim.combiner
          ? `With the **combiner** on, equal keys in a sorted buffer are pre-aggregated before writing. Across all map tasks, ${num(sim.totals.emitted)} pairs became ${num(sim.totals.intermediate)} records: ${saved}% less data to shuffle.`
          : sim.has_combiner
            ? `The combiner is off, so all ${num(sim.totals.emitted)} pairs are written as-is. Turn it on above and watch the counts drop.`
            : "This job defines no combiner, so every pair is written as-is.",
      ];
    },
    code: () => ["mapreduce/kv.py::partition", "mapreduce/tasks.py::MapOutputBuffer.add", "mapreduce/tasks.py::MapOutputBuffer._combine", "mapreduce/tasks.py::MapOutputBuffer.finish"],
    render: (sim) => {
      const t = sim.map_tasks[state.mapSel];
      const c = t.counters;
      const flow = [
        [c.map_input_records, "lines"], [c.map_output_records, "pairs"], [sim.reduces, sim.reduces === 1 ? "sorted buffer" : "sorted buffers"],
        sim.combiner ? [`${num(c.combine_input_records || 0)} → ${num(c.combine_output_records || 0)}`, "after combiner"] : null,
        [c.intermediate_records, sim.reduces === 1 ? "records in 1 file" : `records in ${sim.reduces} files`],
      ].filter(Boolean);
      return [
        mapPicker(sim),
        h("div", { class: "flowline" }, flow.map(([v, k], i) => [i ? h("span", { class: "arrow", text: "→" }) : null,
          h("span", { class: "step" }, h("strong", { text: typeof v === "number" ? num(v) : v }), ` ${k}`)])),
        h("div", { class: "partitions" }, t.partitions.map((p, r) => h("div", { class: "partition" },
          h("header", null, rSwatch(r), `r${r}`, h("span", { class: "mono small", text: p.file }), h("span", { class: "muted", text: plural(p.count, "record") })),
          h("div", { class: "records" }, p.records.length
            ? p.records.map(([k, v]) => h("div", null, h("span", { text: show(k) }), h("span", { class: "v", text: show(v) })))
            : h("div", { class: "muted", text: "empty" })),
          truncNote(p.records.length, p.count, "records")))),
      ];
    },
  },
  {
    title: "Shuffle",
    metric: (sim) => `${sim.maps} → ${sim.reduces} tasks`,
    text: () => [
      "When **every** map task has finished, the boss moves the job to the reduce phase. Reduce task *r* needs `part-0000r.kv` from every map task: an all-to-all exchange called the **shuffle**.",
      "No data passes through the boss. Map output stays on the shared volume, and the boss tells each reduce task which map directories to read: only the *committed* attempt of each map task, so a retried or backup map task is never read twice.",
      "Each line below is one map task's file for one reduce task. Thicker lines carry more records. Hover a task to see only its lines.",
    ],
    code: () => ["mapreduce/scheduler.py::Scheduler._advance", "mapreduce/scheduler.py::Scheduler._assignment", "mapreduce/jobfiles.py::map_attempt_dir"],
    render: (sim) => [shuffleChart(sim), shuffleTable(sim)],
  },
  {
    title: "Reduce",
    metric: (sim) => plural(sim.totals.groups, "key"),
    text: (sim) => {
      const r = sim.reduce_tasks[state.reduceSel];
      return [
        `Each reduce task reads its ${plural(sim.maps, "input file")}, one from every map task. They're already sorted, so a **k-way merge** (like the last step of merge sort) streams them in key order without loading everything into memory.`,
        "Equal keys come out next to each other, so the task groups them and calls `reducer(key, values)` **once per key**, with every value for that key from every map task.",
        `Reduce task r${r.index} merged ${plural(r.counters.reduce_input_records, "record")} into ${plural(r.group_count, "key")}.`,
      ];
    },
    code: (sim) => ["mapreduce/tasks.py::run_reduce_task", "mapreduce/kv.py::merge_runs", "mapreduce/kv.py::group_by_key", `${sim.job}::reducer`],
    render: (sim) => {
      const r = sim.reduce_tasks[state.reduceSel];
      return [
        reducePicker(sim),
        h("div", { class: "groups scroll" },
          h("div", { class: "group-row head" }, h("span", { text: "key" }), h("span", { text: "values (from every map task)" }), h("span", { text: "reducer output" })),
          r.groups.length ? r.groups.map((g) => h("div", { class: "group-row" },
            h("span", { class: "k", text: show(g.key) }),
            h("span", { class: "vals" }, g.values.map((v) => h("span", { text: show(v) })),
              g.count > g.values.length ? h("span", { class: "more", text: `+${num(g.count - g.values.length)} more` }) : null),
            h("span", { class: "out" }, g.output.map((line) => h("div", null, outLine(line))))))
            : h("p", { class: "empty", text: "No keys were partitioned to this reduce task." })),
        truncNote(r.groups.length, r.group_count, "keys"),
      ];
    },
  },
  {
    title: "Output",
    metric: (sim) => `${plural(sim.totals.output, "line")} ${sim.matches_local ? "✓" : "✕"}`,
    text: (sim) => [
      "Each reduce task writes one output file, `part-r-0000r`, with one `key⇥value` line per result. It writes to a private temporary path first. When the boss accepts the result it **renames** the file into place in one atomic step, so a retry or a backup copy can never leave a half-written file.",
      "When every reduce task is done, the boss adds an empty `_SUCCESS` marker. A failed job leaves no output directory at all.",
      `As a check, this page also ran the job with \`run_local\`, a separate one-process version that the tests use as the reference. The results ${sim.matches_local ? "**match**" : "**differ**"}.`,
    ],
    code: () => ["mapreduce/kv.py::format_output", "mapreduce/jobfiles.py::FilesystemCommitter.commit_reduce", "mapreduce/jobfiles.py::FilesystemCommitter.finish_job", "mapreduce/local.py::run_local"],
    render: (sim) => [
      h("div", { class: `verdict ${sim.matches_local ? "good" : "bad"}` },
        h("span", { class: "icon", text: sim.matches_local ? "✓" : "✕" }),
        h("span", { text: sim.matches_local
          ? `Same ${plural(sim.totals.output, "line")} as the sequential reference run.`
          : "The output differs from the sequential reference run." })),
      topValues(sim),
      h("div", { class: "outputs" }, sim.reduce_tasks.map((r) => h("div", { class: "partition" },
        h("header", null, rSwatch(r.index), `r${r.index}`, h("span", { class: "mono small", text: r.file }), h("span", { class: "muted", text: plural(r.output_count, "line") })),
        h("div", { class: "records" }, r.output.length ? r.output.map((line) => h("div", null, outLine(line))) : h("div", { class: "muted", text: "empty" })),
        truncNote(r.output.length, r.output_count, "lines")))),
    ],
  },
];

function stats(items) {
  return h("div", { class: "stats" }, items.map(([v, k]) => h("div", { class: "stat" },
    h("div", { class: "v", text: typeof v === "number" ? num(v) : v }), h("div", { class: "k", text: k }))));
}
function truncNote(shown, total, what) {
  return total > shown ? h("p", { class: "muted small", text: `Showing the first ${num(shown)} of ${num(total)} ${what}.` }) : null;
}
function pairChip([k, v, r]) {
  return withTip(h("span", { class: "pair", tabindex: 0 }, rSwatch(r), show(k), h("span", { class: "v", text: show(v) })),
    () => [tipTitle(`(${show(k)}, ${show(v)})`), tipRow(`r${r}`, "goes to reduce task")]);
}
function outLine(line) {
  const i = line.indexOf("\t");
  return i < 0 ? line : [line.slice(0, i), h("span", { class: "tab", text: " ⇥ " }), line.slice(i + 1)];
}
function reducerLegend(n, title) {
  return h("div", { class: "legend", "aria-label": title }, h("span", { class: "muted", text: `${title}:` }),
    range(n).map((r) => h("span", null, rSwatch(r), `r${r}`)));
}
function mapPicker(sim) {
  return h("div", { class: "chips", role: "group", "aria-label": "Map task" }, sim.map_tasks.map((t) => h("button", {
    type: "button", class: "chip", "aria-pressed": String(t.index === state.mapSel),
    onclick: () => { state.mapSel = t.index; renderStage(); },
  }, `m${t.index}`, h("span", { class: "muted", text: plural(t.line_count, "line") }))));
}
function reducePicker(sim) {
  return h("div", { class: "chips", role: "group", "aria-label": "Reduce task" }, sim.reduce_tasks.map((r) => h("button", {
    type: "button", class: "chip", "aria-pressed": String(r.index === state.reduceSel),
    onclick: () => { state.reduceSel = r.index; renderStage(); },
  }, rSwatch(r.index), `r${r.index}`, h("span", { class: "muted", text: plural(r.group_count, "key") }))));
}
function topValues(sim) {
  const rows = [];
  for (const r of sim.reduce_tasks) {
    for (const line of r.output) {
      const i = line.lastIndexOf("\t");
      const v = Number(line.slice(i + 1));
      if (i < 0 || !Number.isFinite(v)) return null; // only for numeric results like word count
      rows.push([line.slice(0, i), v]);
    }
  }
  if (!rows.length) return null;
  rows.sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1));
  return h("div", { class: "card" },
    h("p", { class: "viz-title", text: "Top 10 by value" }),
    h("table", null, h("thead", null, h("tr", null, h("th", { text: "key" }), h("th", { class: "n", text: "value" }))),
      h("tbody", null, rows.slice(0, 10).map(([k, v]) => h("tr", null, h("td", { class: "mono", text: k }), h("td", { class: "n", text: num(v) }))))));
}

function byteStream(sim) {
  const W = 1000;
  const T = Math.max(1, sim.total_bytes);
  const x = (b) => (b / T) * W;
  const svg = s("svg", { class: "bytes", viewBox: `0 0 ${W} 96`, role: "img", "aria-label": `${plural(sim.totals.files, "file")} cut into ${plural(sim.maps, "split")}` });
  let base = 0;
  for (const f of sim.files) {
    const x0 = x(base);
    const w = Math.max(1, x(base + f.size) - x0 - 2);
    const label = `${basename(f.path)} · ${bytes(f.size)}`;
    svg.append(withTip(s("g", { tabindex: 0 },
      s("rect", { class: "file-block", x: x0, y: 4, width: w, height: 30, rx: 4 }),
      w > label.length * 6.6 + 12 ? s("text", { x: x0 + 8, y: 23, text: label }) : null),
    () => [tipTitle(f.path), tipRow(num(f.size), "bytes"), tipRow(`${num(base)}–${num(base + f.size)}`, "global byte range")]));
    base += f.size;
  }
  for (let m = 0; m < sim.maps; m += 1) {
    const b0 = sim.bounds[m];
    const b1 = sim.bounds[m + 1];
    const x0 = x(b0);
    const w = Math.max(1, x(b1) - x0 - 2);
    const lines = sim.files.reduce((n, f) => n + f.lines.filter((l) => l.map === m).length, 0);
    svg.append(withTip(s("g", { tabindex: 0 },
      s("rect", { class: m % 2 ? "band-b" : "band-a", x: x0, y: 50, width: w, height: 26, rx: 4 }),
      w > 26 ? s("text", { class: "strong", x: x0 + 7, y: 68, text: `m${m}` }) : null),
    () => [tipTitle(`Map task m${m}`), tipRow(`${num(b0)}–${num(b1)}`, "bytes"), tipRow(num(b1 - b0), "bytes long"), tipRow(num(lines), lines === 1 ? "line starts here" : "lines start here")]));
  }
  for (let m = 1; m < sim.maps; m += 1) {
    const cx = x(sim.bounds[m]) - 1;
    svg.append(s("line", { class: "cut", x1: cx, x2: cx, y1: 2, y2: 80 }));
  }
  svg.append(s("text", { x: 0, y: 93, text: "byte 0" }), s("text", { x: W, y: 93, "text-anchor": "end", text: `byte ${num(T)}` }));
  return svg;
}

function shuffleChart(sim) {
  const M = sim.maps;
  const R = sim.reduces;
  const rowH = 36;
  const nh = 26;
  const W = 780;
  const H = Math.max(M, R) * rowH + 8;
  const mx = 4;
  const mw = 128;
  const rw = 186;
  const rx = W - rw - 4;
  const yM = (i) => (H - M * rowH) / 2 + i * rowH + (rowH - nh) / 2;
  const yR = (i) => (H - R * rowH) / 2 + i * rowH + (rowH - nh) / 2;
  const max = Math.max(1, ...sim.shuffle.flat());
  const outTotals = sim.shuffle.map((row) => row.reduce((a, b) => a + b, 0));
  const inTotals = range(R).map((r) => sim.shuffle.reduce((a, row) => a + row[r], 0));
  const svg = s("svg", { class: "shuffle", viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": `${plural(M, "map task")} send records to ${plural(R, "reduce task")}; the table below lists every count` });
  const links = [];
  const linkLayer = s("g");
  sim.shuffle.forEach((row, m) => row.forEach((count, r) => {
    if (!count) return;
    const x0 = mx + mw;
    const y0 = yM(m) + nh / 2;
    const x1 = rx;
    const y1 = yR(r) + nh / 2;
    const cx = (x0 + x1) / 2;
    const d = `M${x0},${y0} C${cx},${y0} ${cx},${y1} ${x1},${y1}`;
    const width = 1.5 + (12.5 * count) / max;
    const path = s("path", { class: `link stroke-r${r}`, d, "stroke-width": width.toFixed(1) });
    const g = withTip(s("g", { tabindex: 0, dataset: { m, r } }, path,
      s("path", { class: "hit", d, fill: "none", stroke: "transparent", "stroke-width": Math.max(12, width + 6) })),
    () => [tipTitle(`m${m} → r${r}`), tipRow(num(count), count === 1 ? "record" : "records")]);
    g.addEventListener("pointerenter", () => focusLinks(svg, links, (l) => l === path));
    g.addEventListener("pointerleave", () => focusLinks(svg, links, null));
    links.push(path);
    linkLayer.append(g);
  }));
  svg.append(linkLayer);
  for (let m = 0; m < M; m += 1) {
    const node = withTip(s("g", { class: "node", tabindex: 0 },
      s("rect", { x: mx, y: yM(m), width: mw, height: nh, rx: 6 }),
      s("text", { class: "strong", x: mx + 10, y: yM(m) + 17, text: `m${m}` }),
      s("text", { x: mx + mw - 10, y: yM(m) + 17, "text-anchor": "end", text: `${num(outTotals[m])} out` })),
    () => [tipTitle(`Map task m${m}`), tipRow(num(outTotals[m]), "records sent"), ...range(R).map((r) => tipRow(num(sim.shuffle[m][r]), `to r${r}`))]);
    node.addEventListener("pointerenter", () => focusLinks(svg, links, (l) => l.parentNode.dataset.m === String(m)));
    node.addEventListener("pointerleave", () => focusLinks(svg, links, null));
    svg.append(node);
  }
  for (let r = 0; r < R; r += 1) {
    const node = withTip(s("g", { class: "node", tabindex: 0 },
      s("rect", { x: rx, y: yR(r), width: rw, height: nh, rx: 6 }),
      s("rect", { class: `fill-r${r}`, x: rx + 10, y: yR(r) + 8, width: 10, height: 10, rx: 3 }),
      s("text", { class: "strong", x: rx + 28, y: yR(r) + 17, text: `r${r}` }),
      s("text", { x: rx + rw - 10, y: yR(r) + 17, "text-anchor": "end", text: `${num(inTotals[r])} in` })),
    () => [tipTitle(`Reduce task r${r}`), tipRow(num(inTotals[r]), "records received"), ...range(M).map((m) => tipRow(num(sim.shuffle[m][r]), `from m${m}`))]);
    node.addEventListener("pointerenter", () => focusLinks(svg, links, (l) => l.parentNode.dataset.r === String(r)));
    node.addEventListener("pointerleave", () => focusLinks(svg, links, null));
    svg.append(node);
  }
  return svg;
}
function focusLinks(svg, links, pick) {
  svg.classList.toggle("focused", Boolean(pick));
  for (const l of links) l.classList.toggle("on", Boolean(pick && pick(l)));
}
function shuffleTable(sim) {
  const R = sim.reduces;
  const colTotals = range(R).map((r) => sim.shuffle.reduce((a, row) => a + row[r], 0));
  return h("details", null, h("summary", { text: "Show the shuffle as a table" }),
    h("table", null,
      h("thead", null, h("tr", null, h("th", { text: "records" }), range(R).map((r) => h("th", { class: "n" }, rSwatch(r), ` r${r}`)), h("th", { class: "n", text: "total" }))),
      h("tbody", null,
        sim.shuffle.map((row, m) => h("tr", null, h("th", { text: `m${m}` }), row.map((c) => h("td", { class: "n", text: num(c) })),
          h("td", { class: "n", text: num(row.reduce((a, b) => a + b, 0)) }))),
        h("tr", null, h("th", { text: "total" }), colTotals.map((c) => h("td", { class: "n", text: num(c) })),
          h("td", { class: "n", text: num(colTotals.reduce((a, b) => a + b, 0)) })))));
}

/* ---- pipeline controls */

let simSeq = 0;
let simCmd;

function simParams() {
  const lim = state.info.limits;
  const int = (el, lo, hi) => {
    const v = clamp(Number.parseInt(el.value, 10) || lo, lo, hi);
    el.value = v;
    return v;
  };
  const fromText = document.querySelector('input[name="sim-src"]:checked').value === "text";
  return {
    job: $("#sim-job").value,
    maps: int($("#sim-maps"), 1, lim.maps),
    reduces: int($("#sim-reduces"), 1, lim.reduces),
    combiner: $("#sim-combiner").checked,
    text: fromText ? $("#sim-text").value : null,
  };
}

async function runSim() {
  const seq = ++simSeq;
  const params = simParams();
  $("#sim-text").hidden = params.text === null;
  simCmd.hidden = params.text !== null;
  simCmd.set(`${CLI} submit --input inputs/sample --output outputs/demo --job ${params.job} --maps ${params.maps} --reduces ${params.reduces}${params.combiner ? "" : " --no-combiner"} --overwrite`);
  $("#stage").classList.add("loading");
  $("#sim-status").textContent = "Running…";
  const t0 = performance.now();
  try {
    const sim = await api("/api/simulate", params);
    if (seq !== simSeq) return;
    state.sim = sim;
    state.mapSel = Math.min(state.mapSel, sim.maps - 1);
    state.reduceSel = Math.min(state.reduceSel, sim.reduces - 1);
    $("#sim-error").hidden = true;
    $("#sim-status").textContent = `Ran the real code in ${((performance.now() - t0) / 1000).toFixed(2)} s`;
    renderStepper();
    renderStage();
  } catch (e) {
    if (seq !== simSeq) return;
    $("#sim-error").textContent = e.message;
    $("#sim-error").hidden = false;
    $("#sim-status").textContent = "";
  } finally {
    if (seq === simSeq) $("#stage").classList.remove("loading");
  }
}

function renderStepper() {
  const sim = state.sim;
  $("#stepper").replaceChildren(...STAGES.map((st, i) => h("li", null, h("button", {
    type: "button", "aria-current": i === state.stage ? "step" : null, onclick: () => goStage(i),
  }, h("span", { class: "step-n", text: `${i + 1}` }), h("span", { class: "step-t", text: st.title }),
  h("span", { class: "step-m", text: sim ? st.metric(sim) : "" })))));
}

function goStage(i) {
  state.stage = clamp(i, 0, STAGES.length - 1);
  renderStepper();
  renderStage();
}

function renderStage() {
  const sim = state.sim;
  if (!sim) return;
  const st = STAGES[state.stage];
  $("#stage-eyebrow").textContent = `Stage ${state.stage + 1} of ${STAGES.length}`;
  $("#stage-title").textContent = st.title;
  $("#stage-body").replaceChildren(...st.text(sim).map((t) => h("p", null, rich(t))));
  $("#stage-code").replaceChildren(...st.code(sim).map(codeChip));
  $("#stage-viz").replaceChildren(...[st.render(sim)].flat(Infinity).filter(Boolean));
  $("#stage-prev").disabled = state.stage === 0;
  $("#stage-next").disabled = state.stage === STAGES.length - 1;
}

function setupPipeline() {
  const select = $("#sim-job");
  select.replaceChildren(...state.info.jobs.map((j) => h("option", { value: j, text: j })));
  select.value = state.info.jobs.find((j) => j.endsWith("/wordcount.py")) || state.info.jobs[0];
  $("#sim-maps").max = state.info.limits.maps;
  $("#sim-reduces").max = state.info.limits.reduces;
  simCmd = cmdLine("On the cluster");
  $("#sim-cmd").append(simCmd);
  const soon = debounce(runSim, 250);
  for (const el of [select, $("#sim-maps"), $("#sim-reduces"), $("#sim-combiner")]) el.addEventListener("change", soon);
  for (const el of document.querySelectorAll('input[name="sim-src"]')) el.addEventListener("change", runSim);
  $("#sim-text").addEventListener("input", debounce(runSim, 600));
  $("#sim-run").addEventListener("click", runSim);
  $("#stage-prev").addEventListener("click", () => goStage(state.stage - 1));
  $("#stage-next").addEventListener("click", () => goStage(state.stage + 1));
  renderStepper();
  runSim();
}

/* ===================================================================== code view */

const TOUR = [
  { chapter: "Writing a job", title: "A job is two functions", ref: "examples/jobs/wordcount.py",
    text: "This is all the code a user writes. `mapper` runs once per input line and yields `(word, 1)`; `reducer` gets every count for one word and adds them up. `combiner = reducer` lets map tasks pre-add counts before the shuffle." },
  { chapter: "Writing a job", title: "Checking job code without running it", ref: "mapreduce/jobcode.py::top_level_names",
    text: "The boss must reject a broken job before any worker runs it, but it never executes user code itself. It parses the file with Python's `ast` module and checks that `mapper` and `reducer` are defined." },
  { chapter: "Submitting", title: "The boss validates a job", ref: "mapreduce/boss.py::BossService._validate",
    text: "Checks the paths, refuses to overwrite data a running job is using, lists the input files, and computes the splits. Only then does the job exist." },
  { chapter: "Submitting", title: "Creating the tasks", ref: "mapreduce/scheduler.py::Scheduler.submit",
    text: "One map task per split and one reduce task per partition. Tasks are just records here; work starts when workers ask for it." },
  { chapter: "Data path", title: "Cutting the input into splits", ref: "mapreduce/splits.py::compute_splits",
    text: "All files are one byte stream cut into M nearly equal ranges, so the number of map tasks doesn't depend on the number of files. Files and splits are both in byte order, so one pass over each is enough." },
  { chapter: "Data path", title: "Reading whole lines from a split", ref: "mapreduce/splits.py::read_segment",
    text: "A split owns every line that *starts* inside its byte range. If the range starts mid-line it skips to the next newline; it reads past its end to finish its last line. Every line is read exactly once." },
  { chapter: "Data path", title: "Running a map task", ref: "mapreduce/tasks.py::run_map_task",
    text: "Read lines, call the mapper, hand every pair to the output buffer. It checks the cancel flag on every line, so a losing backup copy stops quickly." },
  { chapter: "Data path", title: "Choosing a reduce task for each key", ref: "mapreduce/kv.py::partition",
    text: "CRC32 of the JSON-encoded key, not `hash()`: Python randomizes `hash()` per process, so different workers would send the same key to different reducers." },
  { chapter: "Data path", title: "Buffer, sort, spill, combine", ref: "mapreduce/tasks.py::MapOutputBuffer",
    text: "One buffer per reduce task. When too much is buffered it sorts and spills to disk; at the end it merges the spills into one sorted file per reduce task. The combiner runs every time sorted data is written." },
  { chapter: "Data path", title: "Running a reduce task", ref: "mapreduce/tasks.py::run_reduce_task",
    text: "Merge partition r from every map task, group equal keys, call the reducer once per key, and write one output file, to a private temporary path." },
  { chapter: "Data path", title: "Merging sorted files", ref: "mapreduce/kv.py::merge_runs",
    text: "A streaming k-way merge with `heapq.merge`. At most 100 files are open at once; with more inputs it merges in passes, like Hadoop's `io.sort.factor`." },
  { chapter: "Data path", title: "Committing output atomically", ref: "mapreduce/jobfiles.py::FilesystemCommitter.commit_reduce",
    text: "`os.replace` renames the winning attempt's file into place. Readers see the old file or the new one, never half of one, so duplicate attempts can't corrupt the output." },
  { chapter: "Scheduling", title: "Workers pull work", ref: "mapreduce/worker.py::Worker.run",
    text: "Each worker loops: ask for a task (the boss holds the call for up to a second), run it, report back. The boss never pushes work, so an idle worker is never left waiting." },
  { chapter: "Scheduling", title: "Choosing the next task", ref: "mapreduce/scheduler.py::Scheduler._choose",
    text: "Oldest job first. Within a job: any pending task, and only when none is left, a backup copy of a straggler." },
  { chapter: "Scheduling", title: "Moving to the reduce phase", ref: "mapreduce/scheduler.py::Scheduler._advance",
    text: "The reduce phase starts only when every map task has a committed attempt, because each reducer needs input from all of them." },
  { chapter: "Fault tolerance", title: "Heartbeats", ref: "mapreduce/worker.py::Worker._heartbeat_loop",
    text: "Every second each worker tells the boss it's alive and what it's running. The reply lists attempts to stop, for example the losing copy of a speculated task." },
  { chapter: "Fault tolerance", title: "Declaring a worker dead", ref: "mapreduce/scheduler.py::Scheduler.check_workers",
    text: "Silent for 5 seconds means dead: its running attempts are marked LOST and become pending again. Map output it already committed is kept, because it lives on the shared volume, not on the worker." },
  { chapter: "Fault tolerance", title: "Re-running lost work", ref: "mapreduce/scheduler.py::Scheduler._lose",
    text: "A lost attempt is the worker's fault, not the task's, so it doesn't count as a failure. But a task that loses its worker 3 times probably crashes it, so the job fails instead of taking down every worker." },
  { chapter: "Fault tolerance", title: "Spotting stragglers", ref: "mapreduce/scheduler.py::Scheduler._straggler",
    text: "A task is a straggler if it has run more than 1.5× the median time of the phase's finished tasks (and at least 1 s). The longest-running one gets a backup copy on an idle worker." },
  { chapter: "Fault tolerance", title: "The first copy wins", ref: "mapreduce/scheduler.py::Scheduler._succeed",
    text: "The first attempt to finish is committed and every other running copy is killed. The worker learns about it on its next heartbeat." },
  { chapter: "Testing", title: "The sequential reference", ref: "mapreduce/local.py::run_local",
    text: "A deliberately simple one-process version, written separately from the split and task code, so the tests can check that every distributed run gives exactly the same output." },
];

const CORE = ["mapreduce/splits.py", "mapreduce/kv.py", "mapreduce/tasks.py", "mapreduce/scheduler.py", "mapreduce/jobfiles.py"];
const SERVICES = ["mapreduce/boss.py", "mapreduce/worker.py", "mapreduce/client.py", "mapreduce/mr.proto", "mapreduce/ui.py"];
const FILE_GROUPS = [
  ["Core logic", (p) => CORE.includes(p), true],
  ["Services", (p) => SERVICES.includes(p), true],
  ["Support", (p) => p.startsWith("mapreduce/"), false],
  ["Example jobs and data", (p) => p.startsWith("examples/"), true],
  ["Tests", (p) => p.startsWith("tests/"), false],
  ["Tools and benchmarks", (p) => p.startsWith("scripts/") || p.startsWith("bench/"), false],
  ["Docs and config", () => true, false],
];

async function ensureCode() {
  if (state.codeReady) return;
  state.codeReady = true;
  try {
    const { files } = await api("/api/files");
    const groups = FILE_GROUPS.map(([name, , open]) => ({ name, open, files: [] }));
    for (const f of files) groups[FILE_GROUPS.findIndex(([, test]) => test(f.path))].files.push(f.path);
    groups[0].files.sort((a, b) => CORE.indexOf(a) - CORE.indexOf(b));
    groups[1].files.sort((a, b) => SERVICES.indexOf(a) - SERVICES.indexOf(b));
    $("#file-tree").replaceChildren(...groups.filter((g) => g.files.length).map((g) => h("details", { open: g.open },
      h("summary", { text: `${g.name} (${g.files.length})` }),
      g.files.map((p) => h("button", { type: "button", dataset: { path: p }, title: p, onclick: () => showFile(p), text: p.startsWith("mapreduce/") ? basename(p) : p })))));
  } catch (e) {
    $("#file-tree").replaceChildren(h("p", { class: "muted", text: `Couldn't list files: ${e.message}` }));
  }
  let chapter = "";
  const items = [];
  TOUR.forEach((stop, i) => {
    if (stop.chapter !== chapter) {
      chapter = stop.chapter;
      items.push(h("li", { class: "chapter", text: chapter }));
    }
    items.push(h("li", null, h("button", { type: "button", dataset: { tour: i }, onclick: () => showTourStop(i) },
      h("span", { class: "n", text: `${i + 1}` }), stop.title)));
  });
  $("#tour-list").replaceChildren(...items);
  $("#code-outline").addEventListener("change", async (e) => {
    const name = e.target.value;
    if (!name || !state.codePath) return;
    const src = await loadSource(state.codePath);
    const sym = findSymbol(src, name);
    if (sym) showFile(state.codePath, [sym.start, sym.end]);
  });
  if (!state.codeRequested) showTourStop(0);
}

async function showFile(path, hl = null, { keepTour = false } = {}) {
  state.codeRequested = true;
  ensureCode();
  let src;
  try {
    src = await loadSource(path);
  } catch (e) {
    toast(`Couldn't load ${path}: ${e.message}`);
    return;
  }
  if (!keepTour) {
    state.tour = -1;
    $("#tour-note").hidden = true;
    markCurrent("#tour-list [data-tour]", () => false);
  }
  state.codePath = path;
  $("#code-path").textContent = path;
  const outline = $("#code-outline");
  outline.disabled = !src.symbols.length;
  outline.replaceChildren(h("option", { value: "", text: src.symbols.length ? "— functions and classes —" : "—" }),
    ...src.symbols.map((x) => h("option", { value: x.name, text: `${x.name.includes(".") ? "    " : ""}${x.name} (line ${x.start})` })));
  const current = hl && src.symbols.find((x) => x.start === hl[0] && x.end === hl[1]);
  outline.value = current ? current.name : "";
  const scroller = $("#code-scroll");
  scroller.replaceChildren(renderCode(src, { hl }));
  const line = hl ? hl[0] : 1;
  scrollToLine(scroller, line);
  requestAnimationFrame(() => scrollToLine(scroller, line)); // again once a just-shown view has laid out
  markCurrent("#file-tree [data-path]", (el) => el.dataset.path === path);
}

async function showTourStop(i) {
  const idx = clamp(i, 0, TOUR.length - 1);
  const stop = TOUR[idx];
  const [path, symbol] = stop.ref.split("::");
  let src;
  try {
    src = await loadSource(path);
  } catch (e) {
    toast(`Couldn't load ${path}: ${e.message}`);
    return;
  }
  const sym = findSymbol(src, symbol);
  state.tour = idx;
  await showFile(path, sym ? [sym.start, sym.end] : null, { keepTour: true });
  const where = sym ? `${path} · ${sym.name} · lines ${sym.start}–${sym.end}` : path;
  $("#tour-note").replaceChildren(
    h("div", { class: "row" },
      h("p", { class: "eyebrow", text: `${stop.chapter} · stop ${idx + 1} of ${TOUR.length}` }),
      h("div", { class: "chips" },
        h("button", { type: "button", class: "ghost", disabled: idx === 0, onclick: () => showTourStop(idx - 1), text: "← Previous" }),
        h("button", { type: "button", class: "ghost", disabled: idx === TOUR.length - 1, onclick: () => showTourStop(idx + 1), text: "Next →" }))),
    h("h3", { text: stop.title }),
    h("p", null, rich(stop.text)),
    h("p", { class: "muted small", text: `${where}${symbol && !sym ? " (function not found: showing the whole file)" : ""} · ← → keys move through the tour` }));
  $("#tour-note").hidden = false;
  markCurrent("#tour-list [data-tour]", (el) => Number(el.dataset.tour) === idx);
}

function markCurrent(selector, test) {
  for (const el of document.querySelectorAll(selector)) {
    if (test(el)) el.setAttribute("aria-current", "true");
    else el.removeAttribute("aria-current");
  }
}

/* ===================================================================== cluster view */

let clusterTimer = null;
let clusterBusy = false;

async function pollCluster() {
  clearTimeout(clusterTimer);
  if (!clusterBusy) {
    clusterBusy = true;
    try {
      state.cluster = await api("/api/cluster");
    } catch (e) {
      state.cluster = { reachable: false, boss: state.info ? state.info.boss : "", error: e.message };
    }
    if (state.cluster.reachable && !state.wasReachable) browse(state.storagePath); // (re)connected
    state.wasReachable = state.cluster.reachable;
    try {
      renderPill();
      if (state.view === "cluster") {
        renderCluster();
        await refreshJob();
      }
    } finally {
      clusterBusy = false;
    }
  }
  const fast = state.view === "cluster" && document.visibilityState === "visible";
  clusterTimer = setTimeout(pollCluster, fast ? 1000 : 5000);
}

function renderPill() {
  const c = state.cluster;
  const pill = $("#cluster-pill");
  if (c.reachable) {
    const alive = c.workers.filter((w) => w.alive).length;
    $(".dot", pill).className = alive ? "dot good" : "dot";
    $(".pill-text", pill).textContent = `Cluster: ${plural(alive, "worker")}`;
  } else {
    $(".dot", pill).className = "dot bad";
    $(".pill-text", pill).textContent = "Cluster offline";
  }
  pill.title = `Boss at ${c.boss || "?"}`;
}

function renderCluster() {
  const c = state.cluster;
  const offline = $("#cluster-offline");
  offline.hidden = c.reachable;
  if (!c.reachable) {
    const up = cmdLine();
    up.set("docker compose up -d");
    const ready = cmdLine();
    ready.set(`${CLI} wait-ready`);
    offline.replaceChildren(
      h("h3", { text: `Can't reach the boss at ${c.boss}` }),
      h("p", null, rich("Start the cluster in a terminal (with Docker Desktop running), and this page connects on its own. The **Pipeline** and **Code** views work without it.")),
      up, ready);
    $("#workers").replaceChildren();
    $("#jobs").replaceChildren(h("p", { class: "empty", text: "No connection to the boss." }));
    $("#storage-list").replaceChildren(h("p", { class: "empty", text: "No connection to the boss." }));
    return;
  }
  $("#workers").replaceChildren(...[...c.workers].sort((a, b) => a.worker_id.localeCompare(b.worker_id, undefined, { numeric: true }))
    .map((w) => h("div", { class: `card worker${w.alive ? "" : " dead"}` },
      h("div", { class: "top" }, h("span", { class: `dot ${w.alive ? "good" : "bad"}` }), w.worker_id, h("span", { class: "state", text: w.alive ? "alive" : "dead" })),
      h("div", { class: "doing", text: w.current_attempt ? `running ${w.current_attempt}` : "idle" }),
      h("div", { class: "meta", text: `${plural(w.attempts_succeeded, "task")} done · seen ${Number(w.last_seen_ago).toFixed(1)} s ago` }))));
  if (!c.workers.length) $("#workers").append(h("p", { class: "muted", text: "No workers have contacted the boss yet." }));

  const jobs = [...c.jobs].reverse();
  if (jobs.length > state.jobCount || !jobs.some((j) => j.job_id === state.selectedJob)) {
    // A new job (from this page or a terminal), or the boss restarted: follow the newest.
    selectJob(jobs.length ? jobs[0].job_id : null);
  }
  state.jobCount = jobs.length;
  $("#jobs").replaceChildren(...(jobs.length ? jobs.map(jobRow) : [h("p", { class: "empty", text: "No jobs yet. Submit one here or from a terminal." })]));
}

const JOB_STATE = {
  JOB_QUEUED: ["queued", "", "○"],
  JOB_MAPPING: ["mapping", "running", "●"],
  JOB_REDUCING: ["reducing", "running", "●"],
  JOB_SUCCEEDED: ["succeeded", "good", "✓"],
  JOB_FAILED: ["failed", "bad", "✕"],
};
const finished = (j) => j.state === "JOB_SUCCEEDED" || j.state === "JOB_FAILED";
function stateBadge(st) {
  const [label, cls, icon] = JOB_STATE[st] || [st, "", "•"];
  return h("span", { class: `badge ${cls}` }, icon, label);
}
function progressBars(j) {
  const bar = (kind, done, total) => {
    const fill = h("span");
    fill.style.width = `${total ? (100 * done) / total : 0}%`;
    return h("div", { class: `bar ${kind}` }, fill);
  };
  return h("div", { class: "progress" },
    bar("map", j.maps_done, j.num_map_tasks), bar("reduce", j.reduces_done, j.num_reduce_tasks),
    h("span", { class: "t", text: `maps ${j.maps_done}/${j.num_map_tasks} · reduces ${j.reduces_done}/${j.num_reduce_tasks}` }));
}
function jobRow(j) {
  return h("button", { type: "button", class: "job-row", "aria-current": String(j.job_id === state.selectedJob), onclick: () => selectJob(j.job_id) },
    h("span", { class: "id", text: j.job_id }),
    h("span", { class: "name" }, j.job_name, " ", h("span", { class: "muted", text: `→ ${j.output_path}` })),
    stateBadge(j.state),
    progressBars(j),
    h("span", { class: "num muted", text: `${Number(j.elapsed).toFixed(1)} s` }));
}

function selectJob(id) {
  if (id === state.selectedJob) return;
  state.selectedJob = id;
  state.jobDetail = null;
  for (const row of document.querySelectorAll(".job-row")) {
    row.setAttribute("aria-current", String($(".id", row).textContent === id));
  }
  renderJobDetail();
  refreshJob();
}

async function refreshJob() {
  const id = state.selectedJob;
  if (!id) { renderJobDetail(); return; }
  if (state.jobDetail && state.jobDetail.job_id === id && finished(state.jobDetail)) return;
  try {
    const d = await api(`/api/job?${qs({ id })}`);
    if (state.selectedJob === id) {
      state.jobDetail = d;
      renderJobDetail();
    }
  } catch (e) {
    if (state.selectedJob === id) $("#job-detail").replaceChildren(h("p", { class: "muted", text: e.message }));
  }
}

function renderJobDetail() {
  const box = $("#job-detail");
  const d = state.jobDetail;
  if (!state.selectedJob) {
    box.replaceChildren(h("h3", { text: "Job details" }), h("p", { class: "muted", text: "Pick a job to see its task timeline." }));
    return;
  }
  if (!d) {
    box.replaceChildren(h("h3", { text: state.selectedJob }), h("p", { class: "muted", text: "Loading…" }));
    return;
  }
  const attempts = d.attempts || [];
  const backups = attempts.filter((a) => a.speculative);
  const wonBackups = backups.filter((a) => a.state === "ATTEMPT_SUCCEEDED").length;
  const lost = attempts.filter((a) => a.state === "ATTEMPT_LOST").length;
  const status = cmdLine();
  status.set(`${CLI} status ${d.job_id}`);
  const counters = Object.entries(d.counters || {});
  fill(box,
    h("div", { class: "detail-head" }, h("h3", { text: d.job_id }), h("span", { text: d.job_name }), stateBadge(d.state),
      h("span", { class: "muted num", text: `${Number(d.elapsed).toFixed(2)} s` })),
    h("div", { class: "facts" },
      h("span", null, h("strong", { text: d.input_path }), " → ", h("strong", { text: d.output_path })),
      h("span", { text: `maps ${d.maps_done}/${d.num_map_tasks}` }),
      h("span", { text: `reduces ${d.reduces_done}/${d.num_reduce_tasks}` }),
      h("span", { text: `combiner ${d.use_combiner ? "on" : "off"}` }),
      h("span", { text: `speculation ${d.speculative_execution ? "on" : "off"}` }),
      backups.length ? h("span", { text: `backups: ${backups.length} launched, ${wonBackups} finished first` }) : null,
      lost ? h("span", { text: `${plural(lost, "attempt")} lost on dead workers and re-run` }) : null),
    d.error ? h("pre", { class: "job-error", text: d.error }) : null,
    attempts.length ? [
      h("p", { class: "viz-title", text: "Task attempts by worker" }),
      gantt(d),
      ganttLegend(attempts),
      attemptsTable(d),
    ] : h("p", { class: "muted", text: "No task has started yet." }),
    counters.length ? [h("details", { open: true }, h("summary", { text: "Counters" }),
      h("div", { class: "counters" }, counters.map(([k, v]) => h("div", null, h("span", { text: k }), h("span", { text: num(v) })))))] : null,
    status);
}

function niceStep(span, count) {
  const raw = span / count;
  const mag = 10 ** Math.floor(Math.log10(raw));
  for (const m of [1, 2, 2.5, 5, 10]) if (raw <= m * mag) return m * mag;
  return 10 * mag;
}
const ATTEMPT_LABEL = {
  ATTEMPT_RUNNING: "running", ATTEMPT_SUCCEEDED: "succeeded", ATTEMPT_FAILED: "failed (code raised)",
  ATTEMPT_KILLED: "killed (not needed)", ATTEMPT_LOST: "lost (worker died)",
};

function gantt(d) {
  const attempts = d.attempts;
  const workers = [...new Set(attempts.map((a) => a.worker_id))].sort((a, b) => a.localeCompare(b, undefined, { numeric: true }));
  const endOf = (a) => (a.end > 0 ? a.end : Number(d.elapsed));
  const span = Math.max(0.05, Number(d.elapsed), ...attempts.map(endOf));
  const W = 800;
  const left = 86;
  const right = 14;
  const rowH = 30;
  const barH = 20;
  const top = 4;
  const axisH = 22;
  const H = top + workers.length * rowH + axisH;
  const x = (t) => left + (t / span) * (W - left - right);
  const svg = s("svg", { class: "gantt", viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": `Timeline of ${plural(attempts.length, "task attempt")} on ${plural(workers.length, "worker")}; the table below lists them all` });
  svg.append(s("defs", null, s("pattern", { id: "hatch", patternUnits: "userSpaceOnUse", width: 6, height: 6, patternTransform: "rotate(45)" },
    s("line", { class: "hatch-line", x1: 0, y1: 0, x2: 0, y2: 6 }))));
  const step = niceStep(span, 6);
  for (let t = 0; t <= span + 1e-9; t += step) {
    svg.append(s("line", { class: "grid", x1: x(t), x2: x(t), y1: top, y2: H - axisH + 4 }),
      s("text", { x: x(t), y: H - 6, "text-anchor": t === 0 ? "start" : "middle", text: `${Number(t.toFixed(2))} s` }));
  }
  workers.forEach((w, i) => {
    svg.append(s("text", { class: "strong", x: 0, y: top + i * rowH + rowH / 2 + 4, text: w }));
  });
  for (const a of attempts) {
    const row = workers.indexOf(a.worker_id);
    const kind = a.kind === "MAP" ? "map" : "reduce";
    const st = a.state.replace("ATTEMPT_", "").toLowerCase();
    const x0 = x(a.start);
    const w = Math.max(3, x(endOf(a)) - x0 - 2);
    const y = top + row * rowH + (rowH - barH) / 2;
    const label = `${kind[0]}${a.task_index}`;
    const g = s("g", { class: `bar ${kind} st-${st}`, tabindex: 0, "aria-label": `${a.attempt_id} on ${a.worker_id}: ${ATTEMPT_LABEL[a.state] || st}` },
      s("rect", { class: "body", x: x0, y, width: w, height: barH, rx: 4 }),
      a.speculative ? s("rect", { x: x0, y, width: w, height: barH, rx: 4, fill: "url(#hatch)" }) : null,
      w > label.length * 7 + 10 ? s("text", { x: x0 + 6, y: y + 14, text: label }) : null);
    withTip(g, () => [
      tipTitle(`${kind === "map" ? "Map" : "Reduce"} task ${a.task_index}${a.speculative ? " (backup copy)" : ""}`),
      tipRow(ATTEMPT_LABEL[a.state] || st, ""),
      tipRow(a.worker_id, "worker"),
      tipRow(`${Number(a.start).toFixed(2)}–${a.end > 0 ? `${Number(a.end).toFixed(2)} s` : "now"}`, a.end > 0 ? `(${(a.end - a.start).toFixed(2)} s)` : ""),
      tipRow(a.attempt_id, "attempt"),
      a.error ? h("div", { class: "tip-err", text: a.error.trim().split("\n").pop() }) : null,
    ].filter(Boolean));
    svg.append(g);
  }
  return svg;
}

function ganttLegend(attempts) {
  const has = (st) => attempts.some((a) => a.state === st);
  return h("div", { class: "legend" },
    h("span", null, h("span", { class: "sw k-map" }), "map"),
    h("span", null, h("span", { class: "sw k-reduce" }), "reduce"),
    attempts.some((a) => a.speculative) ? h("span", null, h("span", { class: "sw backup" }), "backup copy") : null,
    has("ATTEMPT_KILLED") ? h("span", null, h("span", { class: "sw killed" }), "killed (another copy won)") : null,
    has("ATTEMPT_LOST") ? h("span", null, h("span", { class: "sw lost" }), "✕ lost (worker died)") : null,
    has("ATTEMPT_FAILED") ? h("span", null, h("span", { class: "sw failed" }), "⚠ failed (code raised)") : null);
}

function attemptsTable(d) {
  return h("details", null, h("summary", { text: `Show all ${plural(d.attempts.length, "attempt")} as a table` }),
    h("div", { class: "scroll" }, h("table", null,
      h("thead", null, h("tr", null, ["attempt", "worker", "state", "start", "end", "note"].map((t, i) => h("th", { class: i === 3 || i === 4 ? "n" : null, text: t })))),
      h("tbody", null, d.attempts.map((a) => h("tr", null,
        h("td", { class: "mono", text: a.attempt_id }),
        h("td", { text: a.worker_id }),
        h("td", { text: a.state.replace("ATTEMPT_", "").toLowerCase() }),
        h("td", { class: "n", text: Number(a.start).toFixed(2) }),
        h("td", { class: "n", text: a.end > 0 ? Number(a.end).toFixed(2) : "–" }),
        h("td", { text: [a.speculative ? "backup" : "", a.error ? a.error.trim().split("\n").pop() : ""].filter(Boolean).join(" · ") })))))));
}

/* ---- forms */

function setupForms() {
  const submit = $("#submit-form");
  submit.elements.job.replaceChildren(...state.info.jobs.map((j) => h("option", { value: j, text: j })));
  submit.elements.job.value = state.info.jobs.find((j) => j.endsWith("/wordcount.py")) || state.info.jobs[0];
  const submitCmd = cmdLine();
  $(".cmd-slot", submit).append(submitCmd);
  const submitValues = () => {
    const f = submit.elements;
    return {
      input: f.input.value.trim(), output: f.output.value.trim(), job: f.job.value,
      maps: Number.parseInt(f.maps.value, 10) || 1, reduces: Number.parseInt(f.reduces.value, 10) || 1,
      combiner: f.combiner.checked, speculation: f.speculation.checked, overwrite: f.overwrite.checked,
    };
  };
  const updateSubmit = () => {
    const v = submitValues();
    submitCmd.set(`${CLI} submit --input ${arg(v.input)} --output ${arg(v.output)} --job ${v.job} --maps ${v.maps} --reduces ${v.reduces}`
      + `${v.overwrite ? " --overwrite" : ""}${v.combiner ? "" : " --no-combiner"}${v.speculation ? "" : " --no-speculation"}`);
  };
  submit.addEventListener("input", updateSubmit);
  submit.addEventListener("change", updateSubmit);
  updateSubmit();
  submit.addEventListener("submit", async (e) => {
    e.preventDefault();
    const out = $(".form-result", submit);
    out.className = "form-result";
    out.textContent = "Submitting…";
    try {
      const { job_id: id } = await api("/api/submit", submitValues());
      out.className = "form-result good";
      out.textContent = `Submitted ${id}.`;
      selectJob(id);
      pollCluster();
    } catch (err) {
      out.className = "form-result bad";
      out.textContent = err.message + (/already exists/.test(err.message) ? " Tick “Overwrite output” to replace it." : "");
    }
  });

  const upload = $("#upload-form");
  const uploadCmd = cmdLine();
  $(".cmd-slot", upload).append(uploadCmd);
  const updateUpload = () => uploadCmd.set(`${CLI} upload ${arg(upload.elements.local.value.trim())} ${arg(upload.elements.remote.value.trim())}`);
  upload.addEventListener("input", updateUpload);
  updateUpload();
  upload.addEventListener("submit", async (e) => {
    e.preventDefault();
    const out = $(".form-result", upload);
    out.className = "form-result";
    out.textContent = "Uploading…";
    try {
      const remote = upload.elements.remote.value.trim();
      const r = await api("/api/upload", { local: upload.elements.local.value.trim(), remote });
      out.className = "form-result good";
      out.textContent = `Uploaded ${plural(r.files, "file")}, ${bytes(r.bytes)} → ${remote}`;
      browse(state.storagePath);
    } catch (err) {
      out.className = "form-result bad";
      out.textContent = err.message;
    }
  });

  state.storageCmd = cmdLine();
  $("#storage .cmd-slot").append(state.storageCmd);
}

/* ---- storage browser and file preview */

async function browse(path) {
  state.storagePath = path;
  const parts = path ? path.split("/") : [];
  fill($("#storage-crumbs"),
    h("button", { type: "button", onclick: () => browse(""), text: "storage" }),
    parts.map((p, i) => ["/", h("button", { type: "button", onclick: () => browse(parts.slice(0, i + 1).join("/")), text: p })]));
  state.storageCmd.set(`${CLI} ls${path ? ` ${arg(path)}` : ""}`);
  const list = $("#storage-list");
  try {
    const { entries } = await api(`/api/ls?${qs({ path })}`);
    entries.sort((a, b) => (b.is_dir - a.is_dir) || a.path.localeCompare(b.path));
    list.replaceChildren(...(entries.length ? entries.map((e) => h("div", { class: "storage-row" },
      h("button", { type: "button", class: "name", text: basename(e.path) + (e.is_dir ? "/" : ""), title: e.path,
        onclick: () => (e.is_dir ? browse(e.path) : preview(e.path)) }),
      h("span", { class: "size", text: e.is_dir ? "" : bytes(e.size) }),
      e.is_dir ? h("button", { type: "button", class: "small", text: "View", title: "Print every file inside, like cat", onclick: () => preview(e.path) }) : null))
      : [h("p", { class: "empty", text: "Empty." })]));
  } catch (e) {
    list.replaceChildren(h("p", { class: "empty", text: e.message }));
  }
}

async function preview(path) {
  const box = $("#preview");
  box.hidden = false;
  const catCmd = cmdLine();
  catCmd.set(`${CLI} cat ${arg(path)}`);
  box.replaceChildren(h("div", { class: "preview-head" }, h("h3", { text: path })), h("p", { class: "muted", text: "Loading…" }));
  box.scrollIntoView({ behavior: "smooth", block: "nearest" });
  try {
    const { text, truncated } = await api(`/api/cat?${qs({ path })}`);
    const lines = text.split("\n").filter((l) => l !== "");
    const numeric = lines.length > 1 && lines.every((l) => Number.isFinite(Number(l.slice(l.lastIndexOf("\t") + 1))) && l.includes("\t"));
    const pre = h("pre", { class: "preview", text });
    let sorted = false;
    const sortBtn = numeric ? h("button", { type: "button", class: "ghost", text: "Sort by value" }) : null;
    if (sortBtn) {
      sortBtn.addEventListener("click", () => {
        sorted = !sorted;
        const value = (l) => Number(l.slice(l.lastIndexOf("\t") + 1));
        pre.textContent = sorted ? [...lines].sort((a, b) => value(b) - value(a)).join("\n") : text;
        sortBtn.textContent = sorted ? "Original order" : "Sort by value";
      });
    }
    box.replaceChildren(
      h("div", { class: "preview-head" }, h("h3", { text: path }),
        h("div", { class: "chips" }, sortBtn, h("button", { type: "button", class: "ghost", text: "Close", onclick: () => { box.hidden = true; } }))),
      h("p", { class: "muted small", text: `${plural(lines.length, "line")}${truncated ? " (only the first 256 KiB are shown)" : ""}` }),
      pre, catCmd);
  } catch (e) {
    box.replaceChildren(h("div", { class: "preview-head" }, h("h3", { text: path })), h("p", { class: "form-result bad", text: e.message }), catCmd);
  }
}

/* ===================================================================== start */

async function init() {
  setupTheme();
  setupDrawer();
  for (const btn of document.querySelectorAll(".tabs [data-view]")) {
    btn.addEventListener("click", () => { location.hash = btn.dataset.view; });
  }
  $("#cluster-pill").addEventListener("click", () => { location.hash = "cluster"; });
  addEventListener("hashchange", route);
  document.addEventListener("keydown", onKey);
  document.addEventListener("visibilitychange", () => { if (document.visibilityState === "visible") pollCluster(); });
  try {
    state.info = await api("/api/info");
  } catch (e) {
    $("#sim-error").textContent = `Couldn't reach the UI server: ${e.message}`;
    $("#sim-error").hidden = false;
    return;
  }
  setupPipeline();
  setupForms();
  renderJobDetail(); // the storage list loads once the boss answers (see pollCluster)
  route();
  pollCluster();
}

init();
