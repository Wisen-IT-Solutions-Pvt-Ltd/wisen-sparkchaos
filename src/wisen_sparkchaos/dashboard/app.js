"use strict";
// All text is inserted with textContent, never as HTML: names and errors come from recorded experiments.
const main = document.getElementById("main");
let token = "", timer = null, generation = 0;

(function readToken() {
  const m = location.hash.match(/token=([\w-]+)/);
  if (m) { sessionStorage.setItem("token", m[1]); history.replaceState(null, "", "#/overview"); }
  token = sessionStorage.getItem("token") || "";
})();

function el(tag, attrs, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k.startsWith("on")) node.addEventListener(k.slice(2), v); else node.setAttribute(k, v);
  }
  for (const c of children.flat()) if (c !== null && c !== undefined) node.append(c instanceof Node ? c : String(c));
  return node;
}
async function api(path, body) {
  const opts = { headers: { "X-Sparkchaos-Token": token } };
  if (body !== undefined) { opts.method = "POST"; opts.body = JSON.stringify(body); opts.headers["Content-Type"] = "application/json"; }
  const r = await fetch("api/" + path, opts);
  const data = await r.json();
  if (!r.ok) throw new Error(typeof data.detail === "string" ? data.detail : "request failed");
  return data;
}
const state = (v) => el("span", { class: String(v || "") }, String(v ?? "-").replaceAll("_", " "));
const show = (v) => v === null || v === undefined ? "not measured" : v === true ? "yes" : v === false ? "no"
  : typeof v === "number" ? String(Math.round(v * 1000) / 1000) : typeof v === "object" ? JSON.stringify(v) : String(v);
function table(columns, rows, empty) {
  if (!rows.length) return el("p", { class: "muted" }, empty || "Nothing recorded.");
  return el("div", { class: "wrap" }, el("table", {}, el("thead", {}, el("tr", {}, columns.map((c) => el("th", {}, c)))),
    el("tbody", {}, rows.map((r) => el("tr", {}, r.map((c) => el("td", {}, c)))))));
}
const link = (id, text) => el("a", { href: "#/experiment/" + encodeURIComponent(id) }, text || id);
const facts = (pairs) => el("div", { class: "facts" }, pairs.map(([k, v]) => el("div", {}, el("b", {}, v), el("span", { class: "muted" }, k))));

const pages = {
  async overview() {
    const d = await api("overview"), s = d.score;
    return [el("h2", {}, "Reliability overview"),
      facts([["resilience score", s.overall === null ? "none" : show(s.overall)], ["categories tested", Math.round(s.coverage * 100) + "%"],
        ["passed", d.counts.passed], ["failed", d.counts.failed], ["inconclusive", d.counts.inconclusive]]),
      d.open_cleanup.length ? el("p", { class: "error" }, "Cleanup is open for ", d.open_cleanup.map((i) => link(i)), ". New experiments are blocked.") : null,
      el("h3", {}, "Active experiments"),
      table(["Experiment", "Phase", ""], d.active.map((r) => [link(r.id, r.name), state(r.phase), stopButton(r.id)]), "No experiment is running."),
      el("h3", {}, "Risks"),
      table(["Severity", "Risk", "Mitigation"], d.risks.map((r) => [state(r.severity), r.description, r.mitigation]), "No risk was found in the recorded experiments."),
      el("h3", {}, "Score by category"),
      table(["Category", "Score", "Passed", "Failed", "Not measured", "Confidence"], s.categories.map((c) => [c.category.replaceAll("_", " "),
        c.score === null ? el("span", { class: "muted" }, "untested") : show(c.score), c.passed.length, c.failed.length, c.not_measured.length, c.confidence])),
      el("p", { class: "muted" }, s.method)];
  },
  async experiments(_, query) {
    const text = query.get("text") || "", verdict = query.get("verdict") || "";
    const rows = await api("experiments?" + new URLSearchParams({ text, verdict }));
    const input = el("input", { type: "search", "aria-label": "Search", placeholder: "Search names and results", value: text });
    const select = el("select", { "aria-label": "Verdict" }, ["", "passed", "failed", "inconclusive"].map((v) => {
      const o = el("option", { value: v }, v || "any verdict"); if (v === verdict) o.selected = true; return o; }));
    const go = (e) => { e.preventDefault(); location.hash = "#/experiments?" + new URLSearchParams({ text: input.value, verdict: select.value }); };
    return [el("h2", {}, "Experiments"), el("form", { onsubmit: go }, input, select, el("button", {}, "Search")),
      table(["Experiment", "Verdict", "Phase", "Started", "Tags"], rows.map((r) => [link(r.id, r.name), state(r.verdict), state(r.phase), r.created_at, r.tags.join(", ")]))];
  },
  async experiment(id) {
    const d = await api("experiments/" + id), r = d.result, s = d.status;
    const life = [el("h3", {}, "Lifecycle"), table(["Time", "Phase", "Reason"], s.transitions.map((t) => [t.at, state(t.phase), t.reason]))];
    if (!r) return [el("h2", {}, s.name, ": ", state(s.phase)), stopButton(s.id), ...life];
    const box = el("div", {}), search = el("input", { type: "search", "aria-label": "Search evidence", placeholder: "Search evidence" });
    const load = async (e) => { if (e) e.preventDefault();
      const ev = await api("experiments/" + id + "/evidence?" + new URLSearchParams({ text: search.value }));
      box.replaceChildren(table(["Time", "Type", "Source", "Summary"], ev.map((x) => [x.event_time || x.collected_at, x.source_type.replaceAll("_", " "), x.source, x.summary]))); };
    await load();
    return [el("h2", {}, r.name, ": ", state(r.verdict)), el("p", { class: "muted" }, r.id, ", procedure ", state(r.phase), r.reason ? ": " + r.reason : ""),
      el("h3", {}, "Hypotheses"), table(["Hypothesis", "Outcome", "Expected", "Observed", "Note"], r.hypotheses.map((h) => [h.name, state(h.outcome), h.expected, h.observed, h.reason])),
      el("h3", {}, "Findings"), table(["Severity", "Finding", "What to do"], r.findings.map((f) => [state(f.severity), f.rule_id + " " + f.name + ": " + f.message, f.remediation]), "No finding."),
      el("h3", {}, "Runs"), table(["Run", "Result", "Seconds", "Failed tasks", "Error"], r.runs.map((x) => [x.role + " " + x.index, state(x.completed ? "completed" : "failed"), show(x.duration_seconds), x.spark.failed_tasks ?? "-", x.error_type ? x.error_type + (x.error_injected ? " (injected)" : "") : ""])),
      el("h3", {}, "Recovery and other metrics"), table(["Metric", "Value", "Note"], Object.entries(r.metrics).filter(([, m]) => m.value !== null || m.note).map(([k, m]) => [k, show(m.value) + " " + m.unit, m.note])),
      el("h3", {}, "Failure propagation"), table(["From", "Relation", "To", "Basis"], d.propagation.edges.map((e) => [e.from, e.relation, e.to, e.basis])),
      el("h3", {}, "Blast radius"), table(["Dimension", "Planned", "Observed"], Object.entries(r.blast_radius_planned).filter(([k, v]) => v || r.blast_radius_observed[k]).map(([k, v]) => [k.replaceAll("_", " "), show(v), r.blast_radius_observed[k] ?? "-"])),
      el("h3", {}, "Cleanup"), table(["Action", "Target", "Verified"], r.cleanup.actions.map((a) => [a.kind.replaceAll("_", " "), a.target, show(a.verified)])),
      ...life, el("h3", {}, "Evidence"), el("form", { onsubmit: load }, search, el("button", {}, "Search")), box];
  },
  async check() {
    const area = el("textarea", { "aria-label": "Experiment definition", spellcheck: "false" }), out = el("div", {});
    area.value = "experiment:\n  name: my-experiment\nworkload:\n  reference: my_workload\nhypothesis:\n  job_completes: true\nfault:\n  type: task_failure\n";
    const run = async (e) => { e.preventDefault();
      try { const p = await api("check", { definition: area.value });
        out.replaceChildren(el("h3", {}, p.safe ? "All safety checks passed" : "Rejected by the safety checks"),
          table(["Check", "Result", "Detail"], p.checks.map((c) => [c.id, state(c.passed ? "passed" : "failed"), c.message])),
          el("h3", {}, "Targets"), table(["Target"], p.targets.map((t) => [t]), "None"),
          el("h3", {}, "Planned blast radius"), table(["Dimension", "At most"], Object.entries(p.blast_radius).filter(([, v]) => v).map(([k, v]) => [k.replaceAll("_", " "), show(v)])));
      } catch (err) { out.replaceChildren(el("p", { class: "error" }, err.message)); } };
    return [el("h2", {}, "Check a plan"), el("p", { class: "muted" }, "Validates a definition and shows its blast radius. Experiments are started from Python or the command line only."),
      el("form", { onsubmit: run }, area, el("button", {}, "Check")), out];
  },
  async catalog() {
    const d = await api("catalog");
    return [el("h2", {}, "Scenarios"), table(["Scenario", "Category", "Purpose", "Instrumentation"], d.scenarios.map((s) => [s.id, s.category, s.purpose, s.instrumentation])),
      el("h3", {}, "Fault types"), table(["Type", "Category", "Mechanism", "Fidelity"], d.faults.map((f) => [f.type, f.category, f.mechanism, f.fidelity]))];
  },
  async safety() {
    const d = await api("safety");
    return [el("h2", {}, "Safety policy"), table(["Setting", "Value"], Object.entries(d.policy).map(([k, v]) => [k, show(v)])),
      el("h3", {}, "Audit trail"), table(["Time", "Event", "Subject", "Detail"], d.audit.map((a) => [a.at, a.event, a.subject, a.detail]))];
  },
};
function stopButton(id) {
  return el("button", { class: "stop", onclick: async (e) => { e.target.disabled = true;
    try { const r = await api("experiments/" + id + "/abort", {}); e.target.textContent = r.requested ? "Stop requested" : "Already ended"; }
    catch (err) { e.target.textContent = err.message; } } }, "Stop experiment");
}
async function route() {
  const mine = ++generation;
  clearTimeout(timer);
  const [path, search] = location.hash.replace(/^#\/?/, "").split("?"), [name, arg] = path.split("/");
  const page = pages[name] ? name : "overview";
  for (const a of document.querySelectorAll("#nav a")) a.classList.toggle("on", a.getAttribute("href") === "#/" + page || (page === "experiment" && a.getAttribute("href") === "#/experiments"));
  let content;
  try { content = await pages[page](arg, new URLSearchParams(search || "")); } catch (err) { content = [el("p", { class: "error" }, err.message)]; }
  if (mine !== generation) return;
  main.replaceChildren(...content.filter(Boolean));
  if (page === "overview") timer = setTimeout(route, 5000);
}
addEventListener("hashchange", route);
route();
