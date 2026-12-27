import { sample, parse, plan } from "./model.mjs";
const $ = (id) => document.getElementById(id);
let trace,
  view = "seconds",
  report,
  version = 0;
const duration = (s) =>
  s < 1
    ? Math.round(s * 1000) + "ms"
    : s < 60
      ? s.toFixed(1) + "s"
      : s < 3600
        ? Math.floor(s / 60) + "m " + Math.floor(s % 60) + "s"
        : (s / 3600).toFixed(2) + "h";
const money = (n) => (n > 0 && n < 0.01 ? "<$0.01" : "$" + n.toFixed(2));
function draw() {
  $("result").hidden = true;
  $("rows").replaceChildren();
  $("pct").textContent = $("tolerance").value + "%";
  try {
    report = plan(trace, {
      slots: $("slots").valueAsNumber,
      rate: $("rate").valueAsNumber,
      tolerance: $("tolerance").valueAsNumber,
    });
  } catch (e) {
    $("error").textContent = e.message;
    return;
  }
  $("error").textContent = "";
  $("result").hidden = false;
  const { options, pick, fastest } = report;
  $("pick").textContent = pick.workers + " ";
  const unit = document.createElement("span");
  unit.textContent = pick.workers === 1 ? "worker" : "workers";
  $("pick").append(unit);
  $("time").textContent = duration(pick.seconds);
  $("cost").textContent = money(pick.cost);
  $("why").textContent =
    "Fewest worker hours within " +
    $("tolerance").value +
    "% of the fastest time (" +
    duration(fastest) +
    ").";
  $("duration").setAttribute("aria-pressed", view === "seconds");
  $("money").setAttribute("aria-pressed", view === "cost");
  const ceiling = Math.max(0.000001, ...options.map((o) => o[view]));
  const read = (o) =>
    ($("readout").textContent =
      o.workers +
      (o.workers === 1 ? " worker" : " workers") +
      "  ·  " +
      duration(o.seconds) +
      "  ·  " +
      money(o.cost) +
      (o === pick ? "  ·  Suggested trial" : ""));
  $("chart").replaceChildren();
  for (const o of options) {
    const b = document.createElement("button"),
      bar = document.createElement("i");
    b.setAttribute(
      "aria-label",
      o.workers + " workers, " + duration(o.seconds) + ", " + money(o.cost),
    );
    b.onmouseenter = b.onfocus = b.onclick = () => read(o);
    b.onmouseleave = b.onblur = () => read(pick);
    if (o === pick) b.className = "best";
    bar.style.height = Math.max(2, (84 * o[view]) / ceiling) + "%";
    b.append(bar, String(o.workers));
    $("chart").append(b);
    const row = $("rows").insertRow();
    for (const value of [
      o.workers,
      duration(o.seconds),
      o.hours.toFixed(4),
      money(o.cost),
    ])
      row.insertCell().textContent = value;
  }
  read(pick);
}
function update(input, name) {
  trace = parse(input);
  $("origin").textContent = name;
  $("meta").textContent =
    trace.groups.length +
    " stages · " +
    trace.total.toLocaleString() +
    " tasks";
  const notes = [];
  if (trace.overlap)
    notes.push("Stages overlap. Serial replay may overstate elapsed time.");
  if (trace.spill)
    notes.push("Disk spill observed. Check memory before reducing capacity.");
  if (trace.failed || trace.repeats)
    notes.push(
      trace.failed +
        " unsuccessful and " +
        trace.repeats +
        " repeated attempts excluded.",
    );
  const skew = trace.groups.filter((g) => g.max > 3 * g.median);
  if (skew.length)
    notes.push(
      "Long task tail in stage " +
        skew
          .map((g) => g.id)
          .slice(0, 5)
          .join(", ") +
        ". Check partition skew before adding workers.",
    );
  $("warning").textContent = notes.join(" ");
  draw();
}
$("file").onchange = async (e) => {
  const file = e.target.files[0];
  if (!file) return;
  const request = ++version;
  try {
    if (file.size > 32 * 1024 * 1024)
      throw Error("Choose an uncompressed file under 32 MiB.");
    const text = await file.text();
    if (request === version) update(text, "Local log");
  } catch (err) {
    if (request === version)
      $("error").textContent = err.message + " Previous results unchanged.";
  } finally {
    e.target.value = "";
  }
};
$("load").onclick = () => $("file").click();
$("reset").onclick = () => {
  version++;
  update(sample(), "Synthetic sample");
};
for (const id of ["slots", "rate", "tolerance"]) $(id).oninput = draw;
$("duration").onclick = () => {
  view = "seconds";
  draw();
};
$("money").onclick = () => {
  view = "cost";
  draw();
};
$("csv").onclick = () => {
  const csv = [
    "workers,task_seconds,worker_hours,worker_cost_usd,slots_per_worker,usd_per_hour,tolerance_pct,suggested",
    ...report.options.map((o) =>
      [
        o.workers,
        o.seconds,
        o.hours,
        o.cost,
        $("slots").valueAsNumber,
        $("rate").valueAsNumber,
        $("tolerance").valueAsNumber,
        o === report.pick,
      ].join(","),
    ),
  ].join("\n");
  const a = document.createElement("a");
  a.download = "stagefit.csv";
  a.href = URL.createObjectURL(new Blob([csv], { type: "text/csv" }));
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
};
if (location.protocol === "chrome-extension:") $("install").hidden = true;
document.querySelector('a[href="#method"]').onclick = () =>
  ($("method").open = true);
update(sample(), "Synthetic sample");
