import { sample, parse, plan, makespan, counts, hourly } from "./model.mjs";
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
  $("breakdown").hidden = true;
  $("confidence").hidden = true;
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
  $("breakdown").hidden = false;
  const { options, pick, fastest } = report;
  if ($("origin").textContent === "Local log") {
    const proposed = pick.workers * $("slots").valueAsNumber;
    $("confidence").hidden = false;
    $("confidence").textContent =
      "Observed peak: " +
      trace.peak +
      " concurrent tasks. Trial capacity: " +
      proposed +
      " slots. " +
      (proposed !== trace.peak
        ? "This changes concurrency. Task durations can shift substantially; validate on a real run."
        : "Peak task count is not a measurement of available cores. Validate on a real run.");
  }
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
    b.onmouseenter = b.onfocus = () => read(o);
    b.onclick = () => {
      $("baseline").value = String(o.workers);
      compare();
      read(o);
    };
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
  compare();
  const stages = trace.groups
    .map((g) => ({
      id: g.id,
      seconds: makespan(g.times, pick.workers * $("slots").valueAsNumber),
      tasks: g.times.length,
    }))
    .sort((a, b) => b.seconds - a.seconds);
  $("stages").replaceChildren();
  $("bottleneck").textContent =
    "Stage " +
    stages[0].id +
    " accounts for " +
    Math.round((100 * stages[0].seconds) / pick.seconds) +
    "% of modeled task time at " +
    pick.workers +
    " workers. Showing the longest " +
    Math.min(8, stages.length) +
    " stages.";
  for (const s of stages.slice(0, 8)) {
    const line = document.createElement("div"),
      bar = document.createElement("meter");
    bar.max = stages[0].seconds;
    bar.value = s.seconds;
    bar.setAttribute("aria-label", "Stage " + s.id + " relative duration");
    line.append(
      "Stage " + s.id,
      bar,
      duration(s.seconds) + " · " + s.tasks + " tasks",
    );
    $("stages").append(line);
  }
}
function compare() {
  const base = report.options.find(
    (o) => o.workers === Number($("baseline").value),
  );
  const trial = report.pick;
  const delta = (x, y, a, b) =>
    Math.abs(x - y) < 1e-8
      ? "unchanged"
      : Math.abs((x / y - 1) * 100).toFixed(1) + "% " + (x < y ? a : b);
  $("difference").textContent =
    base === trial
      ? "This is the suggested trial."
      : "Trial: time " +
        delta(trial.seconds, base.seconds, "shorter", "longer") +
        " · cost " +
        delta(trial.cost, base.cost, "lower", "higher");
  for (const b of $("chart").children)
    b.setAttribute(
      "aria-pressed",
      String(b.textContent === String(base.workers)),
    );
}
for (const n of counts)
  $("baseline").add(
    new Option(n + (n === 1 ? " worker" : " workers"), String(n)),
  );
$("baseline").value = "48";
$("baseline").onchange = compare;
function update(input, name) {
  trace = typeof input === "string" ? parse(input) : input;
  $("reset").hidden = name === "Synthetic sample";
  $("origin").textContent = name;
  $("meta").textContent =
    trace.groups.length +
    " stages · " +
    trace.total.toLocaleString() +
    " tasks";
  const notes = [];
  if (trace.partial && name === "Local log")
    notes.push(
      "Application boundaries missing. Estimates may cover only part of the job.",
    );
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
let reader;
function stopReading() {
  version++;
  reader?.terminate();
  $("load").textContent = "↑  Open event log";
}
$("file").onchange = (e) => {
  const file = e.target.files[0];
  if (!file) return;
  stopReading();
  if (!$("tour").hidden) leave();
  const request = version;
  $("load").textContent = "Reading locally…";
  e.target.value = "";
  const done = ({ data }) => {
    if (request !== version) return;
    stopReading();
    if (data.error)
      $("error").textContent = data.error + " Previous results unchanged.";
    else update(data.trace, "Local log");
  };
  reader = new Worker("./read.mjs", { type: "module" });
  reader.onmessage = done;
  reader.onerror = () => done({ data: { error: "Unable to read this file." } });
  reader.postMessage(file);
};
$("load").onclick = () => $("file").click();
$("reset").onclick = () => {
  stopReading();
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
function sum() {
  try {
    const rate = hourly(
      ...["vm", "units", "unitprice"].map((id) => $(id).valueAsNumber),
    );
    $("sum").textContent = "$" + rate + " per worker hour";
    $("apply").disabled = false;
    return rate;
  } catch (err) {
    $("sum").textContent = err.message;
    $("apply").disabled = true;
  }
}
$("buildprice").onclick = () => {
  sum();
  $("pricing").showModal();
};
$("priceForm").oninput = sum;
$("cancel").onclick = () => $("pricing").close();
$("priceForm").onsubmit = (e) => {
  e.preventDefault();
  const rate = sum();
  if (rate === undefined) return;
  $("rate").value = rate;
  $("pricing").close();
  draw();
};
const lessons = [
  [
    "Start with a 48-worker run",
    "On this synthetic workload the fastest tested time is 4m 49s. With no extra time allowed, 48 workers beat 64 on cost.",
    0,
    "seconds",
  ],
  [
    "Trade 25 seconds for fewer workers",
    "A 10% allowance brings the trial down to 32 workers. The chart highlights it in dark green.",
    10,
    "seconds",
  ],
  [
    "Compare the worker bill",
    "At 30% allowance, 12 workers cost $1.47 instead of $4.62. That’s modeled worker cost, not a measured saving.",
    30,
    "cost",
  ],
  [
    "Inspect the bottleneck",
    "Stage 1 dominates this trial. More workers cannot shorten its longest task. Inspect skew before testing the new size on real infrastructure.",
    30,
    "cost",
  ],
];
let lesson = 0,
  saved;
function showStep(i) {
  lesson = i;
  const [title, description, allowance, metric] = lessons[i];
  $("tour").hidden = false;
  document.body.classList.add("touring");
  document.body.classList.toggle("final-step", i === 3);
  document.querySelector("aside").inert = true;
  $("baseline").disabled = true;
  document.querySelector(".panel").inert = true;
  $("step").textContent = "GUIDED DEMO  /  0" + (i + 1) + " OF 04";
  $("lesson").textContent = title;
  $("context").textContent = description;
  $("next").textContent = i === 3 ? "Finish" : "Next →";
  $("baseline").value = "48";
  $("slots").value = "4";
  $("rate").value = "1.20";
  $("tolerance").value = allowance;
  view = metric;
  $("breakdown").open = i === 3;
  update(sample(), "Synthetic sample");
  window.scrollTo(0, 0);
}
function leave() {
  $("tour").hidden = true;
  document.body.classList.remove("touring", "final-step");
  document.querySelector("aside").inert = false;
  $("baseline").disabled = false;
  document.querySelector(".panel").inert = false;
  if (location.hash === "#demo")
    history.replaceState(null, "", location.pathname + location.search);
  $("breakdown").open = false;
  if (saved) {
    for (const [id, v] of Object.entries(saved.fields)) $(id).value = v;
    view = saved.view;
    update(saved.trace, saved.name);
    saved = null;
  }
  $("demo").focus({ preventScroll: true });
  window.scrollTo(0, 0);
}
$("demo").onclick = () => {
  stopReading();
  if ($("tour").hidden)
    saved = {
      trace,
      name: $("origin").textContent,
      view,
      fields: Object.fromEntries(
        ["slots", "rate", "baseline", "tolerance"].map((id) => [
          id,
          $(id).value,
        ]),
      ),
    };
  showStep(0);
  $("next").focus({ preventScroll: true });
};
$("next").onclick = () => (lesson === 3 ? leave() : showStep(lesson + 1));
$("exit").onclick = leave;
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape" && !$("pricing").open && !$("tour").hidden) leave();
});
update(sample(), "Synthetic sample");
if (location.hash === "#demo") $("demo").click();
