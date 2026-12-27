// Pure scheduling model. Retain timings and spill counters, never the original log.
export const counts = [1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64];
const integer = (n) => Number.isSafeInteger(n) && n >= 0;
export function parse(text) {
  const stages = new Map();
  let failed = 0,
    repeats = 0,
    spill = 0,
    total = 0;
  for (const [i, line] of text.split(/\r?\n/).entries()) {
    if (!line.trim()) continue;
    let e;
    try {
      e = JSON.parse(line);
    } catch {
      throw Error(
        "Invalid JSON on line " +
          (i + 1) +
          ". Use an uncompressed Spark event log.",
      );
    }
    if (e?.Event !== "SparkListenerTaskEnd") continue;
    if (e["Task End Reason"]?.Reason !== "Success") {
      failed++;
      continue;
    }
    const t = e["Task Info"],
      id = e["Stage ID"],
      idx = t?.Index,
      start = t?.["Launch Time"],
      end = t?.["Finish Time"];
    if (![id, idx, start, end].every(integer) || end < start)
      throw Error("Invalid task timing or identifier on line " + (i + 1));
    if (!stages.has(id)) stages.set(id, new Map());
    const group = stages.get(id),
      last = group.get(idx);
    if (last) {
      repeats++;
      if (last.end <= end) continue;
    }
    const disk = e["Task Metrics"]?.["Disk Bytes Spilled"] ?? 0;
    if (!integer(disk)) throw Error("Invalid spill value on line " + (i + 1));
    spill += disk - (last?.disk ?? 0);
    if (!last && ++total > 150000)
      throw Error("Use a smaller log with at most 150,000 successful tasks.");
    group.set(idx, { start, end, disk });
  }
  if (!total) throw Error("No successful SparkListenerTaskEnd events found.");
  const intervals = [];
  const groups = [...stages].map(([id, tasks]) => {
    const rows = [...tasks.values()].sort((a, b) => a.start - b.start);
    const end = rows.reduce((v, r) => Math.max(v, r.end), 0);
    intervals.push([rows[0].start, end]);
    const times = rows.map((r) => (r.end - r.start) / 1000);
    const sorted = times.slice().sort((a, b) => a - b);
    return {
      id,
      times,
      max: sorted.at(-1),
      median: sorted[Math.floor(sorted.length / 2)],
    };
  });
  if (!groups.some((g) => g.max > 0))
    throw Error("All tasks have zero duration.");
  intervals.sort((a, b) => a[0] - b[0]);
  return {
    groups,
    total,
    failed,
    repeats,
    spill,
    overlap: intervals.some(
      ([start], i) => i > 0 && start < intervals[i - 1][1],
    ),
  };
}

export function makespan(times, slots) {
  if (!Number.isInteger(slots) || slots < 1) throw Error("Invalid task slots");
  // Min-heap of next free times; each observed task goes to the first free slot.
  const heap = Array(Math.min(times.length, slots)).fill(0);
  let max = 0;
  for (const time of times) {
    const until = heap[0] + time;
    max = Math.max(max, until);
    let i = 0;
    while (2 * i + 1 < heap.length) {
      let child = 2 * i + 1;
      if (child + 1 < heap.length && heap[child + 1] < heap[child]) child++;
      if (heap[child] >= until) break;
      heap[i] = heap[child];
      i = child;
    }
    heap[i] = until;
  }
  return max;
}

export function plan(trace, { slots, rate, tolerance }) {
  if (
    !Number.isInteger(slots) ||
    slots < 1 ||
    slots > 128 ||
    !Number.isFinite(rate) ||
    rate < 0 ||
    rate > 10000 ||
    !Number.isFinite(tolerance) ||
    tolerance < 0 ||
    tolerance > 100
  )
    throw Error("Check the slot, price and tolerance inputs.");
  const options = counts.map((workers) => {
    const seconds = trace.groups.reduce(
      (sum, g) => sum + makespan(g.times, slots * workers),
      0,
    );
    return {
      workers,
      seconds,
      hours: (seconds * workers) / 3600,
      cost: (seconds * workers * rate) / 3600,
    };
  });
  const fastest = Math.min(...options.map((r) => r.seconds));
  const limit = fastest * (1 + tolerance / 100);
  const pick = options
    .filter((r) => r.seconds <= limit)
    .sort((a, b) => a.hours - b.hours || a.workers - b.workers)[0];
  return { options, fastest, limit, pick };
}

export function sample() {
  const lines = [];
  let start = 0;
  for (const [stage, n, base] of [
    [0, 160, 23],
    [1, 96, 48],
    [2, 48, 34],
    [3, 12, 22],
  ]) {
    for (let i = 0; i < n; i++) {
      const duration =
        (base + ((i * 17) % 11) + (stage === 1 && i === 12 ? 126 : 0)) * 1000;
      lines.push(
        JSON.stringify({
          Event: "SparkListenerTaskEnd",
          "Stage ID": stage,
          "Task End Reason": { Reason: "Success" },
          "Task Info": {
            Index: i,
            "Launch Time": start + i,
            "Finish Time": start + i + duration,
          },
        }),
      );
    }
    start += 300000;
  }
  return lines.join("\n");
}
