import test from "node:test";
import assert from "node:assert/strict";
import {
  parse,
  plan,
  makespan,
  sample,
  hourly,
  readLog,
} from "../stagefit/model.mjs";
import { gzipSync } from "node:zlib";
const input = sample(),
  trace = parse(input);
const args = { slots: 4, rate: 1, tolerance: 10 };
test("pricing", () => {
  assert.equal(hourly(0.8, 2, 0.2), 1.2);
  assert.equal(hourly(0, 0, 0), 0);
  for (const x of [NaN, -1, Infinity, 11000])
    assert.throws(() => hourly(0, 1, x));
});
test("plain and gzip logs yield the same task timings", async () => {
  for (const data of [input, gzipSync(input)])
    assert.deepEqual(parse(await readLog(new Blob([data]))), trace);
});
test("gzip expansion limit", async () => {
  await assert.rejects(readLog(new Blob([gzipSync(input)]), 5000), /Expanded/);
});
test("compressed input limit", async () => {
  await assert.rejects(readLog(new Blob([input]), 1), /larger/);
});
test("invalid gzip rejected", async () => {
  await assert.rejects(readLog(new Blob([new Uint8Array([31, 139, 8])])));
});
test("reject joined applications", () => {
  const start = JSON.stringify({ Event: "SparkListenerApplicationStart" });
  assert.throws(() => parse([start, input, start].join("\n")), /More than one/);
});
test("peak concurrency excludes nonoverlapping tasks", () => {
  const make = (i, a, b) =>
    JSON.stringify({
      Event: "SparkListenerTaskEnd",
      "Task End Reason": { Reason: "Success" },
      "Stage ID": 2,
      "Task Info": { Index: i, "Launch Time": a, "Finish Time": b },
    });
  const r = parse([make(0, 0, 10), make(1, 10, 30)].join("\n"));
  assert.equal(r.peak, 1);
  assert.equal(r.groups[0].median, 0.015);
  assert.equal(r.partial, true);
});
test("guided demo matches engine", () => {
  for (const [tolerance, workers, price] of [
    [0, 48, "4.62"],
    [10, 32, "3.35"],
    [30, 12, "1.47"],
  ]) {
    const p = plan(trace, { slots: 4, rate: 1.2, tolerance }).pick;
    assert.equal(p.workers, workers);
    assert.equal(p.cost.toFixed(2), price);
  }
});
test("fixture", () => {
  assert.equal(trace.total, 316);
  assert.equal(trace.groups.length, 4);
  assert.equal(trace.overlap, false);
});
test("uneven task costs", () => assert.equal(makespan([5, 2, 1, 10], 2), 13));
test("parallel floor", () => assert.equal(makespan([5, 2, 8], 100), 8));
test("heap agrees with independent scan", () => {
  for (let slots = 1; slots <= 32; slots++) {
    const times = Array.from({ length: 300 }, (_, i) => (i * 17) % 41);
    const ends = Array(slots).fill(0);
    for (const t of times) ends[ends.indexOf(Math.min(...ends))] += t;
    assert.equal(makespan(times, slots), Math.max(...ends));
  }
});
test("invalid log", () => {
  for (const v of ["{}", "not json", ""]) assert.throws(() => parse(v));
});
test("duplicate attempts", () => {
  const r = parse(input + "\n" + input);
  assert.equal(r.repeats, 316);
  assert.equal(r.total, 316);
});
test("earliest success wins", () => {
  let e = JSON.parse(input.split("\n")[0]);
  e["Task Info"]["Finish Time"] = 12;
  assert.equal(
    parse(input + "\n" + JSON.stringify(e)).groups[0].times[0],
    0.012,
  );
});
test("failed attempts excluded", () =>
  assert.equal(
    parse(input + "\n" + JSON.stringify({ Event: "SparkListenerTaskEnd" }))
      .failed,
    1,
  ));
test("zero slack", () => {
  let p = plan(trace, { ...args, tolerance: 0 });
  assert.equal(p.pick.seconds, p.fastest);
});
test("price scales cost, not time", () => {
  let a = plan(trace, args),
    b = plan(trace, { ...args, rate: 3 });
  assert.equal(a.pick.seconds, b.pick.seconds);
  assert.ok(Math.abs(a.pick.cost * 3 - b.pick.cost) < 1e-9);
});
test("lowest worker hours inside threshold", () => {
  let p = plan(trace, args);
  assert.ok(p.pick.seconds <= p.limit);
  assert.ok(
    p.options.every((o) => o.seconds > p.limit || o.hours >= p.pick.hours),
  );
});
test("bad settings rejected", () => {
  for (let slots of [0, -1, 1.5, 129])
    assert.throws(() => plan(trace, { ...args, slots }));
});
