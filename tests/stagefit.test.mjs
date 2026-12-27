import test from "node:test";
import assert from "node:assert/strict";
import { parse, plan, makespan, sample } from "../stagefit/model.mjs";
const input = sample(),
  trace = parse(input);
const args = { slots: 4, rate: 1, tolerance: 10 };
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
