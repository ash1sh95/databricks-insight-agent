import fs from "node:fs";
import { makespan } from "../../stagefit/model.mjs";
const median = (values) => {
  const sorted = values.slice().sort((a, b) => a - b);
  return (sorted[1] + sorted[2]) / 2;
};
const load = (n) =>
  JSON.parse(
    fs.readFileSync(new URL("./local-" + n + ".json", import.meta.url)),
  );
const source = load(2);
console.log("| Local slots | Predicted ms | Measured ms | Absolute error |");
console.log("|---:|---:|---:|---:|");
for (const slots of [1, 2, 4]) {
  const observed = median(
    load(slots).map((pairs) => Math.max(...pairs.map((p) => p[1]))),
  );
  const estimated = median(
    source.map((pairs) =>
      makespan(
        pairs.map(([a, b]) => b - a),
        slots,
      ),
    ),
  );
  console.log(
    "| " +
      slots +
      " | " +
      estimated +
      " | " +
      observed +
      " | " +
      ((100 * Math.abs(estimated - observed)) / observed).toFixed(1) +
      "% |",
  );
}
