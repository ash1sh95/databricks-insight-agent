# Stagefit

[Run in your browser](https://ash1sh95.github.io/stagefit/) or [download the Chrome extension](https://ash1sh95.github.io/stagefit/Stagefit.zip). No account, warehouse, remote scripts, telemetry or model calls.

## Local install

1. Unzip Stagefit.zip. Go to chrome://extensions and enable Developer mode.
2. Select **Load unpacked** and choose the directory containing manifest.json.
3. Click the extension's toolbar icon. A local tab opens with synthetic data. Use **Open event log** to replace it.

Alternatively, from the repository root run `python -m http.server 8080 --directory stagefit` and open localhost:8080. The extension and hosted app use the same estimator. No host or tab-reading permissions are requested. Use the unpacked build for sensitive environments after reviewing the code and your organization's policy.

## Inputs

One plain or gzip-compressed [Spark listener event log](https://github.com/apache/spark/blob/master/core/src/main/scala/org/apache/spark/util/JsonProtocol.scala) as JSON Lines, up to 32 MiB before and after decompression and 150,000 distinct successful tasks. The default trace is synthetic. For a public smoke check, save the [Apache Spark sample](https://raw.githubusercontent.com/apache/spark/master/core/src/test/resources/spark-events/app-20200706201101-0003) locally and open it in Stagefit. Expect 48 tasks in three stages. This checks parsing, not prediction quality.

Use **task slots**, not simply vCPUs. Supply your own effective hourly worker price, including platform charges as applicable. The displayed default is fictional. No driver cost is included.

## Algorithm

The [guided demo](https://ash1sh95.github.io/stagefit/#demo) uses the synthetic fixture. Exit or finish to restore your prior data. Price per worker hour = compute per hour + DBU per hour × USD per DBU. Do not add compute twice if a quote is already all-inclusive. Prices are manual inputs, not live cloud quotes. Zero cost is allowed; selection still minimizes worker hours.

Keep the first successful completion per stage ID and task index. For each stage sort its task durations by observed launch time, then assign each to the next available slot with a min-heap. Add the simulated stage makespans. For each worker count W, modeled worker hours = W × modeled seconds / 3600. Select the smallest worker-hour total within the specified percentage of the fastest tested time, breaking ties toward fewer workers. The time allowance is relative, not an SLA.

Time complexity after sorting is O(K × N × log S) for K tested counts, N tasks and at most S active slots. The export includes assumptions, modeled results and selection, not original events. The browser reads the entire file into memory.

## Limits and validation plan

Read the [recorded local benchmark](../benchmarks/stagefit/README.md) before using the recommendation. The peak is a count of overlapping successful task intervals, not allocated CPUs. Missing application markers indicate possible incomplete logs. A rolling directory, a Spark UI screenshot, a Databricks system table export and other compression formats are not supported.

Stage dependencies, overlapping jobs, new partition plans, startup time, autoscaling, driver overhead, changing cache locality, and retry costs are not simulated. Reused stage IDs across attempts are combined. Partial logs can mislead. A spill warning is not a memory recommendation. The task-tail flag means the longest recorded task exceeds three times the stage's middle duration.

Before changing production capacity, hold the input snapshot, runtime and worker type constant. Repeat runs at the suggested size and at adjacent sizes. Compare predicted task time with observed task time separately from wall time, cost and peak memory. Report median error and worst case. No cloud savings or prediction accuracy is claimed.

## Build and test

```sh
node --test tests/stagefit.test.mjs
cd stagefit
zip ../Stagefit.zip manifest.json open.js index.html *.mjs *.css *.png
```
