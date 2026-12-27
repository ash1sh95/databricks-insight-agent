# Stagefit Lab | Test a Spark SQL rewrite

Should the nightly revenue rollup switch joins? Run both queries against a frozen snapshot. Reject a changed result before looking at speed. If timings disagree, keep the baseline and investigate.

This is an experimental command-line tool, separate from the browser estimator. It runs real queries and can incur real compute costs.

## Reproduce the local experiment

From the repository root, with Python 3.12 and Java 21:

```sh
python -m pip install pyspark==4.0.1
python stagefit_lab/gate.py --local --controls --out my-run.json
python -m unittest discover -s stagefit_lab
python stagefit_lab/verify.py
```

The last command checks the [archived run](controls.json), not your machine's speed. It verifies the recorded decisions, plan types, row counts and task coverage. It cannot reconstruct the output values, which are not saved.

The fixture joins 3 million generated fact rows (every fifth row goes to key zero) with 10,000 dimension keys. It sums integer amounts for 32 regions. AQE was on, with eight shuffle partitions and two local threads.

| Test | Baseline median | Candidate median | Median paired gain | Verdict |
|---|---:|---:|---:|---|
| Sort-merge to broadcast | 929.2 ms | 354.2 ms | 63.5% | Faster |
| Broadcast to sort-merge | 212.3 ms | 891.9 ms | −314.6% | Regression |
| Broadcast against itself | 176.2 ms | 180.9 ms | 2.9% | Inconclusive |
| Add one to each sum | n/a | n/a | n/a | Rejected in warmup |

Median shuffle writes dropped from 23,830,426 to 6,009 bytes in the first comparison. That excludes the broadcast transfer itself. A large dimension may exhaust executor memory. The reverse and unchanged controls ran later in the same JVM, so compare within pairs, not across experiments. This is one local observation, not a recommendation to force broadcast in production.

## Test your own change

Supply two **trusted, read-only SELECTs** over the same immutable data, ideally version-pinned tables or identical Parquet paths. This is not a SQL sandbox. Spark can execute side effects before any result check. Use a read-only identity, a dedicated session and small, narrow output rows.

```sh
python stagefit_lab/gate.py --local before.sql after.sql --out decision.json
spark-submit stagefit_lab/gate.py before.sql after.sql --out /tmp/decision.json
```

For a classic Spark notebook with gate.py on the Python path:

```python
from gate import compare
report = compare(spark, baseline_sql, candidate_sql, pairs=8, margin=0.15)
print(report["verdict"])
```

Only the standalone CLI stops its session. Without --local, use your cluster's configuration and retain the report from the driver. Only local mode parses temporary event logs. Classic JVM plan access is required; Spark Connect, restricted shared compute and managed runtimes have not been validated. Do not use this as evidence for cloud savings.

## Decision contract

- **Correctness:** Every execution must match the first baseline's Spark schema JSON and unordered multiset of collected values, including nulls and duplicates. A later baseline change also stops the run. Equal results on one input are not a proof of equivalence. Use multiple snapshots and edge cases.
- **Scope:** Flat numeric, boolean, date, string and null outputs only. No tolerance for floating-point drift. Non-finite floats fail. The default limit is 10,000 rows plus one overflow probe, not a byte limit. LIMIT can change planning. This measures bounded collection, not writes or streaming jobs.
- **Timing:** Two warmup pairs then eight measured pairs by default, alternating AB and BA. Each timed interval covers SQL construction through collect, not value comparison or plan inspection. Gain is one minus candidate time divided by baseline time, computed per pair before taking the median. That is why a ratio of the median times can differ even in sign.
- **Threshold:** At least 80% of pairs and the median of each execution order must clear the same 15% margin. Use --pairs (even, at least six), --margin and --cap to change the design before running. This is a practical rule, not a significance test. Cache effects, contention, retries and JVM warmup can distort results.
- **CLI exits for two SQL files:** 0 faster, 2 inconclusive or invalid CLI usage, 3 regression, 4 mismatch, 5 unstable baseline, 1 execution failure. Check for a fresh report before acting. The controls command allows inconclusive speed tests but rejects a reversed signal or failed safety control.
- **Evidence:** Local logs map stage attempts to job groups, count unsuccessful task attempts separately and sum successful task metrics. Task GC times can overlap. Missing task data is not zero. No raw SQL, result values or plan text is included in JSON. Spark's own logs and UI may contain sensitive details.
