"""Compare two trusted Spark SQL queries on immutable inputs, using classic PySpark."""

import argparse
import json
import math
import re
import tempfile
from collections import Counter
from pathlib import Path
from statistics import median
from time import perf_counter_ns
from uuid import uuid4


def decide(runs, margin):
    """Require a practical effect, directional consistency and both order strata."""
    gains = [1 - r["candidate"]["ms"] / r["baseline"]["ms"] for r in runs]
    result = {
        "verdict": "inconclusive",
        "median_gain": median(gains),
        "min_gain": min(gains),
        "max_gain": max(gains),
    }
    for sign, label in [(1, "faster"), (-1, "regression")]:
        effects = [x * sign for x in gains]
        if (
            len(effects) >= 6
            and sum(x >= margin for x in effects) >= math.ceil(0.8 * len(effects))
            and min(median(effects[::2]), median(effects[1::2])) >= margin
        ):
            result["verdict"] = label
    return result


def sample(spark, sql, cap):
    sc = spark.sparkContext
    old = sc.getLocalProperty("spark.jobGroup.id")
    group = uuid4().hex
    sc.setLocalProperty("spark.jobGroup.id", group)
    try:
        start = perf_counter_ns()
        df = spark.sql(sql).limit(cap + 1)
        rows = df.collect()
        ms = (perf_counter_ns() - start) / 1e6
        if len(rows) > cap:
            raise ValueError("result exceeds row cap; compare smaller aggregates")
        allowed = {
            "boolean",
            "byte",
            "short",
            "integer",
            "long",
            "float",
            "double",
            "decimal",
            "date",
            "string",
            "void",
        }
        if any(f.dataType.typeName() not in allowed for f in df.schema):
            raise ValueError("unsupported output type")
        if any(
            isinstance(v, float) and not math.isfinite(v) for row in rows for v in row
        ):
            raise ValueError("non-finite float")
        plan = df._jdf.queryExecution().executedPlan().toString()
        final = plan.split("== Initial Plan ==")[0]
        joins = sorted(
            set(
                re.findall(
                    r"\b(?:SortMergeJoin|BroadcastHashJoin|ShuffledHashJoin|BroadcastNestedLoopJoin|CartesianProduct)\b",
                    final,
                )
            )
        )
        return (df.schema.json(), Counter(map(tuple, rows))), {
            "group": group,
            "ms": ms,
            "rows": len(rows),
            "joins": joins,
            "aqe_final": "isFinalPlan=true" in final,
        }
    finally:
        sc.setLocalProperty("spark.jobGroup.id", old)


def compare(spark, baseline, candidate, pairs=8, margin=0.15, cap=10000):
    if pairs < 6 or pairs % 2 or not 0 < margin < 1 or not 0 < cap <= 100000:
        raise ValueError(
            "use an even number of pairs >=6, margin in (0,1), cap 1..100000"
        )
    queries = {"baseline": baseline, "candidate": candidate}
    runs = []
    result = {
        "spark": spark.version,
        "parallelism": spark.sparkContext.defaultParallelism,
        "settings": {
            k: spark.conf.get("spark.sql." + k)
            for k in (
                "adaptive.enabled",
                "shuffle.partitions",
                "autoBroadcastJoinThreshold",
            )
        },
        "pairs_requested": pairs,
        "margin": margin,
        "cap": cap,
        "warmups": [],
        "runs": runs,
    }
    reference = None
    for i in range(-2, pairs):
        trial = {"first": "candidate" if i % 2 else "baseline"}
        (runs if i >= 0 else result["warmups"]).append(trial)
        for key in reversed(queries) if i % 2 else queries:
            value, trial[key] = sample(spark, queries[key], cap)
            if reference is None:
                reference = value
            elif reference != value:
                return dict(
                    result,
                    verdict="mismatch" if key == "candidate" else "unstable_baseline",
                    reason="schema" if value[0] != reference[0] else "row_multiset",
                    side=key,
                )
    return dict(result, **decide(runs, margin))


def enrich(reports, events):
    samples = {
        s["group"]: s
        for report in reports
        for r in report["warmups"] + report["runs"]
        for k, s in r.items()
        if k != "first"
    }
    owners = {}
    for e in events:
        if e["Event"] == "SparkListenerStageSubmitted":
            info = e["Stage Info"]
            owners[info["Stage ID"], info["Stage Attempt ID"]] = (
                e.get("Properties") or {}
            ).get("spark.jobGroup.id")
        elif e["Event"] == "SparkListenerTaskEnd":
            group = owners.get((e["Stage ID"], e["Stage Attempt ID"]))
            if group not in samples:
                continue
            stats = samples[group].setdefault("tasks", Counter())
            stats["attempts"] += 1
            if e["Task End Reason"]["Reason"] != "Success":
                stats["unsuccessful"] += 1
                continue
            m = e["Task Metrics"]
            read = m["Shuffle Read Metrics"]
            stats["shuffle_read_bytes"] += (
                read["Local Bytes Read"] + read["Remote Bytes Read"]
            )
            stats["shuffle_write_bytes"] += m["Shuffle Write Metrics"][
                "Shuffle Bytes Written"
            ]
            stats["disk_spill_bytes"] += m["Disk Bytes Spilled"]
            stats["memory_spill_bytes"] += m["Memory Bytes Spilled"]
            stats["gc_ms"] += m["JVM GC Time"]
            stats["executor_ms"] += m["Executor Run Time"]


def controls(spark):
    spark.sql("""CREATE TEMP VIEW facts AS SELECT IF(id%5=0,0,id%10000) AS k,
        id%97 AS amount FROM range(0,3000000,1,8)""")
    spark.sql(
        "CREATE TEMP VIEW dim AS SELECT id AS k,id%32 AS region FROM range(10000)"
    )
    sql = "SELECT /*+ %s(d) */ region,sum(amount) AS revenue FROM facts f JOIN dim d ON f.k=d.k GROUP BY region"
    slow, fast = sql % "MERGE", sql % "BROADCAST"
    return {
        "broadcast": (slow, fast),
        "reverse": (fast, slow),
        "unchanged": (fast, fast),
        "wrong": (slow, fast.replace("sum(amount)", "sum(amount)+1")),
    }


def main():
    from pyspark.sql import SparkSession

    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("sql", nargs="*", type=Path)
    p.add_argument("--controls", action="store_true")
    p.add_argument(
        "--local", action="store_true", help="isolated local[2] with task metrics"
    )
    p.add_argument("--pairs", type=int, default=8)
    p.add_argument("--margin", type=float, default=0.15)
    p.add_argument("--cap", type=int, default=10000)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    if (args.controls and args.sql) or (not args.controls and len(args.sql) != 2):
        p.error("supply baseline.sql candidate.sql or --controls")
    with tempfile.TemporaryDirectory() as tmp:
        builder = SparkSession.builder.appName("Stagefit Lab")
        if args.local:
            builder = (
                builder.master("local[2]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "8")
                .config("spark.eventLog.enabled", "true")
                .config("spark.eventLog.dir", Path(tmp).as_uri())
                .config("spark.eventLog.compress", "false")
                .config("spark.eventLog.rolling.enabled", "false")
            )
        spark = builder.getOrCreate()
        try:
            cases = (
                controls(spark)
                if args.controls
                else {"query": tuple(f.read_text() for f in args.sql)}
            )
            reports = {}
            for name, queries in cases.items():
                report = compare(spark, *queries, args.pairs, args.margin, args.cap)
                reports[name] = report
                print(name, report["verdict"], report.get("median_gain"), flush=True)
        finally:
            spark.stop()
        if args.local:
            (log,) = [
                f
                for f in Path(tmp).iterdir()
                if f.is_file() and not f.name.startswith(".")
            ]
            with log.open() as stream:
                enrich(reports.values(), map(json.loads, stream))
        args.out.write_text(json.dumps(reports, indent=2) + "\n")
        if args.controls:
            return int(
                reports["wrong"]["verdict"] != "mismatch"
                or reports["unchanged"]["verdict"] != "inconclusive"
                or any(
                    reports[k]["verdict"] not in (v, "inconclusive")
                    for k, v in [("broadcast", "faster"), ("reverse", "regression")]
                )
            )
        return {
            "faster": 0,
            "inconclusive": 2,
            "regression": 3,
            "mismatch": 4,
            "unstable_baseline": 5,
        }[reports["query"]["verdict"]]


if __name__ == "__main__":
    raise SystemExit(main())
