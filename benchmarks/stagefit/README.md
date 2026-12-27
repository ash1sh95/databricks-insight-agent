# When does fixed-duration replay fail?

I took a two-slot Spark trace and used Stagefit's scheduler to predict the duration of a 24-task stage at one, two and four concurrent slots. The middle row reuses the source runs. It is a consistency check, not independent validation.

| Local slots | Predicted ms | Measured ms | Absolute error |
|---:|---:|---:|---:|
| 1 | 1661 | 1141.5 | 45.5% |
| 2 | 843.5 | 836 | 0.9% |
| 4 | 440.5 | 720.5 | 38.9% |

The two-slot replay overestimated the one-slot duration and underestimated the four-slot duration. More slots on the same host can change contention. The replay assumes task duration stays fixed, and this small experiment cannot separate scheduling, JIT, caching or resource effects. It does not measure cluster savings.

## Reproduce from recorded task offsets

From the repository root, run `node benchmarks/stagefit/report.mjs`. Each checked-in JSON file contains four arrays of 24 launch/finish offset pairs, in milliseconds. No full event logs are included. The measured span runs from first launch to last finish. Both columns report medians; error is the absolute difference of medians divided by the measured median.

## Rerun locally

The original environment was Linux with two visible CPUs, Python 3.12, Temurin 21 and PySpark 4.0.1. Set JAVA_HOME to a full Java 21 runtime. Use a fresh checkout because the runner replaces the recorded offset files.

```sh
python -m pip install pyspark==4.0.1
export SPARK_LOCAL_IP=127.0.0.1
for i in 2 1 4; do python benchmarks/stagefit/run.py "$i"; done
node benchmarks/stagefit/report.mjs
```

Each process runs one warm-up and four measured SQL aggregations over two million synthetic row IDs. Only the 24-task map stage is measured. The single-task reduction, application startup and gaps between stages are excluded. A fresh run will produce different timings.

## Before relying on a cloud estimate

Measure at least three worker counts with input, worker type and runtime held fixed. Separate cold starts from warm runs. Compare task spans, wall time, spill, peak memory and billed cost. Use a separate workload for evaluation before fitting any correction factor.
