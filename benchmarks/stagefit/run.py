"""Run once per concurrency level, in a fresh process. Retain only task timing offsets."""
import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

slots = int(sys.argv[1])
assert slots in (1, 2, 4)
out = Path(__file__).parent / f"local-{slots}.json"
with TemporaryDirectory() as folder:
    spark = (SparkSession.builder.master(f"local[{slots}]")
             .appName("stagefit-replay").config("spark.ui.enabled", "false")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.compress", "false")
             .config("spark.eventLog.rolling.enabled", "false")
             .config("spark.eventLog.dir", Path(folder).as_uri()).getOrCreate())
    for repeat in range(5):
        # One warm-up + four measured runs. The final one-task reduction is excluded.
        frame = spark.range(0, 2_000_000, 1, 24)
        result = frame.selectExpr("sum(length(sha2(cast(id as string),256))) as n").first()
        assert result.n == 128_000_000
    spark.stop()
    events = [p for p in Path(folder).iterdir() if p.is_file() and not p.name.startswith(".")]
    assert len(events) == 1
    stages = {}
    for line in events[0].read_text().splitlines():
        event = json.loads(line)
        if event["Event"] != "SparkListenerTaskEnd":
            continue
        assert event["Task End Reason"]["Reason"] == "Success"
        task = event["Task Info"]
        stages.setdefault(event["Stage ID"], []).append([task["Launch Time"], task["Finish Time"]])
    traces = []
    for pairs in stages.values():
        if len(pairs) == 24:
            zero = min(start for start, end in pairs)
            traces.append([[start - zero, end - zero] for start, end in sorted(pairs, key=lambda p: p[0])])
    assert len(traces) == 5
    out.write_text(json.dumps(traces[1:]) + "\n")
