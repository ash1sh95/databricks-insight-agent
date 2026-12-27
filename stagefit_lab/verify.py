"""Recompute verdicts and check plan/metric coverage in the archived experiment."""

import json
from pathlib import Path
from statistics import median

from gate import decide


def verify(reports):
    seen = set()
    merge, broadcast = ["SortMergeJoin"], ["BroadcastHashJoin"]
    for name, plans in {
        "broadcast": (merge, broadcast),
        "reverse": (broadcast, merge),
        "unchanged": (broadcast, broadcast),
        "wrong": (merge, broadcast),
    }.items():
        report = reports[name]
        runs = report["runs"]
        for i, trial in enumerate(report["warmups"] + runs):
            assert trial["first"] == ("candidate" if i % 2 else "baseline")
            for key, plan in zip(("baseline", "candidate"), plans, strict=True):
                s = trial[key]
                assert s["group"] not in seen
                seen.add(s["group"])
                assert s["aqe_final"] and s["joins"] == plan
                assert s["rows"] == 32 and s["ms"] > 0
                assert s["tasks"]["attempts"] and not s["tasks"].get("unsuccessful")
        if name == "wrong":
            assert (
                report["verdict"] == "mismatch" and report["reason"] == "row_multiset"
            )
            assert not runs and len(report["warmups"]) == 1
            print(name, report["reason"])
            continue
        assert (
            len(report["warmups"]) == 2 and len(runs) == report["pairs_requested"] == 8
        )
        for key, value in decide(runs, report["margin"]).items():
            assert report[key] == value
        print(name, report["verdict"], f"{report['median_gain']:.1%}")
        for key in ("baseline", "candidate"):
            print(
                key,
                round(median(r[key]["ms"] for r in runs), 1),
                "ms",
                median(r[key]["tasks"]["shuffle_write_bytes"] for r in runs),
                "shuffle bytes",
            )


if __name__ == "__main__":
    verify(json.loads(Path(__file__).with_name("controls.json").read_text()))
