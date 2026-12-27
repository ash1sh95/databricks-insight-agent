import json
import unittest
from unittest.mock import patch

import gate


class Decisions(unittest.TestCase):
    def verdict(self, times):
        rows = [{"baseline": {"ms": 100}, "candidate": {"ms": t}} for t in times]
        return gate.decide(rows, 0.15)["verdict"]

    def test_threshold_and_direction(self):
        self.assertEqual(self.verdict([70] * 7 + [140]), "faster")
        self.assertEqual(self.verdict([130] * 8), "regression")
        self.assertEqual(self.verdict([95] * 8), "inconclusive")
        self.assertEqual(self.verdict([70, 110] * 4), "inconclusive")
        self.assertEqual(self.verdict([60] * 4), "inconclusive")

    def test_reject_invalid_design(self):
        for options in ({"pairs": 3}, {"pairs": 7}, {"margin": 0}, {"cap": 0}):
            with self.assertRaises(ValueError):
                gate.compare(None, "", "", **options)

    def test_attempt_isolation(self):
        trial = {"baseline": {"group": "a"}, "candidate": {"group": "b"}}
        events = []
        for attempt, group in enumerate(["a", "b"]):
            events.append(
                {
                    "Event": "SparkListenerStageSubmitted",
                    "Stage Info": {"Stage ID": 3, "Stage Attempt ID": attempt},
                    "Properties": {"spark.jobGroup.id": group},
                }
            )
        events.append(
            {
                "Event": "SparkListenerTaskEnd",
                "Stage ID": 3,
                "Stage Attempt ID": 0,
                "Task End Reason": {"Reason": "ExceptionFailure"},
            }
        )
        gate.enrich([{"warmups": [], "runs": [trial]}], events)
        self.assertEqual(trial["baseline"]["tasks"]["unsuccessful"], 1)
        self.assertNotIn("tasks", trial["candidate"])


class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_duplicates_nulls_and_privacy(self):
        base = "SELECT * FROM VALUES ('private'), ('private'), (NULL) AS t(x)"
        other = "SELECT * FROM VALUES ('private'), (NULL), (NULL) AS t(x)"
        r = gate.compare(self.spark, base, other)
        self.assertEqual(r["reason"], "row_multiset")
        self.assertNotIn("private", json.dumps(r))
        self.assertFalse(r["runs"])

    def test_schema(self):
        r = gate.compare(self.spark, "select 1 as x", "select 1L as x")
        self.assertEqual(r["reason"], "schema")

    def test_order_and_group(self):
        sc = self.spark.sparkContext
        sc.setLocalProperty("spark.jobGroup.id", "original")
        try:
            a, _ = gate.sample(self.spark, "select id from range(3) order by id", 3)
            b, _ = gate.sample(
                self.spark, "select id from range(3) order by id desc", 3
            )
            self.assertEqual(a, b)
            with self.assertRaisesRegex(ValueError, "cap"):
                gate.sample(self.spark, "select id from range(4)", 3)
            self.assertEqual(sc.getLocalProperty("spark.jobGroup.id"), "original")
        finally:
            sc.setLocalProperty("spark.jobGroup.id", None)

    def test_unsupported(self):
        for sql in ("select array(1)", "select double('NaN')"):
            with self.assertRaises(ValueError):
                gate.sample(self.spark, sql, 10)

    def test_changed_baseline(self):
        with patch.object(
            gate, "sample", side_effect=[((1, n), {}) for n in (1, 1, 1, 2)]
        ):
            self.assertEqual(
                gate.compare(self.spark, "a", "b")["verdict"], "unstable_baseline"
            )
