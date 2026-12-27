"""Unit tests for the evidence library and the controlled pipeline.

Run locally (no Silo, no Kubernetes needed), from the Notebook terminal:
    python3 ~/work/examples/jobs/recon/test_evidence.py -v
or on the Mac with the runtime image:
    docker run --rm --entrypoint python3 spark-lab-runtime:0.3.0 \
        /opt/spark-lab/examples/jobs/recon/test_evidence.py -v

Each test lands one synthetic batch (clean or with one defect) in a temporary
local directory and checks which controls pass or fail.
"""
import json
import os
import shutil
import sys
import tempfile
import unittest
import warnings

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession  # noqa: E402

import evidence as ev  # noqa: E402
import pipeline as pl  # noqa: E402

BATCH = "2026-11-01"


def checks_of(rec):
    return {c["name"]: c["status"] for c in json.loads(rec["checks_json"])}


class PipelineEvidenceTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        # Py4J leaves sockets to the GC; unittest would print a ResourceWarning each time.
        warnings.simplefilter("ignore", ResourceWarning)
        cls.spark = (SparkSession.builder.master("local[2]").appName("recon-unit-tests")
                     # The image enables the event log on Silo; tests run without Silo.
                     .config("spark.eventLog.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        warnings.simplefilter("ignore", ResourceWarning)
        self.tmp = tempfile.mkdtemp(prefix="recon-test-")
        self.base = "file://" + self.tmp

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_with(self, defects=(), rows=200):
        df = pl.generate_batch(self.spark, BATCH, rows, defects)
        pl.land_batch(self.spark, self.base, BATCH, df)
        return pl.run_batch(self.spark, self.base, BATCH)

    # ---- clean batch -------------------------------------------------------
    def test_clean_batch_passes_and_publishes(self):
        rec = self.run_with()
        self.assertEqual(rec["status"], ev.PASSED, rec["failed_checks"])
        self.assertTrue(rec["published"])
        self.assertEqual(rec["input_row_count"], 200)
        self.assertEqual(rec["output_row_count"], 200)
        self.assertIsNotNone(rec["input_manifest_sha256"])
        self.assertIsNotNone(rec["output_manifest_sha256"])
        self.assertEqual(len(rec["code_sha256"]), 64)

    # ---- one defect each ---------------------------------------------------
    def assert_failed(self, defect, expected_failed):
        rec = self.run_with([defect])
        st = checks_of(rec)
        self.assertEqual(rec["status"], ev.FAILED)
        self.assertFalse(rec["published"], "a FAILED batch must not be published")
        for name in expected_failed:
            self.assertEqual(st[name], ev.FAILED, f"{defect}: {name} should fail; {st}")
        return rec, st

    def test_duplicate_key(self):
        self.assert_failed("duplicate_key", ["primary_key_unique"])

    def test_null_amount(self):
        self.assert_failed("null_amount", ["required_not_null"])

    def test_late_data(self):
        self.assert_failed("late_data", ["rows_within_batch_date"])

    def test_schema_drift_blocks_transform(self):
        rec, st = self.assert_failed("schema_drift", ["schema_contract"])
        drift = json.loads(next(c["actual"] for c in json.loads(rec["checks_json"])
                                if c["name"] == "schema_contract"))
        self.assertEqual(drift["unexpected"], ["channel"])
        self.assertEqual(drift["type_changed"], ["amount"])
        # No control totals from a non-decimal amount column: nothing is written.
        self.assertEqual(ev.file_manifest(self.spark, f"{self.base}/audit_batch_control_totals"), [])

    def test_unknown_currency_is_silent_loss_caught_by_reconciliation(self):
        # Every input check passes; only reconciliation reveals the 7 lost rows.
        rec, st = self.assert_failed("unknown_currency",
                                     ["row_count_reconciled", "control_totals_match"])
        self.assertEqual(st["primary_key_unique"], ev.PASSED)
        self.assertEqual(st["required_not_null"], ev.PASSED)

    # ---- reruns ------------------------------------------------------------
    def test_attempts_increment_and_rerun_is_idempotent(self):
        first = self.run_with(["unknown_currency"])     # FAILED, nothing published
        second = self.run_with()                        # corrected delivery
        third = pl.run_batch(self.spark, self.base, BATCH)  # plain rerun
        self.assertEqual([first["attempt_no"], second["attempt_no"], third["attempt_no"]],
                         [1, 2, 3])
        self.assertEqual(third["status"], ev.PASSED)
        out = self.spark.read.parquet(f"{self.base}/output")
        self.assertEqual(out.count(), 200, "rerun must replace, not duplicate, the partition")
        hist = self.spark.read.parquet(f"{self.base}/audit_batch_evidence")
        self.assertEqual(hist.count(), 3, "every attempt keeps its evidence row")
        self.assertEqual(
            {r["status"] for r in hist.where("attempt_no = 1").collect()}, {ev.FAILED})

    # ---- run context -------------------------------------------------------
    def test_conf_digest_redacts_secrets_and_ignores_run_specific_keys(self):
        base = {"spark.executor.memory": "1g",
                "spark.hadoop.fs.s3a.secret.key": "do-not-leak",
                "spark.app.id": "app-1", "spark.app.name": "recon-2026-11-01",
                "spark.driver.host": "10.0.0.1"}
        d1 = ev.conf_digest(base)
        # Different secret value, app id and host -> same digest.
        d2 = ev.conf_digest(dict(base, **{"spark.hadoop.fs.s3a.secret.key": "other",
                                          "spark.app.id": "app-2",
                                          "spark.app.name": "recon-2026-11-02",
                                          "spark.driver.host": "10.0.0.2"}))
        self.assertEqual(d1, d2)
        self.assertEqual(d1["items"]["spark.hadoop.fs.s3a.secret.key"], "<redacted>")
        self.assertNotIn("spark.app.id", d1["items"])
        # A real configuration change -> different digest.
        d3 = ev.conf_digest(dict(base, **{"spark.executor.memory": "2g"}))
        self.assertNotEqual(d1["sha256"], d3["sha256"])
        # The live SparkSession digest works too.
        self.assertEqual(len(ev.spark_conf_digest(self.spark)["sha256"]), 64)


if __name__ == "__main__":
    unittest.main()
