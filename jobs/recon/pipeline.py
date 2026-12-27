"""Minimal batch pipeline that produces audit evidence for every run.

Deliberately small: one synthetic input table (transactions), one Spark SQL
transformation, one partitioned output. The point is the control around it,
not the business logic:

    land input (Parquet)  ->  profile + quality checks  ->  transform (Spark SQL)
        ->  reconcile input vs. output  ->  publish only if everything PASSED
        ->  read back what was published  ->  append evidence (always)

Layout under BASE (default s3a://spark-data/users/<user>/recon):

    input/batch_date=<d>/              landed batch (Parquet, typed)
    output/event_date=<d>/             published result (Parquet)
    audit_batch_evidence/              one row per attempt
    audit_batch_control_totals/        control totals per attempt / side / currency
    evidence_json/batch_id=<d>/attempt=<n>.json

Run it
    Notebook:    see notebooks/04_batch_evidence.ipynb
    Terminal:    python3 ~/work/examples/jobs/recon/pipeline.py --batch-date 2026-11-01 --generate
    Cluster:     spark-submit ... local:///opt/spark-lab/examples/jobs/recon/pipeline.py --batch-date ...
Defects to inject when generating (comma separated, see DEFECTS):
    --defects duplicate_key,unknown_currency
"""
from __future__ import annotations

import argparse
import os
import sys
from typing import Iterable, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# The library sits next to this file; make it importable in every mode
# (Notebook, `python3 pipeline.py`, Cluster-Mode Driver Pod).
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import evidence as ev  # noqa: E402

# --------------------------------------------------------------------------- #
# The contract for the landed input
# --------------------------------------------------------------------------- #
TXN_CONTRACT = ev.DatasetContract(
    name="transactions",
    columns={
        "txn_id": "string",
        "account_id": "string",
        "amount": "decimal(18,2)",
        "currency": "string",
        "event_ts": "timestamp",
    },
    primary_key=["txn_id"],
    not_null=["txn_id", "account_id", "amount", "currency", "event_ts"],
    amount_col="amount",
    group_col="currency",
    event_ts_col="event_ts",
)

# Reference data used by the transformation. "XXX" is intentionally absent.
CURRENCY_REF = [("USD", "Americas"), ("EUR", "Europe"), ("SGD", "Asia"), ("CNY", "Asia")]

# Each defect is a small, recognisable change to an otherwise clean batch.
DEFECTS = {
    "duplicate_key":    "5 rows appear twice (same txn_id)",
    "null_amount":      "3 rows have amount = NULL",
    "unknown_currency": "7 rows use currency 'XXX', not in the reference table",
    "late_data":        "4 rows have an event_ts on the previous day",
    "schema_drift":     "amount delivered as string, plus an extra column 'channel'",
}


# --------------------------------------------------------------------------- #
# 1. Synthetic input
# --------------------------------------------------------------------------- #
def generate_batch(spark: SparkSession, batch_date: str, rows: int = 1000,
                   defects: Iterable[str] = (), seed: int = 7) -> DataFrame:
    """Build one deterministic batch, optionally with defects.

    Generated with spark.range and SQL expressions, so the work runs on the
    Executors and no Python code is shipped to them. Same (batch_date, rows,
    seed) -> same data, which makes reruns comparable.
    """
    defects = set(defects)
    unknown = defects - set(DEFECTS)
    if unknown:
        raise ValueError(f"unknown defects: {sorted(unknown)}; choose from {sorted(DEFECTS)}")

    df = (spark.range(rows)
          .select(
              F.format_string("T%s-%06d", F.lit(batch_date.replace("-", "")), "id").alias("txn_id"),
              F.format_string("A%04d", (F.col("id") * 7919 % 500)).alias("account_id"),
              # amount 1.00 .. 999.99, exact decimal
              ((F.abs(F.hash("id", F.lit(seed))) % 99900 + 100) / 100)
                  .cast("decimal(18,2)").alias("amount"),
              F.element_at(F.array(*[F.lit(c) for c, _ in CURRENCY_REF]),
                           (F.col("id") % len(CURRENCY_REF) + 1).cast("int")).alias("currency"),
              # spread over the batch day, one row every few seconds
              (F.lit(batch_date).cast("timestamp")
               + F.make_interval(secs=(F.col("id") * 37 % 86400).cast("int"))).alias("event_ts"),
              F.col("id"),
          ))

    if "null_amount" in defects:
        df = df.withColumn("amount", F.when(F.col("id") < 3, F.lit(None).cast("decimal(18,2)"))
                                      .otherwise(F.col("amount")))
    if "unknown_currency" in defects:
        df = df.withColumn("currency", F.when(F.col("id").between(10, 16), F.lit("XXX"))
                                        .otherwise(F.col("currency")))
    if "late_data" in defects:
        df = df.withColumn("event_ts", F.when(F.col("id").between(20, 23),
                                              F.col("event_ts") - F.expr("INTERVAL 1 DAY"))
                                        .otherwise(F.col("event_ts")))
    if "duplicate_key" in defects:
        df = df.unionByName(df.where(F.col("id").between(30, 34)))
    df = df.drop("id")
    if "schema_drift" in defects:
        df = (df.withColumn("amount", F.col("amount").cast("string"))
                .withColumn("channel", F.lit("web")))
    return df


def land_batch(spark: SparkSession, base: str, batch_date: str, df: DataFrame) -> str:
    """Write the batch to its landing folder, replacing a previous delivery."""
    path = f"{base}/input/batch_date={batch_date}"
    df.coalesce(2).write.mode("overwrite").parquet(path)
    return path


# --------------------------------------------------------------------------- #
# 2. Transformation (Spark SQL)
# --------------------------------------------------------------------------- #
TRANSFORM_SQL = """
SELECT t.txn_id,
       t.account_id,
       CAST(t.amount AS DECIMAL(18,2)) AS amount,
       upper(t.currency)               AS currency,
       r.region,
       t.event_ts,
       to_date(t.event_ts)             AS event_date
FROM   src t
-- Enrich with the reference table. An INNER JOIN silently drops rows whose
-- currency is unknown; that is the kind of bug the reconciliation catches.
-- A safer design keeps the rows (LEFT JOIN) and routes them to a reject table.
JOIN   currency_ref r ON upper(t.currency) = r.code
"""


def transform(spark: SparkSession, src: DataFrame) -> DataFrame:
    src.createOrReplaceTempView("src")
    spark.createDataFrame(CURRENCY_REF, "code string, region string") \
         .createOrReplaceTempView("currency_ref")
    return spark.sql(TRANSFORM_SQL)


# --------------------------------------------------------------------------- #
# 3. One controlled run
# --------------------------------------------------------------------------- #
def run_batch(spark: SparkSession, base: str, batch_date: str) -> dict:
    """Check, transform, reconcile, publish (if PASSED) and record evidence.

    Returns the evidence record. Never raises on a failed check: a FAILED
    attempt is recorded like a PASSED one, and nothing is published.
    """
    contract = TXN_CONTRACT
    run_id, started = ev.new_run_id(), ev.now_utc()
    evidence_base = base
    attempt = ev.next_attempt_no(spark, f"{evidence_base}/audit_batch_evidence", batch_date)
    input_path = f"{base}/input/batch_date={batch_date}"
    output_path = f"{base}/output"

    # --- input side -------------------------------------------------------
    src = spark.read.parquet(input_path)
    inp = ev.profile(src, contract, batch_date, files=ev.file_manifest(spark, input_path))
    checks = ev.check_input(inp, contract)
    schema_ok = checks[0].status == ev.PASSED

    # --- transform + reconcile (only if the input has the agreed shape) ----
    out = None
    if schema_ok:
        result = transform(spark, src).cache()
        pre = ev.profile(result, contract, batch_date)
        checks += ev.reconcile(inp, pre)
    else:
        checks += [ev.CheckResult(n, ev.FAILED, "input matches contract",
                                  "skipped: schema_contract failed")
                   for n in ("row_count_reconciled", "control_totals_match")]

    # --- publish: only a fully PASSED batch reaches the output ------------
    published = False
    if ev.overall_status(checks) == ev.PASSED:
        # Dynamic partition overwrite replaces only event_date=<batch_date>,
        # so rerunning the same batch does not duplicate rows (idempotent).
        # On S3A this replace is not atomic; Step 2 (Delta) makes it atomic.
        (result.write.mode("overwrite")
               .option("partitionOverwriteMode", "dynamic")
               .partitionBy("event_date").parquet(output_path))
        published = True

        # Read back exactly what readers will now see, and record its files.
        part = f"{output_path}/event_date={batch_date}"
        written = spark.read.parquet(output_path).where(F.col("event_date") == batch_date)
        out = ev.profile(written, contract, batch_date, files=ev.file_manifest(spark, part))
        rb = ev.reconcile(pre, out)
        checks += [ev.CheckResult("published_readback_" + c.name, c.status, c.expected, c.actual)
                   for c in rb]
    if schema_ok:
        result.unpersist()

    context = ev.run_context(spark, [ev.__file__, os.path.abspath(__file__)])
    record = ev.evidence_record(
        batch_id=batch_date, attempt_no=attempt, run_id=run_id, started_at=started,
        contract=contract, input_path=input_path, inp=inp, output_path=output_path,
        out=out, published=published, checks=checks, context=context)
    totals = (ev.totals_rows(batch_date, attempt, run_id, "input", inp)
              + ev.totals_rows(batch_date, attempt, run_id, "output", out))
    ev.append_evidence(spark, evidence_base, record, totals)
    return record


def print_record(rec: dict) -> None:
    """Short console summary of one evidence record."""
    import json
    print(f"batch {rec['batch_id']} attempt {rec['attempt_no']}: {rec['status']}"
          f"  published={rec['published']}  input_rows={rec['input_row_count']}"
          f"  output_rows={rec['output_row_count']}")
    for c in json.loads(rec["checks_json"]):
        mark = "ok  " if c["status"] == ev.PASSED else "FAIL"
        print(f"  [{mark}] {c['name']:<44} {c['actual'][:90]}")


# --------------------------------------------------------------------------- #
# CLI (Terminal or spark-submit)
# --------------------------------------------------------------------------- #
def default_base() -> str:
    user = os.environ.get("SPARK_USER", "unknown")
    return f"s3a://spark-data/users/{user}/recon"


def main(argv: Optional[list] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--base", default=default_base())
    ap.add_argument("--batch-date", required=True)
    ap.add_argument("--generate", action="store_true", help="land a fresh synthetic batch first")
    ap.add_argument("--rows", type=int, default=1000)
    ap.add_argument("--defects", default="", help="comma separated: " + ",".join(DEFECTS))
    a = ap.parse_args(argv)

    spark = SparkSession.builder.appName(f"recon-{a.batch_date}").getOrCreate()
    if a.generate:
        defects = [d for d in a.defects.split(",") if d]
        land_batch(spark, a.base, a.batch_date,
                   generate_batch(spark, a.batch_date, a.rows, defects))
    rec = run_batch(spark, a.base, a.batch_date)
    print_record(rec)
    spark.stop()
    # Exit code reflects the control result, so a scheduler would see failures.
    return 0 if rec["status"] == ev.PASSED else 2


if __name__ == "__main__":
    sys.exit(main())
