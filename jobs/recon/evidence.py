"""Batch evidence: data-quality checks, reconciliation and an audit record.

What this module answers for one batch run, without any table-format
dependency (plain Parquet / JSON on S3A or a local directory):

  * Data quality   - primary key unique, required columns not null
  * Schema         - the input matches a declared contract (names + types)
  * Reconciliation - input vs. output: row counts and control totals
                     (sum of an amount column per group, e.g. per currency)
  * Watermark      - min/max event time; every row belongs to the batch date
  * Lineage        - which input files (path, size, mtime) produced which
                     output files, as SHA-256 manifest digests
  * Run context    - code hash, image build hash, git SHA at build time,
                     Spark version / app id / user, digest of the Spark conf

The result is a plain dict ("evidence") that the pipeline appends to an
evidence table. Step 2 of the design (solution_design.md §17) moves that table
to Delta Lake; nothing here needs to change for that.

Design notes
  * Only DataFrame / Spark SQL operations are used. All aggregation runs on
    the Executors, but no Python code from this module is shipped to them,
    so Executor Pods do not need this file (no --py-files).
  * Amounts must be DECIMAL. Summing floating point numbers is not exact and
    would make control totals differ by rounding alone.
  * A failed check never raises: it is recorded with status FAILED so that a
    failed attempt leaves evidence too.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PASSED = "PASSED"
FAILED = "FAILED"


# --------------------------------------------------------------------------- #
# Contract: what a batch is expected to look like
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class DatasetContract:
    """Declared expectations for one dataset.

    columns      ordered mapping column -> Spark SQL type string
                 (as produced by DataType.simpleString(), e.g. "decimal(18,2)")
    primary_key  columns that must be unique together
    not_null     columns that must never be null
    amount_col   column summed for control totals (must be DECIMAL)
    group_col    control totals are computed per value of this column
    event_ts_col timestamp column used for the watermark
    """
    name: str
    columns: Dict[str, str]
    primary_key: List[str]
    not_null: List[str]
    amount_col: str
    group_col: str
    event_ts_col: str

    def fingerprint(self) -> str:
        """Stable hash of the contract itself, recorded with every run."""
        return _sha256_json({"name": self.name, "columns": self.columns,
                             "primary_key": self.primary_key,
                             "not_null": self.not_null})


@dataclass
class CheckResult:
    """One check: name, PASSED/FAILED, and what was expected vs. observed."""
    name: str
    status: str
    expected: str
    actual: str

    def as_row(self) -> dict:
        return {"name": self.name, "status": self.status,
                "expected": self.expected, "actual": self.actual}


@dataclass
class DatasetProfile:
    """Measured facts about one DataFrame (input or output side)."""
    row_count: int
    schema: Dict[str, str]
    schema_sha256: str
    duplicate_keys: int
    null_counts: Dict[str, int]
    control_totals: Dict[str, dict]          # group -> {"rows": n, "amount": "123.45"}
    min_event_ts: Optional[str]
    max_event_ts: Optional[str]
    rows_outside_batch_date: int
    files: List[dict] = field(default_factory=list)   # lineage manifest
    files_sha256: Optional[str] = None


# --------------------------------------------------------------------------- #
# Hash helpers
# --------------------------------------------------------------------------- #
def _sha256_json(obj) -> str:
    """SHA-256 of a canonical JSON encoding (sorted keys, no whitespace)."""
    blob = json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode()).hexdigest()


def schema_of(df: DataFrame) -> Dict[str, str]:
    """Column name -> simple type string, in DataFrame order."""
    return {f.name: f.dataType.simpleString() for f in df.schema.fields}


# --------------------------------------------------------------------------- #
# Lineage: file manifests through the Hadoop FileSystem API
# --------------------------------------------------------------------------- #
def file_manifest(spark: SparkSession, path: str) -> List[dict]:
    """List data files under `path` (recursive) with size and modification time.

    Uses the same Hadoop FileSystem client as Spark (S3A for s3a://, local FS
    for file://), so the manifest shows exactly what Spark could read. Hidden
    files (_SUCCESS, .crc, _temporary) are skipped, as Spark skips them.
    """
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(hpath):
        return []
    out = []
    it = fs.listFiles(hpath, True)            # recursive iterator
    while it.hasNext():
        st = it.next()
        p = st.getPath().toString()
        name = st.getPath().getName()
        if name.startswith(("_", ".")) or "/_temporary/" in p:
            continue
        out.append({"path": p, "size": st.getLen(),
                    "mtime": st.getModificationTime()})
    return sorted(out, key=lambda f: f["path"])


# --------------------------------------------------------------------------- #
# Profiling one dataset
# --------------------------------------------------------------------------- #
def profile(df: DataFrame, contract: DatasetContract, batch_date: str,
            files: Optional[List[dict]] = None) -> DatasetProfile:
    """Measure one DataFrame against the contract's columns.

    Runs two small Spark jobs: one global aggregation (row count, nulls,
    watermark, rows outside the batch date) and one GROUP BY for control
    totals and duplicate keys. Columns missing from `df` (schema drift) are
    reported as null counts of -1 instead of failing the job.
    """
    cols = set(df.columns)
    ts = contract.event_ts_col

    aggs = [F.count(F.lit(1)).alias("row_count")]
    for c in contract.not_null:
        if c in cols:
            aggs.append(F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"null__{c}"))
    if ts in cols:
        aggs += [F.min(ts).cast("string").alias("min_ts"),
                 F.max(ts).cast("string").alias("max_ts"),
                 F.sum(F.when(F.to_date(F.col(ts)) != F.lit(batch_date).cast("date"), 1)
                       .otherwise(0)).alias("outside")]
    g = df.agg(*aggs).collect()[0].asDict()

    null_counts = {c: (int(g.get(f"null__{c}") or 0) if c in cols else -1)
                   for c in contract.not_null}

    # Duplicate keys: number of key values that occur more than once.
    dup = 0
    if all(k in cols for k in contract.primary_key):
        dup = (df.groupBy(*contract.primary_key).count()
                 .where("count > 1").count())

    # Control totals per group (e.g. per currency). Decimal -> string keeps
    # the exact value in JSON. Only computed when the amount column really is
    # DECIMAL: summing a drifted string/double column would give inexact values
    # (e.g. 125055.27000000002) that look like evidence but are not.
    totals = {}
    amount_is_decimal = df.schema[contract.amount_col].dataType.typeName() == "decimal" \
        if contract.amount_col in cols else False
    if contract.group_col in cols and amount_is_decimal:
        for r in (df.groupBy(contract.group_col)
                    .agg(F.count(F.lit(1)).alias("rows"),
                         F.sum(contract.amount_col).alias("amount"))
                    .collect()):
            totals[str(r[contract.group_col])] = {
                "rows": int(r["rows"]),
                "amount": None if r["amount"] is None else str(r["amount"])}

    schema = schema_of(df)
    return DatasetProfile(
        row_count=int(g["row_count"]),
        schema=schema,
        schema_sha256=_sha256_json(schema),
        duplicate_keys=int(dup),
        null_counts=null_counts,
        control_totals=totals,
        min_event_ts=g.get("min_ts"),
        max_event_ts=g.get("max_ts"),
        rows_outside_batch_date=int(g.get("outside") or 0),
        files=files or [],
        files_sha256=_sha256_json(files) if files else None,
    )


# --------------------------------------------------------------------------- #
# Checks
# --------------------------------------------------------------------------- #
def _check(name: str, ok: bool, expected, actual) -> CheckResult:
    return CheckResult(name, PASSED if ok else FAILED, str(expected), str(actual))


def check_input(p: DatasetProfile, contract: DatasetContract) -> List[CheckResult]:
    """Quality checks on the input side: schema, keys, nulls, watermark."""
    drift = {
        "missing": sorted(set(contract.columns) - set(p.schema)),
        "unexpected": sorted(set(p.schema) - set(contract.columns)),
        "type_changed": sorted(c for c in contract.columns
                               if c in p.schema and p.schema[c] != contract.columns[c]),
    }
    no_drift = not any(drift.values())
    return [
        _check("schema_contract", no_drift, "no drift", json.dumps(drift, sort_keys=True)),
        _check("primary_key_unique", p.duplicate_keys == 0,
               "0 duplicate keys", f"{p.duplicate_keys} duplicate keys"),
        _check("required_not_null", all(v == 0 for v in p.null_counts.values()),
               "0 nulls (-1 = column missing)", json.dumps(p.null_counts, sort_keys=True)),
        _check("rows_within_batch_date", p.rows_outside_batch_date == 0,
               "0 rows outside batch date", f"{p.rows_outside_batch_date} rows"),
    ]


def reconcile(inp: DatasetProfile, out: DatasetProfile) -> List[CheckResult]:
    """Input vs. output: the transformation must not lose, add or change money.

    row_count_reconciled   input rows == output rows
    control_totals_match   per group: same row count and same amount sum
    """
    diffs = {}
    for k in sorted(set(inp.control_totals) | set(out.control_totals)):
        a, b = inp.control_totals.get(k), out.control_totals.get(k)
        if a != b:
            diffs[k] = {"input": a, "output": b}
    return [
        _check("row_count_reconciled", inp.row_count == out.row_count,
               f"output rows == input rows ({inp.row_count})", out.row_count),
        _check("control_totals_match", not diffs, "no difference per group",
               json.dumps(diffs, sort_keys=True) if diffs else "{}"),
    ]


# --------------------------------------------------------------------------- #
# Run context ("who / what / with which code produced this batch")
# --------------------------------------------------------------------------- #
# Spark conf keys whose values must never be written into evidence.
_SECRET_KEY = re.compile(r"(secret|password|token|credential|access\.key|\.key$)", re.I)


def spark_conf_digest(spark: SparkSession) -> dict:
    """Digest of the effective Spark conf with secret values redacted.

    Keys that look like secrets keep their name (so a change of *which*
    credential provider is used is still visible) but their value is replaced
    by "<redacted>" before hashing; the plain values never leave this function.
    Run-specific keys (app id, ports, host names) are excluded so that two runs
    with the same configuration produce the same digest.
    """
    return conf_digest(dict(spark.sparkContext.getConf().getAll()))


# Run-specific keys: they differ between two runs of the same configuration
# (ids, times, ports, Pod IPs, generated host / pod names, and the app name,
# which the pipeline sets to recon-<batch date>). Found by diffing the recorded
# conf of two Cluster-Mode runs (spark_conf_json), not assumed.
_VOLATILE_KEY = re.compile(
    r"^spark\.("
    r"app\.(id|name|startTime|submitTime)"
    r"|driver\.(host|port|bindAddress)"
    r"|blockManager\.port|ui\.port"
    r"|kubernetes\.driver\.pod\.name|kubernetes\.executor\.podNamePrefix"
    r"|executorEnv\.SPARK_DRIVER_POD_IP"
    r"|executor\.id|app\.initial\..*"
    r")$")


def conf_digest(conf: Dict[str, str]) -> dict:
    """Pure part of spark_conf_digest (unit-testable without a SparkContext)."""
    items = {k: ("<redacted>" if _SECRET_KEY.search(k) else v)
             for k, v in conf.items() if not _VOLATILE_KEY.match(k)}
    return {"sha256": _sha256_json(items), "keys": len(items), "items": items}


def code_digest(paths: Iterable[str]) -> str:
    """SHA-256 over the source files that make up this pipeline run."""
    h = hashlib.sha256()
    for p in sorted(paths):
        with open(p, "rb") as fh:
            h.update(os.path.basename(p).encode())
            h.update(fh.read())
    return h.hexdigest()


def run_context(spark: SparkSession, code_files: Iterable[str]) -> dict:
    """Everything needed to say which code, image and settings ran."""
    sc = spark.sparkContext
    conf = spark_conf_digest(spark)
    return {
        "user": os.environ.get("SPARK_USER") or sc.sparkUser(),
        "spark_version": spark.version,
        "spark_app_id": sc.applicationId,
        "spark_master": sc.master,
        "code_sha256": code_digest(code_files),
        # Set in images/Dockerfile from build args passed by startcluster.sh.
        "image_inputs_hash": os.environ.get("SPARK_LAB_IMAGE_INPUTS_HASH", "unknown"),
        "build_git_sha": os.environ.get("SPARK_LAB_BUILD_GIT_SHA", "unknown"),
        "runtime_image": os.environ.get("SPARK_LAB_RUNTIME_IMAGE", "unknown"),
        "spark_conf_sha256": conf["sha256"],
        "spark_conf_keys": conf["keys"],
        # The hashed (redacted) conf itself, so two runs can be diffed.
        "spark_conf_json": json.dumps(conf["items"], sort_keys=True),
    }


# --------------------------------------------------------------------------- #
# Evidence record + storage
# --------------------------------------------------------------------------- #
def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def new_run_id() -> str:
    return uuid.uuid4().hex


def overall_status(checks: List[CheckResult]) -> str:
    return PASSED if all(c.status == PASSED for c in checks) else FAILED


def next_attempt_no(spark: SparkSession, evidence_path: str, batch_id: str) -> int:
    """1 for the first run of a batch, then max(previous attempt) + 1.

    Reads the existing evidence table; a missing table means "first attempt".
    Not safe for two concurrent runs of the same batch (two plain Parquet
    appends cannot coordinate) - that is one reason for Step 2 (Delta).
    """
    if not file_manifest(spark, evidence_path):
        return 1
    row = (spark.read.parquet(evidence_path)
             .where(F.col("batch_id") == batch_id)
             .agg(F.max("attempt_no").alias("m")).collect()[0])
    return 1 if row["m"] is None else int(row["m"]) + 1


EVIDENCE_COLUMNS = [
    "batch_id", "attempt_no", "run_id", "status", "published",
    "started_at", "finished_at",
    "dataset", "contract_sha256",
    "input_path", "input_file_count", "input_manifest_sha256", "input_row_count",
    "input_schema_sha256", "input_min_event_ts", "input_max_event_ts",
    "output_path", "output_file_count", "output_manifest_sha256", "output_row_count",
    "checks_json", "failed_checks",
    "user", "spark_version", "spark_app_id", "spark_master",
    "code_sha256", "image_inputs_hash", "build_git_sha", "runtime_image",
    "spark_conf_sha256", "spark_conf_json",
]


def evidence_record(*, batch_id: str, attempt_no: int, run_id: str, started_at: str,
                    contract: DatasetContract, input_path: str, inp: DatasetProfile,
                    output_path: str, out: Optional[DatasetProfile], published: bool,
                    checks: List[CheckResult], context: dict) -> dict:
    """Flatten everything into one row of the evidence table."""
    rec = {
        "batch_id": batch_id, "attempt_no": attempt_no, "run_id": run_id,
        "status": overall_status(checks), "published": published,
        "started_at": started_at, "finished_at": now_utc(),
        "dataset": contract.name, "contract_sha256": contract.fingerprint(),
        "input_path": input_path, "input_file_count": len(inp.files),
        "input_manifest_sha256": inp.files_sha256, "input_row_count": inp.row_count,
        "input_schema_sha256": inp.schema_sha256,
        "input_min_event_ts": inp.min_event_ts, "input_max_event_ts": inp.max_event_ts,
        "output_path": output_path,
        "output_file_count": len(out.files) if out else 0,
        "output_manifest_sha256": out.files_sha256 if out else None,
        "output_row_count": out.row_count if out else None,
        "checks_json": json.dumps([c.as_row() for c in checks]),
        "failed_checks": ",".join(c.name for c in checks if c.status == FAILED),
    }
    for k in ("user", "spark_version", "spark_app_id", "spark_master", "code_sha256",
              "image_inputs_hash", "build_git_sha", "runtime_image", "spark_conf_sha256",
              "spark_conf_json"):
        rec[k] = context.get(k)
    return rec


def totals_rows(batch_id: str, attempt_no: int, run_id: str, side: str,
                p: Optional[DatasetProfile]) -> List[dict]:
    """Control totals as rows: one per (side, group)."""
    if p is None:
        return []
    return [{"batch_id": batch_id, "attempt_no": attempt_no, "run_id": run_id,
             "side": side, "group_value": g, "row_count": t["rows"],
             "amount_total": t["amount"]}
            for g, t in sorted(p.control_totals.items())]


# Fixed schema for the evidence table: every column is a string except these.
# A fixed schema keeps appends from different runs compatible.
_EVIDENCE_TYPES = {
    "attempt_no": "int", "published": "boolean",
    "input_file_count": "bigint", "input_row_count": "bigint",
    "output_file_count": "bigint", "output_row_count": "bigint",
}
_EVIDENCE_SCHEMA = ", ".join(f"{c} {_EVIDENCE_TYPES.get(c, 'string')}"
                             for c in EVIDENCE_COLUMNS)
_TOTALS_SCHEMA = ("batch_id string, attempt_no int, run_id string, side string, "
                  "group_value string, row_count bigint, amount_total string")


def append_evidence(spark: SparkSession, base: str, record: dict, totals: List[dict]) -> None:
    """Append one evidence row and its control totals; also write a JSON copy.

    Layout under `base`:
      audit_batch_evidence/          Parquet, one row per attempt (append only)
      audit_batch_control_totals/    Parquet, one row per (attempt, side, group)
      evidence_json/batch_id=<b>/attempt=<n>.json   the same row, human readable

    Append-only by convention: this code never overwrites or deletes evidence.
    Plain Parquet cannot enforce that or make the two appends atomic; Step 2
    (Delta) adds commit history and atomic appends.
    """
    rows = [tuple(record[c] for c in EVIDENCE_COLUMNS)]
    (spark.createDataFrame(rows, _EVIDENCE_SCHEMA)
          .coalesce(1).write.mode("append").parquet(f"{base}/audit_batch_evidence"))
    if totals:
        trow = [tuple(t[c] for c in ("batch_id", "attempt_no", "run_id", "side",
                                     "group_value", "row_count", "amount_total"))
                for t in totals]
        (spark.createDataFrame(trow, _TOTALS_SCHEMA)
              .coalesce(1).write.mode("append").parquet(f"{base}/audit_batch_control_totals"))

    # Human-readable copy, written through the Hadoop FS API (one small file).
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(
        f"{base}/evidence_json/batch_id={record['batch_id']}/attempt={record['attempt_no']}.json")
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    stream = fs.create(p, False)              # overwrite=False: never replace evidence
    try:
        doc = dict(record, checks=json.loads(record["checks_json"]),
                   spark_conf=json.loads(record["spark_conf_json"]))
        doc.pop("checks_json")
        doc.pop("spark_conf_json")
        stream.write(bytearray(json.dumps(doc, indent=2, sort_keys=True).encode()))
    finally:
        stream.close()
