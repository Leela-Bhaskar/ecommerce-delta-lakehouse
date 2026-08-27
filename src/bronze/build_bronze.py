"""
BRONZE LAYER - land the raw Olist CSVs as Delta tables.

Run this as a Databricks notebook cell (paste the whole file).

--------------------------------------------------------------------------
WHAT BRONZE IS FOR
--------------------------------------------------------------------------
Bronze is a faithful copy of what the source gave us, plus enough metadata to
trace any row back to where it came from. Nothing is cleaned here. Nothing is
interpreted here.

The single rule: if we later discover we cleaned something wrongly, we must be
able to go back to Bronze and see exactly what arrived. If Bronze already
"fixed" it, that original is gone forever.

--------------------------------------------------------------------------
WHY EVERY COLUMN IS READ AS A STRING
--------------------------------------------------------------------------
This is the decision people get wrong most often.

If we let Spark infer types here, then a value like "2017-13-45" in a date
column becomes NULL. Silently. No error, no record of what it used to be. The
bad value is now indistinguishable from a genuinely missing value, and you
have destroyed evidence at the front door.

Reading everything as STRING means the pipeline cannot lose information it has
not yet looked at. Casting is a *decision*, and decisions belong in Silver
where they can be written down, tested and reversed.

--------------------------------------------------------------------------
THE FOUR METADATA COLUMNS
--------------------------------------------------------------------------
_ingest_ts    when this row entered the lakehouse
_source_file  which file it came from  -> lineage
_batch_id     which pipeline run loaded it -> lets us delete/replay one run
_row_hash     fingerprint of the source columns

_row_hash is the important one. It is a SHA-256 of the row's original values.
Two identical source rows produce an identical hash, so re-running the same
file produces the same hashes. That is what will let the incremental pipeline
in Phase 5 recognise "I have already seen this row" and stay idempotent.
"""

from pyspark.sql import functions as F

CATALOG = "workspace"
BRONZE_SCHEMA = "bronze"
VOLUME_PATH = "/Volumes/workspace/ecom/raw"

# source file -> bronze table name
TABLES = {
    "olist_customers_dataset.csv": "customers",
    "olist_geolocation_dataset.csv": "geolocation",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_orders_dataset.csv": "orders",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "product_category_name_translation.csv": "category_translation",
}

CORRUPT_COL = "_corrupt_record"

# Ground truth, counted locally with a real CSV parser (Python's csv module and
# pandas agree). Bronze FAILS LOUDLY if Spark disagrees with these numbers.
#
# This guard exists because of a real bug caught on 2026-08-26: Spark read
# order_reviews as 104,162 rows when the true count is 99,224, and reported
# ZERO corrupt records while doing it. See the multiLine note below.
EXPECTED_ROWS = {
    "olist_customers_dataset.csv": 99441,
    "olist_geolocation_dataset.csv": 1000163,
    "olist_order_items_dataset.csv": 112650,
    "olist_order_payments_dataset.csv": 103886,
    "olist_order_reviews_dataset.csv": 99224,
    "olist_orders_dataset.csv": 99441,
    "olist_products_dataset.csv": 32951,
    "olist_sellers_dataset.csv": 3095,
    "product_category_name_translation.csv": 71,
}


def build_bronze(batch_id):
    """Load every source file into a Bronze Delta table."""

    spark.sql("CREATE SCHEMA IF NOT EXISTS " + CATALOG + "." + BRONZE_SCHEMA)

    results = []

    for filename, table in TABLES.items():
        source = VOLUME_PATH + "/" + filename
        target = CATALOG + "." + BRONZE_SCHEMA + "." + table

        # PERMISSIVE keeps malformed rows instead of dropping them; anything
        # Spark cannot parse lands in _corrupt_record so we can count it.
        #
        # multiLine=true is NOT optional here, and it is the most important
        # line in this file.
        #
        # 3,852 Olist review comments contain a newline INSIDE the quoted text
        # field. With Spark's default (multiLine=false) the reader treats each
        # of those newlines as a row boundary, shattering one review into
        # several fragments. It produced 104,162 rows instead of 99,224 - and
        # reported ZERO corrupt records, because each fragment still parses as
        # a structurally valid row. Silent corruption that claims success.
        #
        # THE COST: multiLine=true makes the file UNSPLITTABLE. Spark can no
        # longer divide it across tasks, so one file is read by one core. At
        # 61 MB max that is irrelevant. On a multi-GB file it would be a
        # serious bottleneck, and the right fix there is to convert the source
        # to a splittable format (Parquet/JSONL) at ingest rather than to
        # accept single-threaded reads.
        #
        # escape='"' matches RFC-4180 CSV, where a literal quote is written as
        # "". Spark's default escape character is a BACKSLASH, which would
        # mis-parse any comment containing a quotation mark.
        raw = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", CORRUPT_COL)
            .option("multiLine", "true")
            .option("quote", '"')
            .option("escape", '"')
            .csv(source)
        )

        # Hash the SOURCE columns only - metadata must never affect the
        # fingerprint, or re-running would produce a different hash every time
        # and idempotency would be impossible.
        source_cols = [c for c in raw.columns if c != CORRUPT_COL]

        enriched = (
            raw
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn(
                "_row_hash",
                F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("")) for c in source_cols]), 256),
            )
        )

        (
            enriched.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target)
        )

        row_count = spark.table(target).count()
        corrupt = 0
        if CORRUPT_COL in enriched.columns:
            corrupt = spark.table(target).filter(F.col(CORRUPT_COL).isNotNull()).count()

        distinct_hashes = spark.table(target).select("_row_hash").distinct().count()

        expected = EXPECTED_ROWS.get(filename)
        results.append((table, row_count, distinct_hashes, corrupt, expected))
        print("  loaded", table, "->", row_count, "rows")

    return results


def report(results):
    print("")
    print("BRONZE LOAD SUMMARY")
    print("-" * 76)
    print("table".ljust(22), "rows".rjust(9), "expected".rjust(9), "uniq_hash".rjust(10), "corrupt".rjust(8))
    print("-" * 76)

    total = 0
    failures = []

    for table, rows, hashes, corrupt, expected in results:
        total = total + rows
        notes = []
        if expected is not None and rows != expected:
            notes.append("ROW COUNT MISMATCH")
            failures.append(table)
        if hashes < rows:
            notes.append("dupes=" + str(rows - hashes))
        exp_txt = str(expected) if expected is not None else "-"
        print(
            table.ljust(22),
            str(rows).rjust(9),
            exp_txt.rjust(9),
            str(hashes).rjust(10),
            str(corrupt).rjust(8),
            "  " + "; ".join(notes),
        )

    print("-" * 76)
    print("total rows:", total)
    print("")

    # A reconciliation failure must STOP the pipeline. Bronze silently
    # disagreeing with the source is exactly the failure this layer exists to
    # prevent, and a warning that nobody reads is not a control.
    if failures:
        raise ValueError("Bronze reconciliation FAILED for: " + ", ".join(failures))
    print("Bronze reconciliation PASSED - every table matches the source count.")


from datetime import datetime, timezone

batch = "batch_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
print("Batch id:", batch)
print("")
outcome = build_bronze(batch)
report(outcome)
