"""
INCREMENTAL PIPELINE - MERGE, idempotency, late arrival, failure recovery.

SELF-CONTAINED. Creates workspace.ops.* and workspace.silver_inc.*.
Leaves the main silver.* tables untouched.

--------------------------------------------------------------------------
HOW WE SIMULATE DAILY BATCHES HONESTLY
--------------------------------------------------------------------------
Olist is a static export, so there is no live feed to consume. But we do not
need to invent data - the real orders table already contains a lifecycle log:

    order_purchase_timestamp        when the order was placed
    order_approved_at               when payment cleared
    order_delivered_carrier_date    when the seller handed it over
    order_delivered_customer_date   when it arrived

Those five timestamps record what was TRUE at different points in time. So we
replay them: for a given "as of" date we emit each order showing only the
fields that were actually known by then. Nothing is fabricated - we are
reconstructing states the real data already describes.

That gives us genuine UPDATES to an existing row, which is what makes MERGE
necessary rather than decorative.

--------------------------------------------------------------------------
THE FOUR THINGS THIS PROVES
--------------------------------------------------------------------------
1. IDEMPOTENCY   running the same batch twice changes nothing the second time
2. UPSERT        a later state updates the existing row instead of duplicating
3. LATE ARRIVAL  an OLD batch arriving after a newer one must NOT overwrite it
4. RECOVERY      a batch log records what succeeded, so a crashed run resumes
"""

from pyspark.sql import functions as F

CATALOG = "workspace"
OPS = CATALOG + ".ops"
TARGET = CATALOG + ".silver_inc.orders"
BATCH_LOG = OPS + ".batch_log"

# Keep the demo small - Free Edition has a daily compute quota.
DEMO_MONTH = "2017-06"


# ==========================================================================
# Setup
# ==========================================================================

def setup():
    spark.sql("CREATE SCHEMA IF NOT EXISTS " + OPS)
    spark.sql("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".silver_inc")

    # The batch log is the memory of the pipeline. Without it, a re-run has no
    # way to know what already happened, and "did this batch succeed?" becomes
    # a question you answer by guessing.
    spark.sql(
        "CREATE TABLE IF NOT EXISTS " + BATCH_LOG + " ("
        "  batch_id STRING,"
        "  target_table STRING,"
        "  as_of_date DATE,"
        "  rows_in_batch BIGINT,"
        "  rows_inserted BIGINT,"
        "  rows_updated BIGINT,"
        "  status STRING,"
        "  processed_at TIMESTAMP"
        ") USING DELTA"
    )

    spark.sql("DROP TABLE IF EXISTS " + TARGET)
    spark.sql("DELETE FROM " + BATCH_LOG + " WHERE target_table = '" + TARGET + "'")


# ==========================================================================
# Build a point-in-time snapshot from the real lifecycle timestamps
# ==========================================================================

def snapshot_as_of(as_of_date):
    """
    What did each order look like on `as_of_date`?

    A lifecycle field is shown only if its timestamp had already occurred.
    Anything that had not happened yet is NULL - which is exactly what a real
    feed would have sent that day.

    _event_ts is the newest thing known about the order in this snapshot. It
    is what MERGE uses to decide whether incoming data is newer than what is
    already stored.
    """
    o = spark.table(CATALOG + ".silver.orders").filter(
        F.date_format("order_purchase_timestamp", "yyyy-MM") == DEMO_MONTH
    )

    cutoff = F.to_timestamp(F.lit(as_of_date + " 23:59:59"))

    def known(col):
        return F.when(F.col(col) <= cutoff, F.col(col)).otherwise(F.lit(None).cast("timestamp"))

    snap = (
        o.filter(F.col("order_purchase_timestamp") <= cutoff)
        .select(
            "order_id",
            "customer_id",
            "order_purchase_timestamp",
            known("order_approved_at").alias("order_approved_at"),
            known("order_delivered_carrier_date").alias("order_delivered_carrier_date"),
            known("order_delivered_customer_date").alias("order_delivered_customer_date"),
            "order_estimated_delivery_date",
        )
        # status is DERIVED from what is known, not copied from the final state
        .withColumn(
            "order_status",
            F.when(F.col("order_delivered_customer_date").isNotNull(), F.lit("delivered"))
             .when(F.col("order_delivered_carrier_date").isNotNull(), F.lit("shipped"))
             .when(F.col("order_approved_at").isNotNull(), F.lit("approved"))
             .otherwise(F.lit("created")),
        )
        .withColumn(
            "_event_ts",
            F.greatest(
                F.col("order_purchase_timestamp"),
                F.coalesce(F.col("order_approved_at"), F.col("order_purchase_timestamp")),
                F.coalesce(F.col("order_delivered_carrier_date"), F.col("order_purchase_timestamp")),
                F.coalesce(F.col("order_delivered_customer_date"), F.col("order_purchase_timestamp")),
            ),
        )
    )
    return snap


# ==========================================================================
# The incremental load
# ==========================================================================

def already_processed(batch_id):
    n = spark.sql(
        "SELECT COUNT(*) AS n FROM " + BATCH_LOG +
        " WHERE batch_id = '" + batch_id + "'" +
        " AND target_table = '" + TARGET + "'" +
        " AND status = 'SUCCESS'"
    ).collect()[0]["n"]
    return n > 0


def process_batch(batch_id, as_of_date, allow_replay=False):
    """
    Load one batch into the target using MERGE.

    TWO LAYERS OF IDEMPOTENCY, and they protect against different things:

      1. The batch log. If this batch_id already succeeded we skip entirely.
         This protects against re-running the same job by accident.

      2. The MERGE condition itself. Even if the log were wiped, MERGE only
         updates when the incoming row is NEWER. Re-applying identical data
         changes nothing.

    Belt and braces matters here, because layer 1 is a convention the pipeline
    enforces, while layer 2 is a property of the operation. Conventions get
    bypassed; properties do not.
    """
    if already_processed(batch_id) and not allow_replay:
        print("  SKIP  " + batch_id + " already applied (batch log)")
        return

    src = snapshot_as_of(as_of_date)
    rows_in = src.count()

    first_load = not spark.catalog.tableExists(TARGET)
    if first_load:
        src.write.format("delta").mode("overwrite").saveAsTable(TARGET)
        inserted, updated = rows_in, 0
    else:
        before = spark.table(TARGET).count()
        src.createOrReplaceTempView("incoming")

        # The heart of the whole phase.
        #
        # "WHEN MATCHED AND s._event_ts > t._event_ts" is what makes late,
        # out-of-order arrival safe. Without that condition an old batch
        # replayed after a newer one would silently roll the row BACKWARDS -
        # a delivered order would revert to "created" and nothing would error.
        spark.sql(
            "MERGE INTO " + TARGET + " t "
            "USING incoming s ON t.order_id = s.order_id "
            "WHEN MATCHED AND s._event_ts > t._event_ts THEN UPDATE SET * "
            "WHEN NOT MATCHED THEN INSERT *"
        )

        # Read the REAL numbers from Delta rather than inferring them.
        #
        # The first version of this computed updated = rows_in - inserted,
        # which assumes every row that was not inserted must have been
        # updated. That is wrong: a row can arrive, MATCH, and still not be
        # written because it was not newer. On the 2017-06-30 batch the
        # inferred figure said 1,780 updates; Delta reported 1,199.
        #
        # operationMetrics is the engine's own account of what it did. Never
        # infer a number the system will tell you exactly.
        metrics = (
            spark.sql("DESCRIBE HISTORY " + TARGET)
            .orderBy(F.col("version").desc())
            .select("operationMetrics")
            .first()["operationMetrics"]
        )
        inserted = int(metrics.get("numTargetRowsInserted", 0))
        updated = int(metrics.get("numTargetRowsUpdated", 0))

    spark.sql(
        "INSERT INTO " + BATCH_LOG + " VALUES ('" + batch_id + "', '" + TARGET + "', "
        "DATE'" + as_of_date + "', " + str(rows_in) + ", " + str(inserted) + ", "
        + str(max(updated, 0)) + ", 'SUCCESS', current_timestamp())"
    )

    print("  OK    " + batch_id + "  in=" + str(rows_in)
          + "  inserted=" + str(inserted) + "  updated=" + str(max(updated, 0)))


def status_counts(label):
    print("")
    print("  state after " + label + ":")
    (spark.table(TARGET)
        .groupBy("order_status").count()
        .orderBy("order_status")
        .show(truncate=False))


# ==========================================================================
# Demonstrations
# ==========================================================================

setup()

print("=" * 78)
print("DEMO 1 - three sequential daily batches (normal incremental load)")
print("=" * 78)
process_batch("b_2017-06-15", "2017-06-15")
process_batch("b_2017-06-30", "2017-06-30")
process_batch("b_2017-07-31", "2017-07-31")
status_counts("three batches")

print("")
print("=" * 78)
print("DEMO 2 - IDEMPOTENCY: re-run the last batch")
print("=" * 78)
before = spark.table(TARGET).count()
process_batch("b_2017-07-31", "2017-07-31")
after = spark.table(TARGET).count()
print("  rows before=" + str(before) + "  after=" + str(after)
      + "   -> " + ("IDEMPOTENT" if before == after else "BROKEN"))

print("")
print("=" * 78)
print("DEMO 3 - IDEMPOTENCY WITHOUT THE LOG: force a replay")
print("=" * 78)
print("  Bypassing the batch log to prove MERGE alone is safe.")
delivered_before = spark.table(TARGET).filter("order_status = 'delivered'").count()
process_batch("b_2017-07-31", "2017-07-31", allow_replay=True)
delivered_after = spark.table(TARGET).filter("order_status = 'delivered'").count()
print("  delivered before=" + str(delivered_before) + "  after=" + str(delivered_after)
      + "   -> " + ("SAFE" if delivered_before == delivered_after else "BROKEN"))

print("")
print("=" * 78)
print("DEMO 4 - LATE ARRIVAL: an OLD batch turns up after a newer one")
print("=" * 78)
print("  Replaying the 2017-06-15 snapshot, where most orders were not yet")
print("  delivered. It must NOT roll rows backwards.")
d_before = spark.table(TARGET).filter("order_status = 'delivered'").count()
process_batch("b_2017-06-15", "2017-06-15", allow_replay=True)
d_after = spark.table(TARGET).filter("order_status = 'delivered'").count()
print("  delivered before=" + str(d_before) + "  after=" + str(d_after)
      + "   -> " + ("NO REGRESSION" if d_after >= d_before else "DATA ROLLED BACK"))
status_counts("late arrival")

print("")
print("=" * 78)
print("DEMO 5 - RECOVERY: the batch log is the resume point")
print("=" * 78)
spark.sql(
    "SELECT batch_id, as_of_date, rows_in_batch, rows_inserted, status, processed_at "
    "FROM " + BATCH_LOG + " WHERE target_table = '" + TARGET + "' "
    "ORDER BY processed_at"
).show(truncate=False)

print("")
print("=" * 78)
print("DEMO 6 - TIME TRAVEL: the target's own version history")
print("=" * 78)
spark.sql("DESCRIBE HISTORY " + TARGET).select(
    "version", "operation", "operationMetrics"
).show(10, truncate=False)
