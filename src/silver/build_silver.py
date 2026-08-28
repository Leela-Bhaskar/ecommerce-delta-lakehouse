"""
SILVER BUILD - apply the rules to the real Bronze tables.

SELF-CONTAINED. Paste this into a notebook cell and run it. Nothing else
needs to have run first.

(silver_rules.py is the teaching/test version of the four rules. This file
carries its own copy so a notebook restart cannot break it.)

--------------------------------------------------------------------------
WHAT THIS ADDS ON TOP OF THE RULES
--------------------------------------------------------------------------
1. Casting for the four tables the rules file did not cover.
2. A JOIN - product categories arrive in Portuguese and we attach the English
   names. This is the first place Silver combines two tables.
3. DERIVED COLUMNS on orders - delivery_days, delay_days, is_late. These do
   not exist in the source. They are computed once here so that every Gold
   query and every analyst uses the SAME definition of "late", rather than
   each person re-deriving it slightly differently.
4. VALIDATION - checks that run against the real data and report violations
   instead of silently passing them downstream.
"""

from pyspark.sql import functions as F
from pyspark.sql import Window

CATALOG = "workspace"
BRONZE = CATALOG + ".bronze"
SILVER = CATALOG + ".silver"


# ==========================================================================
# The four rules from silver_rules.py, included here so this script is
# SELF-CONTAINED.
#
# The first version of this file assumed silver_rules.py had already run in
# the same notebook session. That is a bad dependency: it is invisible, and
# it breaks the moment the notebook restarts (NameError: cast_customers is
# not defined). A pipeline step should be runnable on its own.
# ==========================================================================

def cast_customers(df):
    return df.select(
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.trim(F.col("customer_unique_id")).alias("customer_unique_id"),
        F.col("customer_zip_code_prefix").cast("int").alias("customer_zip_code_prefix"),
        F.trim(F.col("customer_city")).alias("customer_city"),
        F.upper(F.trim(F.col("customer_state"))).alias("customer_state"),
    )


def cast_orders(df):
    return df.select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.lower(F.trim(F.col("order_status"))).alias("order_status"),
        F.col("order_purchase_timestamp").cast("timestamp").alias("order_purchase_timestamp"),
        F.col("order_approved_at").cast("timestamp").alias("order_approved_at"),
        F.col("order_delivered_carrier_date").cast("timestamp").alias("order_delivered_carrier_date"),
        F.col("order_delivered_customer_date").cast("timestamp").alias("order_delivered_customer_date"),
        F.col("order_estimated_delivery_date").cast("timestamp").alias("order_estimated_delivery_date"),
    )


def resolve_geolocation(df):
    """Median lat/lng (robust to outliers) + most frequent city/state."""
    typed = df.select(
        F.col("geolocation_zip_code_prefix").cast("int").alias("geolocation_zip_code_prefix"),
        F.col("geolocation_lat").cast("double").alias("geolocation_lat"),
        F.col("geolocation_lng").cast("double").alias("geolocation_lng"),
        F.trim(F.col("geolocation_city")).alias("geolocation_city"),
        F.upper(F.trim(F.col("geolocation_state"))).alias("geolocation_state"),
    )
    return typed.groupBy("geolocation_zip_code_prefix").agg(
        F.percentile_approx("geolocation_lat", 0.5).alias("geolocation_lat"),
        F.percentile_approx("geolocation_lng", 0.5).alias("geolocation_lng"),
        F.mode("geolocation_city").alias("geolocation_city"),
        F.mode("geolocation_state").alias("geolocation_state"),
    )


def rank_reviews(df):
    """
    Rank every review version per review_id, newest first, WITHOUT dropping any.

    Split out from dedupe_reviews so the losing versions can be captured rather
    than silently discarded. A row that leaves the pipeline should always be
    recorded somewhere with a reason - that is the whole point of quarantine.
    """
    typed = df.select(
        F.trim(F.col("review_id")).alias("review_id"),
        F.trim(F.col("order_id")).alias("order_id"),
        F.col("review_score").cast("int").alias("review_score"),
        F.col("review_comment_title").alias("review_comment_title"),
        F.col("review_comment_message").alias("review_comment_message"),
        F.col("review_creation_date").cast("timestamp").alias("review_creation_date"),
        F.col("review_answer_timestamp").cast("timestamp").alias("review_answer_timestamp"),
    )
    newest_first = Window.partitionBy("review_id").orderBy(
        F.col("review_answer_timestamp").desc_nulls_last(),
        F.col("review_creation_date").desc_nulls_last(),
        F.col("review_score").desc_nulls_last(),
        F.col("review_comment_message").desc_nulls_last(),
    )
    return typed.withColumn("_rn", F.row_number().over(newest_first))


def dedupe_reviews(df):
    """review_id is not unique. Keep the latest version, deterministically."""
    typed = df.select(
        F.trim(F.col("review_id")).alias("review_id"),
        F.trim(F.col("order_id")).alias("order_id"),
        F.col("review_score").cast("int").alias("review_score"),
        F.col("review_comment_title").alias("review_comment_title"),
        F.col("review_comment_message").alias("review_comment_message"),
        F.col("review_creation_date").cast("timestamp").alias("review_creation_date"),
        F.col("review_answer_timestamp").cast("timestamp").alias("review_answer_timestamp"),
    )
    newest_first = Window.partitionBy("review_id").orderBy(
        F.col("review_answer_timestamp").desc_nulls_last(),
        F.col("review_creation_date").desc_nulls_last(),
        F.col("review_score").desc_nulls_last(),
        F.col("review_comment_message").desc_nulls_last(),
    )
    return (
        typed
        .withColumn("_rn", F.row_number().over(newest_first))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


# ==========================================================================
# Casting for the remaining tables
# ==========================================================================

def cast_order_items(df):
    return df.select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.col("order_item_id").cast("int").alias("order_item_id"),
        F.trim(F.col("product_id")).alias("product_id"),
        F.trim(F.col("seller_id")).alias("seller_id"),
        F.col("shipping_limit_date").cast("timestamp").alias("shipping_limit_date"),
        F.col("price").cast("double").alias("price"),
        F.col("freight_value").cast("double").alias("freight_value"),
    )


def cast_order_payments(df):
    return df.select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.col("payment_sequential").cast("int").alias("payment_sequential"),
        F.lower(F.trim(F.col("payment_type"))).alias("payment_type"),
        F.col("payment_installments").cast("int").alias("payment_installments"),
        F.col("payment_value").cast("double").alias("payment_value"),
    )


def cast_sellers(df):
    return df.select(
        F.trim(F.col("seller_id")).alias("seller_id"),
        F.col("seller_zip_code_prefix").cast("int").alias("seller_zip_code_prefix"),
        F.trim(F.col("seller_city")).alias("seller_city"),
        F.upper(F.trim(F.col("seller_state"))).alias("seller_state"),
    )


# The supplied translation table covers 71 categories. The products table
# contains 73. These two are genuinely absent from the reference data.
#
# We add them here rather than leave 13 products uncategorised. This is a
# deliberate, documented extension of reference data - NOT source data - and
# it lives in code so it is visible in review and in git history. Silently
# patching values inside a transformation is how undocumented business logic
# gets lost.
CATEGORY_TRANSLATION_ADDITIONS = [
    ("portateis_cozinha_e_preparadores_de_alimentos", "portable_kitchen_and_food_preparers"),
    ("pc_gamer", "pc_gamer"),
]


def cast_products(df, translation_df):
    """
    Products carry a Portuguese category name. The translation table maps it
    to English.

    LEFT join, not inner: an inner join would DELETE any product whose
    category has no translation. Losing rows during a lookup is one of the
    most common silent bugs in a pipeline - the row count drops and nobody
    notices. A left join keeps every product and leaves the English name null
    if the lookup misses, which the validation step below then counts.

    NOTE ON THE 610 NULL CATEGORIES: those products have no category in the
    source at all. That is missing data, not a failed lookup, and we leave it
    NULL rather than inventing a value. Gold can group them as "unknown" for
    reporting; Silver stays faithful to what arrived.
    """
    typed = df.select(
        F.trim(F.col("product_id")).alias("product_id"),
        F.trim(F.col("product_category_name")).alias("product_category_name"),
        F.col("product_name_lenght").cast("int").alias("product_name_length"),
        F.col("product_description_lenght").cast("int").alias("product_description_length"),
        F.col("product_photos_qty").cast("int").alias("product_photos_qty"),
        F.col("product_weight_g").cast("double").alias("product_weight_g"),
        F.col("product_length_cm").cast("double").alias("product_length_cm"),
        F.col("product_height_cm").cast("double").alias("product_height_cm"),
        F.col("product_width_cm").cast("double").alias("product_width_cm"),
    )

    trans = translation_df.select(
        F.trim(F.col("product_category_name")).alias("product_category_name"),
        F.trim(F.col("product_category_name_english")).alias("product_category_english"),
    )

    additions = spark.createDataFrame(
        CATEGORY_TRANSLATION_ADDITIONS,
        ["product_category_name", "product_category_english"],
    )
    trans = trans.unionByName(additions)

    return typed.join(trans, on="product_category_name", how="left")


# ==========================================================================
# Derived columns - the business definitions live HERE, once
# ==========================================================================

def add_delivery_metrics(orders_df):
    """
    Three columns that do not exist in the source but drive the whole
    delivery-performance story.

        delivery_days   how long the customer actually waited
        promised_days   how long they were told they would wait
        delay_days      actual minus promised. POSITIVE means LATE.
        is_late         true when the order arrived after the estimate

    Why compute them once here instead of in each query:
    if five analysts each write their own "late" logic, you get five different
    numbers in five different reports and nobody can say which is right. One
    definition, defined in Silver, used everywhere. That is what an analytics
    engineer means by a single source of truth.

    Undelivered orders get NULL, not zero. Zero would say "delivered on the
    day it was ordered", which is false. Null says "we do not know yet",
    which is true.
    """
    return (
        orders_df
        .withColumn(
            "delivery_days",
            F.datediff(F.col("order_delivered_customer_date"), F.col("order_purchase_timestamp")),
        )
        .withColumn(
            "promised_days",
            F.datediff(F.col("order_estimated_delivery_date"), F.col("order_purchase_timestamp")),
        )
        .withColumn(
            "delay_days",
            F.datediff(F.col("order_delivered_customer_date"), F.col("order_estimated_delivery_date")),
        )
        .withColumn(
            "is_late",
            F.when(F.col("order_delivered_customer_date").isNull(), None)
             .otherwise(F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date")),
        )
    )


# ==========================================================================
# Validation - report problems, do not hide them
# ==========================================================================

def validate(name, df, checks):
    """
    Run every check for a table in ONE pass.

    THE OPTIMISATION, and why it matters:

    The obvious way to write this is a loop:

        for label, condition in checks:
            bad = df.filter(condition).count()      # <-- one FULL SCAN each

    Every .count() is a separate Spark job that reads the entire table. Ten
    checks means reading the same table ten times. The data has not changed
    between them - we are just asking ten questions about it.

    Instead we ask all ten questions in a single aggregation. For each check
    we emit 1 when the row is bad and 0 when it is fine, then sum those
    columns. Spark reads the table ONCE and computes every answer in the same
    pass.

    This is the single most common performance mistake in PySpark code:
    triggering many actions where one would do. Actions (count, collect,
    show, write) each start a job; transformations (select, filter, withColumn)
    are lazy and cost nothing until an action runs.
    """
    if not checks:
        return []

    exprs = [
        F.sum(F.when(condition, 1).otherwise(0)).alias("chk_" + str(i))
        for i, (label, condition) in enumerate(checks)
    ]
    row = df.agg(*exprs).collect()[0]

    return [(name, label, row["chk_" + str(i)] or 0)
            for i, (label, condition) in enumerate(checks)]


def build_quarantine(b, silver):
    """
    Every row that leaves the pipeline is recorded here with a reason.

    WHY THIS EXISTS
    ---------------
    Dropping rows is normal. Dropping them SILENTLY is not. If a row vanishes
    between Bronze and Silver and nothing records why, the row count changes
    and nobody can explain it - which is exactly the failure mode the Bronze
    reconciliation bug taught us to distrust.

    Two categories, both real in this dataset:

      superseded_review_version   an older version of a review that a newer one
                                  replaced during deduplication. Not corrupt -
                                  just no longer current. 814 of them.

      hard rule failures          rows that violate a rule Silver refuses to
                                  pass on (impossible timestamps, non-positive
                                  price). EXPECTED TO BE ZERO on this dataset,
                                  and that is a result worth recording, not an
                                  empty table worth hiding.
    """
    ranked = rank_reviews(b["order_reviews"])
    superseded = (
        ranked.filter(F.col("_rn") > 1)
        .select(
            F.lit("order_reviews").alias("source_table"),
            F.col("review_id").alias("record_key"),
            F.lit("superseded_review_version").alias("reject_reason"),
        )
    )

    o = silver["orders"]
    bad_orders = (
        o.filter(F.col("order_delivered_customer_date") < F.col("order_purchase_timestamp"))
        .select(
            F.lit("orders").alias("source_table"),
            F.col("order_id").alias("record_key"),
            F.lit("delivered_before_purchased").alias("reject_reason"),
        )
    )

    oi = silver["order_items"]
    bad_items = (
        oi.filter(F.col("price").isNull() | (F.col("price") <= 0))
        .select(
            F.lit("order_items").alias("source_table"),
            F.concat_ws("-", F.col("order_id"), F.col("order_item_id")).alias("record_key"),
            F.lit("price_null_or_not_positive").alias("reject_reason"),
        )
    )

    return (
        superseded.unionByName(bad_orders).unionByName(bad_items)
        .withColumn("_quarantined_at", F.current_timestamp())
    )


def build_silver():
    spark.sql("CREATE SCHEMA IF NOT EXISTS " + SILVER)

    b = {}
    for t in ["customers", "orders", "order_items", "order_payments",
              "order_reviews", "products", "sellers", "geolocation",
              "category_translation"]:
        b[t] = spark.table(BRONZE + "." + t)

    silver = {}
    silver["customers"] = cast_customers(b["customers"])
    silver["orders"] = add_delivery_metrics(cast_orders(b["orders"]))
    silver["order_items"] = cast_order_items(b["order_items"])
    silver["order_payments"] = cast_order_payments(b["order_payments"])
    silver["order_reviews"] = dedupe_reviews(b["order_reviews"])
    silver["sellers"] = cast_sellers(b["sellers"])
    silver["geolocation"] = resolve_geolocation(b["geolocation"])
    silver["products"] = cast_products(b["products"], b["category_translation"])

    counts = []
    for name, df in silver.items():
        target = SILVER + "." + name
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
        counts.append((name, spark.table(target).count()))
        print("  wrote", name)

    q = build_quarantine(b, silver)
    q.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .saveAsTable(SILVER + ".q_rejects")
    print("  wrote q_rejects")

    return counts


def run_validation():
    o = spark.table(SILVER + ".orders")
    oi = spark.table(SILVER + ".order_items")
    p = spark.table(SILVER + ".products")
    c = spark.table(SILVER + ".customers")

    findings = []

    findings = findings + validate("orders", o, [
        ("order_id is null", F.col("order_id").isNull()),
        ("delivered BEFORE purchased (impossible)",
         F.col("order_delivered_customer_date") < F.col("order_purchase_timestamp")),
        ("negative delivery_days", F.col("delivery_days") < 0),
    ])

    findings = findings + validate("order_items", oi, [
        ("price is null", F.col("price").isNull()),
        ("price <= 0", F.col("price") <= 0),
        ("negative freight", F.col("freight_value") < 0),
    ])

    # These were ONE check reporting 623. That number hid two unrelated
    # defects: 610 products with no category in the source, and 13 whose
    # category was missing from the lookup table. Only the second was
    # fixable. A check that lumps different causes together tells you
    # something is wrong but not what to do about it - so we split it.
    findings = findings + validate("products", p, [
        ("no category in source (expected ~610)",
         F.col("product_category_name").isNull()),
        ("category present but lookup MISSED it (must be 0)",
         F.col("product_category_name").isNotNull() & F.col("product_category_english").isNull()),
    ])

    # Referential integrity: every order_item must point at a real order.
    orphan_items = oi.join(o.select("order_id"), on="order_id", how="left_anti").count()
    findings.append(("order_items", "orphan order_id (not in orders)", orphan_items))

    # Every order must point at a real customer.
    orphan_orders = o.join(c.select("customer_id"), on="customer_id", how="left_anti").count()
    findings.append(("orders", "orphan customer_id (not in customers)", orphan_orders))

    return findings


print("Building Silver...")
print("")
counts = build_silver()

print("")
print("SILVER TABLES")
print("-" * 46)
for name, n in counts:
    print("  " + name.ljust(22) + str(n).rjust(12))

print("")
print("VALIDATION (counts are BAD rows - zero is good)")
print("-" * 72)
for table, label, bad in run_validation():
    flag = "" if bad == 0 else "   <-- investigate"
    print("  " + table.ljust(14) + label.ljust(42) + str(bad).rjust(8) + flag)
print("-" * 72)

print("")
print("QUARANTINE - every row that left the pipeline, with a reason")
print("-" * 72)
spark.sql(
    "SELECT source_table, reject_reason, COUNT(*) AS rows "
    "FROM " + SILVER + ".q_rejects GROUP BY source_table, reject_reason "
    "ORDER BY rows DESC"
).show(truncate=False)
print("  total quarantined:", spark.table(SILVER + ".q_rejects").count())
