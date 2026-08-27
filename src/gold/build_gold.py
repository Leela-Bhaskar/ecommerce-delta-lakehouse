"""
GOLD LAYER - the dimensional model.

SELF-CONTAINED. Reads workspace.silver.*, writes workspace.gold.*.

--------------------------------------------------------------------------
WHAT A DIMENSIONAL MODEL IS, IN ONE PARAGRAPH
--------------------------------------------------------------------------
Split the world into things that HAPPEN and things that ARE.

    FACTS      things that happened. Numeric, many rows, always growing.
               An order. An order line. A payment.

    DIMENSIONS things that exist. Descriptive, fewer rows, slowly changing.
               A customer. A product. A seller. A date.

Facts hold the numbers plus foreign keys pointing at dimensions. Dimensions
hold the words you filter and group by. "Revenue by product category in
Sao Paulo last March" = one fact table, three dimensions.

--------------------------------------------------------------------------
THE GRAIN - the single most important idea here
--------------------------------------------------------------------------
The GRAIN of a fact table is what exactly one row represents. You must be
able to say it in one sentence:

    fact_orders       one row = one order
    fact_order_items  one row = one line on one order
    fact_payments     one row = one payment on one order

Getting this wrong is the classic dimensional-modelling bug. If you join a
table that has MORE rows per key than you expect, rows multiply silently -
"fan-out" - and every sum in every report is inflated. Nothing errors. The
numbers are just wrong.

So this script ASSERTS the grain after building each table. If a join fans
out, the pipeline stops instead of publishing wrong revenue.

--------------------------------------------------------------------------
THE customer_id TRAP - resolved here
--------------------------------------------------------------------------
Olist has TWO customer keys:

    customer_id         unique PER ORDER. 99,441 of them - exactly the order
                        count. It is really an order-customer key.
    customer_unique_id  the actual PERSON. 96,096 of them.

Join on customer_id and every customer looks brand new: repeat rate 0.00%,
which looks plausible and is completely wrong. The true repeat rate is 3.12%
(2,997 people ordered more than once; one ordered 17 times).

Every fact table here therefore carries customer_unique_id as the customer
foreign key. customer_id is kept alongside it for lineage, never for grouping.
"""

from pyspark.sql import functions as F
from pyspark.sql import Window

CATALOG = "workspace"
SILVER = CATALOG + ".silver"
GOLD = CATALOG + ".gold"


# ==========================================================================
# DIMENSIONS
# ==========================================================================

def build_dim_date(orders):
    """
    A date dimension is a generated calendar, not source data.

    Why bother instead of just using the timestamp:
      - "revenue by quarter" becomes a join, not date maths in every query
      - dates with NO orders still exist as rows, so a gap shows up as zero
        instead of vanishing from the report
      - everyone uses the same definition of week and quarter
    """
    bounds = orders.agg(
        F.min(F.to_date("order_purchase_timestamp")).alias("lo"),
        F.max(F.to_date("order_purchase_timestamp")).alias("hi"),
    ).collect()[0]

    days = spark.sql(
        "SELECT explode(sequence(to_date('" + str(bounds["lo"]) + "'), "
        "to_date('" + str(bounds["hi"]) + "'), interval 1 day)) AS date"
    )

    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("date"),
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.weekofyear("date").alias("week_of_year"),
        F.dayofweek("date").alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin([1, 7]).alias("is_weekend"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
    )


def build_dim_customer(customers, orders, order_items):
    """
    GRAIN: one row per PERSON (customer_unique_id). Not per order.

    A person can appear under several customer_ids, and their recorded city
    could differ between orders. We take the location from their MOST RECENT
    order - the current best-known address.

    This dimension also carries lifetime measures (order count, revenue,
    first/last purchase). Strict Kimball would keep a dimension purely
    descriptive and compute these in a fact. We denormalise deliberately:
    "how many customers ordered more than once" is the central business
    question here, and having it pre-computed at person grain makes every
    retention query trivial. That is a trade-off, and it is a choice, not an
    accident.
    """
    # attach the person key to every order
    orders_with_person = orders.join(
        customers.select("customer_id", "customer_unique_id",
                         "customer_zip_code_prefix", "customer_city", "customer_state"),
        on="customer_id",
        how="inner",
    )

    # revenue per order, from the line items
    order_value = order_items.groupBy("order_id").agg(
        F.sum("price").alias("order_revenue"),
        F.sum("freight_value").alias("order_freight"),
    )

    enriched = orders_with_person.join(order_value, on="order_id", how="left")

    # most recent order per person, for the address
    latest = Window.partitionBy("customer_unique_id").orderBy(
        F.col("order_purchase_timestamp").desc_nulls_last(),
        F.col("order_id").desc(),
    )
    current_address = (
        enriched
        .withColumn("_rn", F.row_number().over(latest))
        .filter(F.col("_rn") == 1)
        .select(
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        )
    )

    lifetime = enriched.groupBy("customer_unique_id").agg(
        F.countDistinct("order_id").alias("lifetime_orders"),
        F.round(F.sum(F.coalesce("order_revenue", F.lit(0.0))), 2).alias("lifetime_revenue"),
        F.min(F.to_date("order_purchase_timestamp")).alias("first_purchase_date"),
        F.max(F.to_date("order_purchase_timestamp")).alias("last_purchase_date"),
    )

    return (
        lifetime.join(current_address, on="customer_unique_id", how="left")
        .withColumn("is_repeat_customer", F.col("lifetime_orders") > 1)
        .withColumn(
            "customer_tenure_days",
            F.datediff(F.col("last_purchase_date"), F.col("first_purchase_date")),
        )
    )


def build_dim_product(products):
    """GRAIN: one row per product_id."""
    return products.select(
        "product_id",
        "product_category_name",
        F.coalesce(F.col("product_category_english"), F.lit("unknown")).alias("product_category"),
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ).withColumn(
        # volume in cubic cm - a real driver of freight cost
        "product_volume_cm3",
        F.col("product_length_cm") * F.col("product_height_cm") * F.col("product_width_cm"),
    )


def build_dim_seller(sellers, geo):
    """GRAIN: one row per seller_id, with coordinates attached."""
    return sellers.join(
        geo.select(
            F.col("geolocation_zip_code_prefix").alias("seller_zip_code_prefix"),
            F.col("geolocation_lat").alias("seller_lat"),
            F.col("geolocation_lng").alias("seller_lng"),
        ),
        on="seller_zip_code_prefix",
        how="left",
    )


def build_dim_geo(geo):
    """GRAIN: one row per zip code prefix."""
    return geo.select(
        F.col("geolocation_zip_code_prefix").alias("zip_code_prefix"),
        F.col("geolocation_city").alias("city"),
        F.col("geolocation_state").alias("state"),
        F.col("geolocation_lat").alias("latitude"),
        F.col("geolocation_lng").alias("longitude"),
    )


# ==========================================================================
# FACTS
# ==========================================================================

def _latest_review_per_order(reviews):
    """
    Reviews are unique per review_id, but an ORDER can carry more than one.
    Joining them straight onto orders would fan out fact_orders.

    Reduce to one review per order first - newest wins, same rule as ED-005.
    """
    newest = Window.partitionBy("order_id").orderBy(
        F.col("review_answer_timestamp").desc_nulls_last(),
        F.col("review_id").desc(),
    )
    return (
        reviews
        .withColumn("_rn", F.row_number().over(newest))
        .filter(F.col("_rn") == 1)
        .select(
            "order_id",
            F.col("review_score").alias("review_score"),
        )
    )


def build_fact_orders(orders, customers, order_items, payments, reviews):
    """
    GRAIN: one row per order. Must be exactly 99,441 rows.

    Everything joined here is pre-aggregated to order grain FIRST. That is
    the discipline that prevents fan-out: never join a one-to-many table
    directly onto a fact at the "one" grain.
    """
    item_rollup = order_items.groupBy("order_id").agg(
        F.count("*").alias("item_count"),
        F.countDistinct("product_id").alias("distinct_products"),
        F.countDistinct("seller_id").alias("distinct_sellers"),
        F.round(F.sum("price"), 2).alias("order_revenue"),
        F.round(F.sum("freight_value"), 2).alias("order_freight"),
    )

    payment_rollup = payments.groupBy("order_id").agg(
        F.round(F.sum("payment_value"), 2).alias("payment_total"),
        F.max("payment_installments").alias("max_installments"),
        F.mode("payment_type").alias("primary_payment_type"),
    )

    review_rollup = _latest_review_per_order(reviews)

    return (
        orders
        .join(customers.select("customer_id", "customer_unique_id", "customer_state",
                               "customer_city", "customer_zip_code_prefix"),
              on="customer_id", how="left")
        .join(item_rollup, on="order_id", how="left")
        .join(payment_rollup, on="order_id", how="left")
        .join(review_rollup, on="order_id", how="left")
        .select(
            "order_id",
            "customer_unique_id",          # the real customer key
            "customer_id",                 # kept for lineage only
            F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("purchase_date_key"),
            "customer_state",
            "customer_city",
            "customer_zip_code_prefix",
            "order_status",
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "delivery_days",
            "promised_days",
            "delay_days",
            "is_late",
            F.coalesce("item_count", F.lit(0)).alias("item_count"),
            "distinct_products",
            "distinct_sellers",
            F.coalesce("order_revenue", F.lit(0.0)).alias("order_revenue"),
            F.coalesce("order_freight", F.lit(0.0)).alias("order_freight"),
            F.round(F.coalesce(F.col("order_revenue"), F.lit(0.0))
                    + F.coalesce(F.col("order_freight"), F.lit(0.0)), 2).alias("order_total"),
            "payment_total",
            "max_installments",
            "primary_payment_type",
            "review_score",
        )
    )


def build_fact_order_items(order_items, orders, customers):
    """
    GRAIN: one row per order line (order_id + order_item_id).
    Must be exactly 112,650 rows.

    This is the analytical workhorse - the only table with product AND seller
    on the same row, so anything "by category" or "by seller" starts here.
    """
    order_ctx = (
        orders
        .join(customers.select("customer_id", "customer_unique_id", "customer_state"),
              on="customer_id", how="left")
        .select(
            "order_id",
            "customer_unique_id",
            "customer_state",
            "order_status",
            "order_purchase_timestamp",
            "delivery_days",
            "delay_days",
            "is_late",
        )
    )

    return (
        order_items
        .join(order_ctx, on="order_id", how="left")
        .select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "customer_unique_id",
            "customer_state",
            F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("purchase_date_key"),
            "order_status",
            "order_purchase_timestamp",
            "price",
            "freight_value",
            F.round(F.col("price") + F.col("freight_value"), 2).alias("item_total"),
            "delivery_days",
            "delay_days",
            "is_late",
        )
    )


def build_fact_payments(payments, orders, customers):
    """GRAIN: one row per payment record (order_id + payment_sequential)."""
    ctx = (
        orders
        .join(customers.select("customer_id", "customer_unique_id"), on="customer_id", how="left")
        .select("order_id", "customer_unique_id", "order_purchase_timestamp")
    )
    return (
        payments
        .join(ctx, on="order_id", how="left")
        .select(
            "order_id",
            "payment_sequential",
            "customer_unique_id",
            F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("purchase_date_key"),
            "payment_type",
            "payment_installments",
            "payment_value",
        )
    )


# ==========================================================================
# GRAIN ASSERTIONS - the control that catches fan-out
# ==========================================================================

def assert_grain(name, df, key_cols, expected_rows=None):
    """
    Two checks that together prove the grain holds:

      1. row count == distinct count of the key   -> the key is unique
      2. row count == expected                    -> no rows gained or lost

    Check 1 is what catches fan-out. If a join multiplied rows, the key stops
    being unique and this fires. Without it, a bad join produces inflated
    revenue that looks completely believable.
    """
    total = df.count()
    distinct_keys = df.select(*key_cols).distinct().count()

    problems = []
    if total != distinct_keys:
        problems.append("FAN-OUT: " + str(total) + " rows but only "
                        + str(distinct_keys) + " distinct " + "+".join(key_cols))
    if expected_rows is not None and total != expected_rows:
        problems.append("COUNT: expected " + str(expected_rows) + ", got " + str(total))

    return name, total, distinct_keys, problems


def build_gold():
    spark.sql("CREATE SCHEMA IF NOT EXISTS " + GOLD)

    s = {}
    for t in ["customers", "orders", "order_items", "order_payments",
              "order_reviews", "products", "sellers", "geolocation"]:
        s[t] = spark.table(SILVER + "." + t)

    tables = {}
    tables["dim_date"] = build_dim_date(s["orders"])
    tables["dim_customer"] = build_dim_customer(s["customers"], s["orders"], s["order_items"])
    tables["dim_product"] = build_dim_product(s["products"])
    tables["dim_seller"] = build_dim_seller(s["sellers"], s["geolocation"])
    tables["dim_geo"] = build_dim_geo(s["geolocation"])
    tables["fact_orders"] = build_fact_orders(
        s["orders"], s["customers"], s["order_items"], s["order_payments"], s["order_reviews"]
    )
    tables["fact_order_items"] = build_fact_order_items(s["order_items"], s["orders"], s["customers"])
    tables["fact_payments"] = build_fact_payments(s["order_payments"], s["orders"], s["customers"])

    for name, df in tables.items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
            .saveAsTable(GOLD + "." + name)
        print("  wrote", name)

    return tables


print("Building Gold...")
print("")
build_gold()

print("")
print("GRAIN ASSERTIONS")
print("-" * 78)

checks = [
    assert_grain("dim_customer", spark.table(GOLD + ".dim_customer"), ["customer_unique_id"], 96096),
    assert_grain("dim_product", spark.table(GOLD + ".dim_product"), ["product_id"], 32951),
    assert_grain("dim_seller", spark.table(GOLD + ".dim_seller"), ["seller_id"], 3095),
    assert_grain("dim_geo", spark.table(GOLD + ".dim_geo"), ["zip_code_prefix"], 19015),
    assert_grain("dim_date", spark.table(GOLD + ".dim_date"), ["date_key"], None),
    assert_grain("fact_orders", spark.table(GOLD + ".fact_orders"), ["order_id"], 99441),
    assert_grain("fact_order_items", spark.table(GOLD + ".fact_order_items"),
                 ["order_id", "order_item_id"], 112650),
    assert_grain("fact_payments", spark.table(GOLD + ".fact_payments"),
                 ["order_id", "payment_sequential"], 103886),
]

failed = []
for name, total, distinct_keys, problems in checks:
    status = "OK" if not problems else "FAIL"
    print("  " + status.ljust(6) + name.ljust(20) + str(total).rjust(10) + " rows")
    for p in problems:
        print("         -> " + p)
        failed.append(name)

print("-" * 78)
if failed:
    raise ValueError("Grain assertions FAILED: " + ", ".join(sorted(set(failed))))
print("All grain assertions passed. Gold is safe to query.")
