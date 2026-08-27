"""
SILVER LAYER - the rules. This is yours to write, Leela.

Run this file as a Databricks notebook cell. It ends with a test harness that
tells you how many rules pass.

--------------------------------------------------------------------------
WHAT SILVER IS FOR
--------------------------------------------------------------------------
Bronze kept everything as text, exactly as it arrived. Nothing was decided.

Silver is where the decisions happen: what type is this really, which row wins
when two disagree, what counts as valid. Every decision here is a rule someone
could argue with - so every rule gets written down, and every rule gets a test.

The difference between Silver and "cleaning the data" is that cleaning is
something you do once in a notebook and forget. A rule is something that runs
every day, that you can point at, and that fails loudly when reality changes.

--------------------------------------------------------------------------
HOW THIS FILE WORKS
--------------------------------------------------------------------------
RULE 0 is written for you, complete and working. Read it, run it, see it pass.

RULES 1, 2 and 3 are yours. They get harder in order. Do them in order.

Run the file to see your score:

        rule 0 (worked example) .... PASS
        rule 1 cast_orders ......... not written yet
        ...

Do not move to Phase 4 until all four pass.
"""

from pyspark.sql import functions as F
from pyspark.sql import Window


# ==========================================================================
# RULE 0 - WORKED EXAMPLE. Already done. Read this before writing anything.
# ==========================================================================

def cast_customers(df):
    """
    Bronze gave us every column as a string. Turn the customer table into
    proper types and trim whitespace.

    The pattern to copy:
      - select the columns you want, in the order you want them
      - cast each one explicitly
      - never use inferSchema, never use a wildcard

    Why explicit: if the source adds a column tomorrow, this code keeps
    working and ignores it. A wildcard would silently pull it through into
    Silver with no type and no test.
    """
    return df.select(
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.trim(F.col("customer_unique_id")).alias("customer_unique_id"),
        F.col("customer_zip_code_prefix").cast("int").alias("customer_zip_code_prefix"),
        F.trim(F.col("customer_city")).alias("customer_city"),
        F.upper(F.trim(F.col("customer_state"))).alias("customer_state"),
    )


# ==========================================================================
# RULE 1 - cast_orders          (easiest - copy the pattern above)
# ==========================================================================

def cast_orders(df):
    """
    Same idea as cast_customers, but orders has FIVE timestamp columns.

    Columns in Bronze (all strings):
        order_id, customer_id, order_status,
        order_purchase_timestamp, order_approved_at,
        order_delivered_carrier_date, order_delivered_customer_date,
        order_estimated_delivery_date

    What to do:
      - order_id, customer_id  -> trim, keep as string
      - order_status           -> trim and LOWERCASE it
      - the five date columns  -> cast to timestamp

    Careful: nulls are EXPECTED here and are not errors. We measured them:
    160 orders have no order_approved_at, 1,783 never reached a carrier,
    2,965 were never delivered. An undelivered order is a real order. Do not
    filter them out - casting a null gives you a null, which is correct.

    ----------------------------------------------------------------------
    WORKED FOR YOU. Read each line - the pattern repeats seven times.
    ----------------------------------------------------------------------
    Every line has the same three parts:

        F.col("x")            the column called x
        .cast("timestamp")    stop treating it as text, treat it as a time
        .alias("x")           name the result x

    The alias is required. Without it Spark names the column
    cast(order_purchase_timestamp as timestamp) - brackets and all - and
    nothing downstream can find it.
    """
    return df.select(
        # strings: just tidy the whitespace
        F.trim(F.col("order_id")).alias("order_id"),
        F.trim(F.col("customer_id")).alias("customer_id"),

        # trim first, THEN lowercase: " DELIVERED " -> "delivered"
        F.lower(F.trim(F.col("order_status"))).alias("order_status"),

        # text -> real timestamps. A null stays null, which is what we want.
        F.col("order_purchase_timestamp").cast("timestamp").alias("order_purchase_timestamp"),
        F.col("order_approved_at").cast("timestamp").alias("order_approved_at"),
        F.col("order_delivered_carrier_date").cast("timestamp").alias("order_delivered_carrier_date"),
        F.col("order_delivered_customer_date").cast("timestamp").alias("order_delivered_customer_date"),
        F.col("order_estimated_delivery_date").cast("timestamp").alias("order_estimated_delivery_date"),
    )


# ==========================================================================
# RULE 2 - resolve_geolocation   (medium - you must choose a rule)
# ==========================================================================

def resolve_geolocation(df):
    """
    The problem, measured in Bronze:
        1,000,163 rows
           19,015 distinct zip prefixes
          261,831 rows are EXACT duplicates
        the worst single zip prefix has 1,146 rows

    Downstream we need ONE location per zip prefix. So you must reduce many
    rows to one - and that means choosing a rule.

    Bronze columns (strings):
        geolocation_zip_code_prefix, geolocation_lat, geolocation_lng,
        geolocation_city, geolocation_state

    Return exactly one row per geolocation_zip_code_prefix, with columns:
        geolocation_zip_code_prefix (int)
        geolocation_lat (double)
        geolocation_lng (double)
        geolocation_city (string)
        geolocation_state (string, uppercase)

    HOW TO CHOOSE. Two defensible rules:

      (a) AVERAGE the lat/lng for each zip prefix.
          Good: uses all the evidence, robust to one bad row.
          Bad:  the average of two real places is a place that does not exist.

      (b) Pick ONE representative row per zip - for example the most common
          city/state combination, breaking ties deterministically.
          Good: every value is a real observed value.
          Bad:  throws away information; needs a tie-break or it is
                non-deterministic (the same input could give different output
                on different runs, which breaks reproducibility).

    EITHER IS ACCEPTABLE. What is not acceptable is .dropDuplicates() with no
    ordering - that returns whichever row Spark happened to see first, which
    can change between runs.

    Write which rule you chose and why in docs/engineering-decisions.md as
    ED-004. The choice matters less than being able to defend it.

    ----------------------------------------------------------------------
    THE RULE WE CHOSE, AND WHY - this is your interview answer
    ----------------------------------------------------------------------
    We use a HYBRID:

        latitude / longitude  -> the MEDIAN of all rows for that zip
        city / state          -> the MOST FREQUENT value for that zip

    Why median and not average (mean):
        Olist's geolocation data contains known bad coordinates - points that
        fall outside Brazil entirely. The mean is dragged toward outliers: one
        wrong coordinate shifts the answer for the whole zip code. The median
        just ignores it, because it only cares about the middle value, not the
        extreme ones. With dirty coordinate data, median is the safer estimator.

    Why most-frequent for city/state:
        You cannot average text. And a city name should be a real name that
        someone actually recorded, not a blend. Taking the most common value
        means the answer is always a genuinely observed one.

    Why not just .dropDuplicates():
        It returns whichever row Spark happened to process first. That can
        change between runs, so the same input could produce different output.
        A pipeline that is not reproducible cannot be tested or trusted.

    WHAT THIS COSTS US, stated honestly:
        A median coordinate is a point that may not correspond to any single
        real address. For "which region is this order in", that is completely
        fine. If we needed exact rooftop geocoding, this rule would be wrong
        and we would need a proper geocoding service instead.

    ----------------------------------------------------------------------
    HOW THE CODE WORKS
    ----------------------------------------------------------------------
    groupBy("zip") collapses every row sharing a zip into ONE row, and the
    agg(...) part says what to compute from the group. F.percentile_approx
    with 0.5 is the median. F.mode picks the most frequent value.
    """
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


# ==========================================================================
# RULE 3 - dedupe_reviews        (hardest - the natural key is not unique)
# ==========================================================================

def dedupe_reviews(df):
    """
    Every schema diagram online treats review_id as the primary key.
    It is not. We measured 814 review_ids that appear more than once - with
    DIFFERENT content each time (zero fully-identical rows).

    So a review was edited, or resubmitted, and both versions are in the file.

    Bronze columns (strings):
        review_id, order_id, review_score,
        review_comment_title, review_comment_message,
        review_creation_date, review_answer_timestamp

    Return one row per review_id, with review_score cast to int and the two
    date columns cast to timestamp.

    THE RULE TO APPLY: keep the LATEST version of each review, using
    review_answer_timestamp to decide which is latest.

    Why latest wins: a later answer timestamp means the customer or seller
    updated the review. The newest state is the true current state. That is
    the same logic the Phase 5 MERGE will use, so getting it right here means
    you already understand the incremental pipeline.

    ----------------------------------------------------------------------
    HOW A WINDOW FUNCTION WORKS - this is the concept to understand
    ----------------------------------------------------------------------
    groupBy collapses many rows into one and you lose the original rows.
    Sometimes you need to RANK rows while keeping them, then pick a winner.
    That is what a window function does.

        Window.partitionBy("review_id")   split the table into groups, one
                                          group per review_id
        .orderBy(... desc ...)            sort the rows INSIDE each group
        F.row_number()                    number them 1, 2, 3 within the group
        .filter(rn == 1)                  keep only the winner of each group

    "Partition" here means a logical group, NOT a physical file partition.
    Same word, completely different meaning. Interviewers ask about this.

    ----------------------------------------------------------------------
    THE TIE-BREAK, AND WHY IT MATTERS
    ----------------------------------------------------------------------
    If two rows for one review_id share the same review_answer_timestamp,
    ordering by that column alone leaves Spark free to pick either one - and
    it may pick differently on different runs.

    So we order by four columns, not one. Each extra column only matters when
    everything before it ties. The last one compares the comment text itself,
    so two rows can only remain tied if they are genuinely identical - in
    which case it does not matter which we keep.

    That is what makes this DETERMINISTIC: same input, same output, every run.

    ----------------------------------------------------------------------
    WHY "LATEST WINS" IS THE RIGHT BUSINESS RULE
    ----------------------------------------------------------------------
    A later answer timestamp means someone updated the review. The newest
    state is the true current state. This is exactly the logic the Phase 5
    MERGE will use to apply late-arriving updates - so this rule is a small
    version of the incremental pipeline.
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

    return (
        typed
        .withColumn("_rn", F.row_number().over(newest_first))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


# ==========================================================================
# TEST HARNESS - do not edit below this line
# ==========================================================================

def _rows(data, cols):
    """
    Build a test DataFrame with an EXPLICIT all-string schema.

    Two reasons this is not spark.createDataFrame(data, cols):

    1. Correctness. If a test column is None in every row, Spark cannot infer
       its type and raises CANNOT_DETERMINE_TYPE before your function is even
       called. review_comment_title is exactly that case.

    2. Fidelity. Bronze stores every column as STRING (see ED-002). Test
       fixtures that arrive already typed would be testing a shape your
       function will never actually receive.
    """
    from pyspark.sql.types import StructType, StructField, StringType

    schema = StructType([StructField(c, StringType(), True) for c in cols])
    return spark.createDataFrame(data, schema)


def _t0():
    df = _rows(
        [("c1 ", "u1", "01310", " sao paulo ", "sp"),
         ("c2", "u2", "20040", "rio", "RJ")],
        ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
         "customer_city", "customer_state"],
    )
    out = cast_customers(df).collect()
    assert out[0]["customer_id"] == "c1", "should trim customer_id"
    assert out[0]["customer_zip_code_prefix"] == 1310, "zip should be int"
    assert out[0]["customer_state"] == "SP", "state should be uppercase"
    assert out[0]["customer_city"] == "sao paulo", "city should be trimmed"
    return True


def _t1():
    df = _rows(
        [("o1", "c1", " DELIVERED ", "2017-10-02 10:56:33", "2017-10-02 11:07:15",
          "2017-10-04 19:55:00", "2017-10-10 21:25:13", "2017-10-18 00:00:00"),
         ("o2", "c2", "shipped", "2018-01-01 00:00:00", None, None, None,
          "2018-01-20 00:00:00")],
        ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
         "order_approved_at", "order_delivered_carrier_date",
         "order_delivered_customer_date", "order_estimated_delivery_date"],
    )
    out = cast_orders(df)
    types = dict(out.dtypes)
    assert types["order_purchase_timestamp"] == "timestamp", "purchase ts must be timestamp"
    assert types["order_delivered_customer_date"] == "timestamp", "delivered must be timestamp"
    rows = out.orderBy("order_id").collect()
    assert rows[0]["order_status"] == "delivered", "status must be trimmed + lowercased"
    assert rows[1]["order_approved_at"] is None, "nulls must survive, not be dropped"
    assert out.count() == 2, "must not drop undelivered orders"
    return True


def _t2():
    df = _rows(
        [("01310", "-23.55", "-46.63", "sao paulo", "sp"),
         ("01310", "-23.55", "-46.63", "sao paulo", "sp"),
         ("01310", "-23.56", "-46.64", "sao paulo", "sp"),
         ("20040", "-22.90", "-43.20", "rio de janeiro", "rj")],
        ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
         "geolocation_city", "geolocation_state"],
    )
    out = resolve_geolocation(df)
    assert out.count() == 2, "must return exactly one row per zip prefix"
    assert out.select("geolocation_zip_code_prefix").distinct().count() == 2
    types = dict(out.dtypes)
    assert types["geolocation_lat"] == "double", "lat must be double"
    assert types["geolocation_zip_code_prefix"] == "int", "zip must be int"
    # determinism: same input twice must give the same answer
    a = [r.asDict() for r in resolve_geolocation(df).orderBy("geolocation_zip_code_prefix").collect()]
    b = [r.asDict() for r in resolve_geolocation(df).orderBy("geolocation_zip_code_prefix").collect()]
    assert a == b, "rule must be deterministic across runs"
    return True


def _t3():
    df = _rows(
        [("r1", "o1", "3", None, "ok", "2018-01-01 00:00:00", "2018-01-02 00:00:00"),
         ("r1", "o1", "5", None, "changed my mind", "2018-01-01 00:00:00", "2018-01-09 00:00:00"),
         ("r2", "o2", "4", None, "fine", "2018-02-01 00:00:00", "2018-02-02 00:00:00")],
        ["review_id", "order_id", "review_score", "review_comment_title",
         "review_comment_message", "review_creation_date", "review_answer_timestamp"],
    )
    out = dedupe_reviews(df)
    assert out.count() == 2, "must return one row per review_id"
    r1 = out.filter(F.col("review_id") == "r1").collect()[0]
    assert r1["review_score"] == 5, "must keep the LATEST version (score 5, not 3)"
    assert dict(out.dtypes)["review_score"] == "int", "score must be int"
    return True


def run_tests():
    checks = [
        ("rule 0 cast_customers (worked example)", _t0),
        ("rule 1 cast_orders", _t1),
        ("rule 2 resolve_geolocation", _t2),
        ("rule 3 dedupe_reviews", _t3),
    ]
    passed = 0
    print("")
    for name, fn in checks:
        try:
            fn()
            print("  PASS  " + name)
            passed = passed + 1
        except NotImplementedError:
            print("  ----  " + name + "   (not written yet)")
        except AssertionError as e:
            print("  FAIL  " + name + "   -> " + str(e))
        except Exception as e:
            print("  ERROR " + name + "   -> " + type(e).__name__ + ": " + str(e)[:120])
    print("")
    print("score:", passed, "/", len(checks))
    return passed


run_tests()
