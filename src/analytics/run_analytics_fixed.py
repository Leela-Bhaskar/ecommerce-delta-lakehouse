"""
CORRECTED ANALYTICS - two queries from run_analytics.py were misleading.

SELF-CONTAINED. Reads workspace.gold.*, prints results.

--------------------------------------------------------------------------
WHY THIS FILE EXISTS
--------------------------------------------------------------------------
The first analytics pass produced two results that were technically correct
SQL and analytically wrong. Both are classic traps, and both would have been
caught in an interview.

    Q3  month-over-month growth of 22,278% and 1,101,719%
    Q4  cohort retention "collapsing" from 7.59% to 1.23%

Neither number means what it appears to mean. Keeping the originals in the
repo alongside these corrections is deliberate - the diff between them is
the analysis.
"""

# ==========================================================================
# CORRECTION 1 - monthly growth, with junk months excluded
# ==========================================================================
#
# THE PROBLEM
#   2016-09 contains 2 orders. 2016-12 contains 1 order. Growing from 1 order
#   to 797 is "1,101,719% growth", which is arithmetically true and
#   completely meaningless.
#
#   Worse: 2016-11 has NO orders at all. The month is simply absent from the
#   result, so a reader scanning the list sees a continuous series and never
#   notices the platform went dark for a month.
#
# THE FIX
#   Require a minimum monthly volume before a month counts as a real trading
#   month, and report explicitly which months were excluded rather than
#   quietly dropping them. A filter nobody can see is not a decision, it is
#   a hidden assumption.

MONTHLY_GROWTH_FIXED = """
WITH monthly AS (
    SELECT
        d.year_month,
        ROUND(SUM(f.order_revenue), 2) AS revenue,
        COUNT(*)                       AS orders
    FROM workspace.gold.fact_orders f
    JOIN workspace.gold.dim_date d ON f.purchase_date_key = d.date_key
    WHERE f.order_status <> 'canceled'
    GROUP BY d.year_month
),
real_months AS (
    SELECT * FROM monthly WHERE orders >= 100
)
SELECT
    year_month,
    orders,
    revenue,
    LAG(revenue) OVER (ORDER BY year_month) AS prev_revenue,
    ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY year_month))
          / NULLIF(LAG(revenue) OVER (ORDER BY year_month), 0), 1) AS mom_growth_pct
FROM real_months
ORDER BY year_month
"""

EXCLUDED_MONTHS = """
SELECT
    d.year_month,
    COUNT(*) AS orders,
    'excluded: below 100 orders, not a real trading month' AS reason
FROM workspace.gold.fact_orders f
JOIN workspace.gold.dim_date d ON f.purchase_date_key = d.date_key
GROUP BY d.year_month
HAVING COUNT(*) < 100
ORDER BY d.year_month
"""

# Months in the calendar that carry NO orders at all - invisible in any
# GROUP BY over the fact table, because there is nothing to group.
MISSING_MONTHS = """
SELECT
    d.year_month,
    COUNT(f.order_id) AS orders
FROM workspace.gold.dim_date d
LEFT JOIN workspace.gold.fact_orders f ON f.purchase_date_key = d.date_key
GROUP BY d.year_month
HAVING COUNT(f.order_id) = 0
ORDER BY d.year_month
"""


# ==========================================================================
# CORRECTION 2 - cohort retention, with equal observation windows
# ==========================================================================
#
# THE PROBLEM: RIGHT-CENSORING
#   The original query asked "did this customer EVER order again?" and
#   compared cohorts directly.
#
#   A customer acquired in 2017-01 had 21 months to come back before the data
#   ends. A customer acquired in 2018-07 had about 3. So later cohorts look
#   worse automatically, whatever their actual behaviour.
#
#   The apparent "retention collapse" from 7.59% to 1.23% is therefore mostly
#   an artefact of unequal observation time, NOT evidence that the business
#   got worse. Reporting it as a business finding would be wrong.
#
# THE FIX - two changes, both necessary
#   1. Ask a FIXED-WINDOW question: "did they order again WITHIN 90 DAYS of
#      their first order?" Now every cohort is measured over the same span.
#   2. EXCLUDE cohorts that do not have a full 90 days of observation before
#      the data ends. A cohort with only 40 days of history cannot answer a
#      90-day question, and including it would reintroduce the same bias.
#
#   This is the same reasoning behind a survival analysis: you cannot compare
#   groups observed for different lengths of time without accounting for it.

COHORT_RETENTION_FIXED = """
WITH data_end AS (
    SELECT MAX(order_purchase_timestamp) AS max_ts
    FROM workspace.gold.fact_orders
),
first_order AS (
    SELECT
        customer_unique_id,
        MIN(order_purchase_timestamp) AS first_ts
    FROM workspace.gold.fact_orders
    GROUP BY customer_unique_id
),
next_order AS (
    SELECT
        fo.customer_unique_id,
        fo.first_ts,
        MIN(CASE WHEN f.order_purchase_timestamp > fo.first_ts
                 THEN f.order_purchase_timestamp END) AS second_ts
    FROM first_order fo
    JOIN workspace.gold.fact_orders f
      ON f.customer_unique_id = fo.customer_unique_id
    GROUP BY fo.customer_unique_id, fo.first_ts
)
SELECT
    DATE_FORMAT(n.first_ts, 'yyyy-MM')                       AS cohort_month,
    COUNT(*)                                                 AS cohort_size,
    SUM(CASE WHEN n.second_ts IS NOT NULL
              AND DATEDIFF(n.second_ts, n.first_ts) <= 90
             THEN 1 ELSE 0 END)                              AS returned_within_90d,
    ROUND(100.0 * SUM(CASE WHEN n.second_ts IS NOT NULL
                            AND DATEDIFF(n.second_ts, n.first_ts) <= 90
                           THEN 1 ELSE 0 END) / COUNT(*), 2) AS retention_90d_pct
FROM next_order n
CROSS JOIN data_end e
WHERE DATEDIFF(e.max_ts, n.first_ts) >= 90
GROUP BY DATE_FORMAT(n.first_ts, 'yyyy-MM')
HAVING COUNT(*) >= 100
ORDER BY cohort_month
"""

CENSORED_COHORTS = """
WITH data_end AS (
    SELECT MAX(order_purchase_timestamp) AS max_ts FROM workspace.gold.fact_orders
),
first_order AS (
    SELECT customer_unique_id, MIN(order_purchase_timestamp) AS first_ts
    FROM workspace.gold.fact_orders GROUP BY customer_unique_id
)
SELECT
    DATE_FORMAT(f.first_ts, 'yyyy-MM')            AS cohort_month,
    COUNT(*)                                      AS customers,
    MIN(DATEDIFF(e.max_ts, f.first_ts))           AS min_days_observed,
    'excluded: fewer than 90 days of observation' AS reason
FROM first_order f
CROSS JOIN data_end e
WHERE DATEDIFF(e.max_ts, f.first_ts) < 90
GROUP BY DATE_FORMAT(f.first_ts, 'yyyy-MM')
ORDER BY cohort_month
"""


def show(title, note, sql, n=30):
    print("")
    print("=" * 78)
    print(title)
    print("=" * 78)
    print(note)
    print("")
    try:
        spark.sql(sql).show(n, truncate=False)
    except Exception as e:
        print("  FAILED: " + type(e).__name__ + ": " + str(e)[:300])


show(
    "CORRECTED Q3.  Month-over-month revenue growth",
    "Months with fewer than 100 orders excluded - they are data artefacts, not trading months.",
    MONTHLY_GROWTH_FIXED,
)

show(
    "  ...which months were excluded, and why",
    "Reported explicitly. A filter nobody can see is a hidden assumption, not a decision.",
    EXCLUDED_MONTHS,
)

show(
    "  ...and which months have NO orders at all",
    "These are invisible in any GROUP BY over the fact table. Only a LEFT JOIN from "
    "dim_date reveals them - which is exactly why a date dimension exists.",
    MISSING_MONTHS,
)

show(
    "CORRECTED Q4.  Cohort retention, fixed 90-day window",
    "Every cohort now measured over the SAME 90 days. Cohorts without a full 90 days "
    "of observation are excluded rather than compared unfairly.",
    COHORT_RETENTION_FIXED,
)

show(
    "  ...which cohorts were excluded for insufficient observation time",
    "These are the cohorts that made the original query look like a retention collapse.",
    CENSORED_COHORTS,
)
