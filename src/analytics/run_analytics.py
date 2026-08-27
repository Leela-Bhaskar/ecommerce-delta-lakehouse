"""
ANALYTICS - the questions the whole platform exists to answer.

SELF-CONTAINED. Reads workspace.gold.*, prints results.

These are not "select avg(revenue)". Each one is a question a business would
actually ask, and most need a WINDOW FUNCTION because they compare a row to
other rows - this month vs last month, this seller vs all sellers, this
customer's first order vs their later ones.

--------------------------------------------------------------------------
WINDOW FUNCTIONS, IN PLAIN LANGUAGE
--------------------------------------------------------------------------
GROUP BY collapses many rows into one and you lose the detail.
A window function keeps every row but lets each one SEE its neighbours.

    LAG(x) OVER (ORDER BY month)     the previous month's value, on this row
    SUM(x) OVER (ORDER BY ...)       a running total up to this row
    RANK() OVER (PARTITION BY cat)   this row's position within its category
    ROW_NUMBER() OVER (...)          numbering inside a group

"OVER" is what makes it a window. PARTITION BY splits into groups, ORDER BY
sorts inside them. Without ORDER BY there is no notion of previous or
running.
"""

QUERIES = []


def q(name, question, why, sql):
    QUERIES.append({"name": name, "question": question, "why": why, "sql": sql})


# ==========================================================================
q(
    "repeat_purchase_rate",
    "What percentage of customers ever order again?",
    "The headline number, and the one the customer_id trap gets wrong. "
    "Grouping on customer_id would return 0.00% and look plausible.",
    """
    SELECT
        COUNT(*)                                             AS customers,
        SUM(CASE WHEN lifetime_orders > 1 THEN 1 ELSE 0 END) AS repeat_customers,
        ROUND(100.0 * SUM(CASE WHEN lifetime_orders > 1 THEN 1 ELSE 0 END)
              / COUNT(*), 2)                                 AS repeat_rate_pct,
        MAX(lifetime_orders)                                 AS most_orders_by_one_person
    FROM workspace.gold.dim_customer
    """,
)

# ==========================================================================
q(
    "revenue_concentration",
    "What share of customers produces half the revenue?",
    "Pareto. Uses a RUNNING TOTAL window to walk down customers ordered by "
    "spend, and finds where cumulative revenue crosses 50%.",
    """
    WITH ranked AS (
        SELECT
            customer_unique_id,
            lifetime_revenue,
            SUM(lifetime_revenue) OVER (ORDER BY lifetime_revenue DESC
                                        ROWS UNBOUNDED PRECEDING) AS running_revenue,
            SUM(lifetime_revenue) OVER ()                         AS total_revenue,
            ROW_NUMBER()          OVER (ORDER BY lifetime_revenue DESC) AS customer_rank,
            COUNT(*)              OVER ()                         AS total_customers
        FROM workspace.gold.dim_customer
        WHERE lifetime_revenue > 0
    )
    SELECT
        MIN(customer_rank)                                        AS customers_needed,
        MAX(total_customers)                                      AS total_customers,
        ROUND(100.0 * MIN(customer_rank) / MAX(total_customers), 2) AS pct_of_customers,
        ROUND(MAX(total_revenue), 2)                              AS total_revenue
    FROM ranked
    WHERE running_revenue >= 0.5 * total_revenue
    """,
)

# ==========================================================================
q(
    "monthly_growth",
    "Month-over-month revenue growth",
    "LAG() puts last month's revenue on this month's row so the two can be "
    "compared without a self-join.",
    """
    WITH monthly AS (
        SELECT
            d.year_month,
            ROUND(SUM(f.order_revenue), 2) AS revenue,
            COUNT(*)                       AS orders
        FROM workspace.gold.fact_orders f
        JOIN workspace.gold.dim_date d ON f.purchase_date_key = d.date_key
        WHERE f.order_status <> 'canceled'
        GROUP BY d.year_month
    )
    SELECT
        year_month,
        revenue,
        orders,
        LAG(revenue) OVER (ORDER BY year_month) AS prev_revenue,
        ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY year_month))
              / NULLIF(LAG(revenue) OVER (ORDER BY year_month), 0), 1) AS mom_growth_pct
    FROM monthly
    ORDER BY year_month
    """,
)

# ==========================================================================
q(
    "cohort_retention",
    "Do customers acquired in different months retain differently?",
    "Cohort analysis. Each customer is stamped with the month of their FIRST "
    "order, then we measure how many of that cohort ever came back.",
    """
    WITH cohorts AS (
        SELECT
            DATE_FORMAT(first_purchase_date, 'yyyy-MM') AS cohort_month,
            customer_unique_id,
            lifetime_orders,
            lifetime_revenue
        FROM workspace.gold.dim_customer
        WHERE first_purchase_date IS NOT NULL
    )
    SELECT
        cohort_month,
        COUNT(*)                                              AS cohort_size,
        SUM(CASE WHEN lifetime_orders > 1 THEN 1 ELSE 0 END)  AS returned,
        ROUND(100.0 * SUM(CASE WHEN lifetime_orders > 1 THEN 1 ELSE 0 END)
              / COUNT(*), 2)                                  AS retention_pct,
        ROUND(AVG(lifetime_revenue), 2)                       AS avg_lifetime_revenue
    FROM cohorts
    GROUP BY cohort_month
    HAVING COUNT(*) >= 100
    ORDER BY cohort_month
    """,
)

# ==========================================================================
q(
    "late_delivery_vs_review",
    "Does late delivery actually damage the review score?",
    "The core business chain: delivery performance -> review -> retention. "
    "If this link is weak, the whole seller-quality argument collapses.",
    """
    SELECT
        CASE
            WHEN delay_days IS NULL           THEN 'not delivered'
            WHEN delay_days <= -10            THEN 'very early (10+ days)'
            WHEN delay_days <   0             THEN 'early'
            WHEN delay_days =   0             THEN 'on time'
            WHEN delay_days <=  7             THEN 'late 1-7 days'
            ELSE                                   'late 8+ days'
        END                                    AS delivery_bucket,
        COUNT(*)                               AS orders,
        ROUND(AVG(review_score), 2)            AS avg_review_score,
        ROUND(100.0 * SUM(CASE WHEN review_score <= 2 THEN 1 ELSE 0 END)
              / NULLIF(SUM(CASE WHEN review_score IS NOT NULL THEN 1 ELSE 0 END), 0), 1)
                                               AS pct_1_or_2_star
    FROM workspace.gold.fact_orders
    GROUP BY 1
    ORDER BY avg_review_score DESC
    """,
)

# ==========================================================================
q(
    "worst_sellers_by_delay",
    "Which sellers are damaging the platform through late delivery?",
    "Ranked, but only for sellers with enough volume to be meaningful - "
    "one seller with two late orders is noise, not a pattern.",
    """
    SELECT
        seller_id,
        COUNT(*)                                    AS items_sold,
        ROUND(AVG(delay_days), 1)                   AS avg_delay_days,
        ROUND(100.0 * SUM(CASE WHEN is_late THEN 1 ELSE 0 END)
              / NULLIF(SUM(CASE WHEN is_late IS NOT NULL THEN 1 ELSE 0 END), 0), 1)
                                                    AS pct_late,
        ROUND(SUM(price), 2)                        AS revenue
    FROM workspace.gold.fact_order_items
    WHERE order_status = 'delivered'
    GROUP BY seller_id
    HAVING COUNT(*) >= 100
    ORDER BY pct_late DESC
    LIMIT 10
    """,
)

# ==========================================================================
q(
    "top_products_per_category",
    "What is the best-selling product inside each category?",
    "Classic 'top N within group'. RANK() over a PARTITION does in one pass "
    "what would otherwise need a correlated subquery per category.",
    """
    WITH product_revenue AS (
        SELECT
            p.product_category,
            i.product_id,
            ROUND(SUM(i.price), 2) AS revenue,
            COUNT(*)               AS units
        FROM workspace.gold.fact_order_items i
        JOIN workspace.gold.dim_product p ON i.product_id = p.product_id
        GROUP BY p.product_category, i.product_id
    ),
    ranked AS (
        SELECT
            *,
            RANK() OVER (PARTITION BY product_category ORDER BY revenue DESC) AS rank_in_category,
            SUM(revenue) OVER (PARTITION BY product_category)                 AS category_revenue
        FROM product_revenue
    )
    SELECT
        product_category,
        product_id,
        revenue,
        units,
        ROUND(category_revenue, 2)                          AS category_revenue,
        ROUND(100.0 * revenue / category_revenue, 1)        AS pct_of_category
    FROM ranked
    WHERE rank_in_category = 1
    ORDER BY category_revenue DESC
    LIMIT 12
    """,
)

# ==========================================================================
q(
    "state_cancellation_anomaly",
    "Which states have abnormal cancellation rates?",
    "Compares each state against the national average using a window - the "
    "national rate is computed once and attached to every row.",
    """
    WITH by_state AS (
        SELECT
            customer_state,
            COUNT(*)                                                     AS orders,
            SUM(CASE WHEN order_status = 'canceled' THEN 1 ELSE 0 END)   AS canceled
        FROM workspace.gold.fact_orders
        GROUP BY customer_state
    )
    SELECT
        customer_state,
        orders,
        canceled,
        ROUND(100.0 * canceled / orders, 2)                              AS cancel_rate_pct,
        ROUND(100.0 * SUM(canceled) OVER () / SUM(orders) OVER (), 2)    AS national_rate_pct,
        ROUND(100.0 * canceled / orders
              - 100.0 * SUM(canceled) OVER () / SUM(orders) OVER (), 2)  AS pct_points_vs_national
    FROM by_state
    WHERE orders >= 500
    ORDER BY cancel_rate_pct DESC
    LIMIT 10
    """,
)


# ==========================================================================
def run_all():
    for i, item in enumerate(QUERIES, start=1):
        print("")
        print("=" * 78)
        print("Q" + str(i) + ".  " + item["question"])
        print("=" * 78)
        print("why: " + item["why"])
        print("")
        try:
            spark.sql(item["sql"]).show(20, truncate=False)
        except Exception as e:
            print("  QUERY FAILED: " + type(e).__name__ + ": " + str(e)[:300])


run_all()
