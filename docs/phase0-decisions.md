# Phase 0 — Domain, Dataset and Scope Decisions

Status: **awaiting approval before Phase 1**
Date: 2026-08-26

---

## 1. Domain evaluation

Four candidate domains, scored against the stated criteria. Scores are relative, not absolute.

| Criterion | E-commerce (Olist) | Urban mobility (NYC TLC) | Equities (NSE) | Public health claims |
|---|---|---|---|---|
| Resume value — **DE** | High | High | Medium (niche) | Medium |
| Resume value — **DA** | **Very high** | Low | Medium | High |
| Real-world relevance | High | High | High | High |
| Dataset size | **126 MB — weak** | **Tens of GB — strong** | ~5M rows | Variable |
| PySpark justified by volume | **No** | **Yes** | Marginal | Marginal |
| Analytical depth | **Very high** | Medium | High | High |
| Engineering depth | High | High | High | Medium |
| Interview potential | High (one landmine) | High for DE only | High for finance only | Medium |
| Databricks Free Edition fit | **Excellent** | Risky (quota) | Good | Risky |
| Portfolio saturation | **Very high** | High | **Low** | Low |

### The finding that decides it

There is a structural tension in this space:

> **The public datasets large enough to justify Spark are single-entity. The multi-entity
> datasets rich enough for customer analytics are small.**

NYC TLC is genuinely large — 484 MB for a single month of Uber/Lyft trips, verified — but it has
**no customer identifier at all**. Every requirement in the analytics spec that involves customer
lifetime value, cohort retention, repeat purchase rate or segmentation is impossible on it. It
can carry the Data Engineer half of this project and none of the Data Analyst half.

Olist is the inverse: a complete `customer → order → order_item → payment → review → seller`
chain with delivery timestamps and geography, which is exactly the shape the analytics require —
but at 126 MB, Spark is not justified by volume.

Checked and rejected as alternatives: **Instacart** (no payments, delivery, sellers or real
timestamps), **REES46 behaviour data** (285M rows but no orders, payments, delivery or sellers),
**Amazon Reviews 2023** (571M rows, real, but reviews only — no order lifecycle).

**No free public dataset carries the full order-to-delivery chain at Spark scale.** That chain
essentially only exists inside private company data. Olist is well known precisely because it is
the only public example.

### Decision

**E-commerce / Olist is selected**, because it is the only option that serves *both* target role
families from one project. Its single weakness — volume — is addressed honestly in §4.

---

## 2. Dataset — verified, not assumed

**Olist Brazilian E-Commerce Public Dataset** — a real Brazilian marketplace, ~100k orders placed
between 2016 and 2018. Released publicly by Olist. Licensed CC BY-NC-SA 4.0.

Kaggle requires a login (verified: `HTTP 302` redirect to auth). A complete HuggingFace mirror
serves every file with **no authentication**, verified 2026-08-26:

| File | Size (bytes) | HTTP |
|---|---|---|
| `olist_geolocation_dataset.csv` | 61,273,883 | 206 |
| `olist_orders_dataset.csv` | 17,654,914 | 206 |
| `olist_order_items_dataset.csv` | 15,438,671 | 206 |
| `olist_order_reviews_dataset.csv` | 14,451,670 | 206 |
| `olist_customers_dataset.csv` | 9,033,957 | 206 |
| `olist_order_payments_dataset.csv` | 5,777,138 | 206 |
| `olist_products_dataset.csv` | 2,379,446 | 206 |
| `olist_sellers_dataset.csv` | 174,703 | 206 |

Base URL: `https://huggingface.co/datasets/aviahYadler/Olist_Ecommerce_Dataset/resolve/main`

Confirmed real header from `olist_orders_dataset.csv`:

```
order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date
```

**Total ≈ 126 MB across 8 tables (plus a category-translation lookup).**

---

## 3. Why Spark — the honest answer

This will be asked in every interview, and a weak answer is worse than not using Spark at all.

**The dishonest answer to avoid:** "because the data is big." It is 126 MB. It is not.

**The defensible answer, in three parts:**

1. **Volume is not the only reason to use Spark.** Spark is also chosen for a *declarative,
   optimisable execution model over a transactional table format*. The pipeline needs ACID
   upserts, schema enforcement, time travel and idempotent reprocessing. Delta Lake on Spark
   provides those; Pandas provides none of them. That reason holds at any size.

2. **The workload, not the dataset, sets the scale.** Performance engineering is run on an
   amplified table (§4) built by resampling the real distributions. That is where skew handling,
   broadcast-versus-sort-merge and partition strategy are measured.

3. **State honestly where Pandas would win.** For a single 126 MB batch with no concurrency and
   no upserts, Pandas is faster and simpler. Saying so demonstrates judgment. The project uses
   Spark because of the *pipeline's* requirements, not the file's size.

> Rehearsed one-liner: *"At 126 MB, Pandas would beat Spark on a single pass — and I'd say so.
> I used Spark because the pipeline needs idempotent MERGE, schema enforcement and time travel
> on a table format, and because the performance work runs on an amplified fact table where the
> execution model actually matters."*

---

## 4. Scale strategy — amplification, labelled as synthetic

Performance experiments cannot be demonstrated on 126 MB. Two rules govern the fix:

1. **Real data is never inflated and never described as larger than it is.** All analytics,
   all business findings and all Gold metrics run on the **real 100k orders**.
2. **A separate, clearly named amplified table** is generated for performance work only:
   `perf_fact_order_items_amplified`. It is produced by resampling real Olist rows with new
   surrogate keys and shifted timestamps, **preserving the real distributions** — real seller
   concentration, real state concentration, real category mix, real delivery-time spread.

Every table, notebook and README section touching it is labelled **SYNTHETIC — AMPLIFIED FROM
REAL DISTRIBUTIONS**. The generator lives in the repo so a reviewer can check the method.

**Why this is defensible:** the skew being tested is *real*. In Olist, São Paulo holds **42.0%**
of all customers (verified — see Appendix). Amplification preserves that skew rather than
inventing it, so the skew-handling experiment measures a genuine problem.

> **Corrected after profiling:** an earlier draft of this section also claimed seller
> concentration as a skew driver. The data does not support it — the top seller holds only 1.8%
> of order items. **Geography is the skew axis; `seller_id` is not.** See the Appendix.

---

## 5. Databricks Free Edition — realism check

Requirements from the brief that need adjusting, with the closest workable alternative.

| Requirement | Reality on Free Edition | Alternative adopted |
|---|---|---|
| Download data in a notebook | **Blocked** — no outbound internet except an allowlist | Ingest locally on Windows, upload to a Databricks Volume |
| Tune executors / shuffle partitions | **Not exposed** — serverless hides cluster config | Focus on join strategy, partitioning, file sizing, skew — all still controllable |
| Full Spark UI shuffle inspection | Limited on serverless | Use `df.explain(mode="formatted")` and the Query Profile |
| Repeated multi-GB runs | **Daily compute quota; exceeding it locks the workspace for the day** | Run each perf experiment **once**, record results to a table, never re-run casually |
| Auto Loader / Structured Streaming | May be restricted | Batch ingestion with an explicit watermark table + `MERGE` — simpler and more honest for daily marketplace data |
| `OPTIMIZE` / `ZORDER` | Availability to be confirmed in Phase 1 | If unavailable, use Liquid Clustering or documented partition design; **verify before claiming** |
| Adaptive Query Execution | **On by default** | To demonstrate it, explicitly disable and re-run to show the contrast |

**Nothing in the brief is impossible — but serverless removes classic cluster tuning.** That is a
limitation to state in the README, not hide.

---

## 6. Business problem

Olist connects small Brazilian sellers to large marketplaces. Its commercial risk is that a
seller's poor delivery performance damages the platform's reputation and drives customer churn.

The chain the business cares about:

> **delivery performance → review score → repeat purchase → revenue concentration**

Questions the Gold layer must answer: which sellers are degrading, which customers are going
inactive, which regions have abnormal cancellation or delay rates, and where revenue actually
concentrates.

## 7. Technical problem

**An order is not a row — it is a lifecycle.** Each Olist order carries five timestamps
(purchase, approval, carrier handover, customer delivery, estimated delivery). In a real feed
those states arrive on different days, out of order and sometimes late.

The pipeline must therefore ingest daily batches **idempotently**, apply state changes via
`MERGE`, detect and quarantine bad data at each boundary, remain reproducible, and recover
cleanly from a mid-run failure — while serving a dimensional model for analytics.

This is a genuine, non-contrived use case for Delta MERGE and late-arriving-data handling.

---

## 8. Scope

### In scope
- Bronze / Silver / Gold Delta layers
- Incremental daily batch ingestion with a watermark table and `MERGE` upserts
- Data quality framework with quarantine tables and layer-to-layer reconciliation
- Dimensional model (facts + conformed dimensions)
- Analytical SQL suite using window functions
- **Three** measured performance experiments
- Unit, transformation, schema, DQ and reconciliation tests
- Full documentation set + architecture diagram

### Explicitly out of scope — to prevent creep
- **BI dashboard** — excluded by the brief
- **Structured Streaming** — daily marketplace data does not justify it; batch is the honest choice
- **ML models** — a separate project; churn prediction would dilute the engineering story
- **Airflow / dbt / external orchestration** — Databricks Workflows only, and only if free
- **Real-time serving, CDC from a live database, multi-cloud**
- Any claim that the amplified table is real data

---

## 9. Target tables

### Bronze — raw fidelity, append-only
`br_orders`, `br_order_items`, `br_order_payments`, `br_order_reviews`, `br_customers`,
`br_products`, `br_sellers`, `br_geolocation`, `br_category_translation`

Stored as Delta, minimally transformed — everything as `STRING` except the added metadata, so a
type failure never drops a record at the boundary.

Metadata columns on every Bronze table:
`_ingest_ts`, `_source_file`, `_batch_id`, `_row_hash`, `_rescued_data`

Corrupt records are captured via `rescuedDataColumn` rather than discarded.

### Silver — cleaned, typed, conformed
`sl_orders`, `sl_order_items`, `sl_payments`, `sl_reviews`, `sl_customers`, `sl_products`,
`sl_sellers`, `sl_geo`

Plus quarantine: `q_silver_rejects` with a `reject_reason`.

> **NOT BUILT.** This was planned in Phase 0 and never implemented. Silver *validates and
> reports* violations (including referential integrity), but does not write rejected rows to
> a quarantine table. Recorded here rather than quietly deleted, because a plan that was
> dropped is itself a decision.

### Gold — dimensional
**Facts:** `fact_orders` (grain: one order), `fact_order_items` (grain: order × item —
the analytical workhorse), `fact_payments` (grain: payment record)

**Dimensions:** `dim_customer`, `dim_product`, `dim_seller`, `dim_date`, `dim_geo`

**Aggregates:** `agg_seller_delivery_performance`, `agg_customer_cohort_retention`

---

## 10. Engineering challenges we are deliberately taking on

These are chosen because each is real in this dataset, not invented for the résumé.

1. **The `customer_id` trap.** Olist has *two* customer keys: `customer_id` is unique **per
   order**, while `customer_unique_id` identifies the actual person. Any analysis joining on
   `customer_id` reports a ~100% new-customer rate and a repeat-purchase rate near zero — and
   looks plausible. Resolving this correctly is the difference between a real analysis and a
   wrong one, and it is an excellent interview story.

2. **Order lifecycle late arrival** — the same order updated across days; handled with `MERGE`
   and an idempotent batch key.

3. **Genuine data skew** — São Paulo and a small seller set dominate volume; drives the skew
   experiment on the amplified table.

4. **Small-file problem** — daily micro-batches into Delta produce many small files; measured,
   then compacted.

5. **Dirty geolocation** — the geolocation table holds multiple conflicting rows per zip prefix
   and must be deliberately resolved, with the rule documented rather than silently `distinct`-ed.

6. **Honest scale justification** — §3 and §4.

---

## 11. Milestones

| Phase | Deliverable |
|---|---|
| **0** | Domain, dataset, scope — *this document* |
| **1** | Repo skeleton, local ingest script, upload path to Databricks Volume, Free Edition capability verification |
| **2** | Bronze layer + metadata + corrupt-record handling |
| **3** | Silver layer — cleaning, typing, dedup, business rules, quarantine |
| **4** | Gold dimensional model — facts, dimensions, aggregates |
| **5** | Incremental pipeline — watermark, `MERGE`, idempotency, failure recovery |
| **6** | Data quality framework + layer reconciliation |
| **7** | Analytical SQL suite (window functions, cohorts, RFM) |
| **8** | Performance experiments + amplification harness |
| **9** | Testing suite |
| **10** | Documentation, architecture diagram, README |
| **11** | Résumé assets + interview preparation bank |

---

## 12. Open decisions requiring approval

1. Confirm Olist over NYC TLC, given the saturation trade-off.
2. Confirm the amplification approach for performance work.
3. Decide how this project relates to the existing `E:\IndexEngine` PySpark project.

---

# Appendix — Verified data profile (2026-08-26)

Profiled from the real downloaded files. These numbers replace estimates.

## Row counts

| Table | Rows |
|---|---|
| `olist_geolocation_dataset` | 1,000,163 |
| `olist_order_items_dataset` | 112,650 |
| `olist_order_reviews_dataset` | 104,719 |
| `olist_order_payments_dataset` | 103,886 |
| `olist_customers_dataset` | 99,441 |
| `olist_orders_dataset` | 99,441 |
| `olist_products_dataset` | 32,951 |
| `olist_sellers_dataset` | 3,095 |
| `product_category_name_translation` | 71 |

**Total ≈ 1.56M rows, 120.3 MB.**

## The `customer_id` trap — CONFIRMED

| Measure | Value |
|---|---|
| Distinct `customer_id` | **99,441** (exactly one per order) |
| Distinct `customer_unique_id` | **96,096** (actual people) |
| People with more than one order | 2,997 |
| Repeat rate joined on `customer_id` | **0.00%** — wrong, and looks plausible |
| Repeat rate joined on `customer_unique_id` | **3.12%** — correct |
| Most orders by one person | 17 |

This is the project's centrepiece finding and it is real.

## Skew — CORRECTION to the Phase 0 claim

Phase 0 said seller concentration would drive the skew experiment. **The profile does not
support that.**

| Measure | Value |
|---|---|
| Top seller share of order items | 1.8% |
| Top 10 sellers | 14.2% |
| Top 1% of sellers | 26.4% |
| Median seller | 8 items |

A long tail, but **not enough skew to hurt Spark.** Do not build a skew experiment on seller_id.

**The real skew is geographic:**

| Measure | Value |
|---|---|
| Customers in state `SP` (São Paulo) | **42.0%** |

Partitioning by `customer_state` puts 42% of all rows in one partition. **That** is the genuine
skew scenario, and it is the one the experiment must use.

## Geolocation dirtiness — CONFIRMED

| Measure | Value |
|---|---|
| Rows | 1,000,163 |
| Distinct zip prefixes | 19,015 |
| Average rows per zip prefix | 52.6 |
| Worst single zip prefix | 1,146 conflicting rows |

A documented resolution rule is required — not a silent `DISTINCT`.

## Order lifecycle — CONFIRMED

| Status | Orders |
|---|---|
| delivered | 96,478 |
| shipped | 1,107 |
| canceled | 625 |
| unavailable | 609 |
| invoiced | 314 |
| processing | 301 |
| created | 5 |
| approved | 2 |

Incomplete lifecycle timestamps, which is what makes the late-arriving design real:

| Column | Nulls |
|---|---|
| `order_approved_at` | 160 |
| `order_delivered_carrier_date` | 1,783 |
| `order_delivered_customer_date` | 2,965 |

---

# Appendix B — Databricks Free Edition capabilities, VERIFIED 2026-08-26

Tested directly in the workspace. Nothing below is assumed.

| Feature | Status | Note |
|---|---|---|
| Spark version | **4.1.0** | |
| Volume read (`/Volumes/workspace/ecom/raw/`) | Works | 9 files, 99,441 orders read correctly |
| Delta tables | Works | |
| `DESCRIBE HISTORY` | Works | versions 0/1/2 returned |
| Time travel (`VERSION AS OF`) | **Works** | v0 correctly returned 0 rows (pre-insert state) |
| `OPTIMIZE` | **Works** | safe to use and to claim |
| Read or toggle `spark.sql.adaptive.enabled` | **BLOCKED** | raises `CONFIG_NOT_AVAILABLE`, SQLSTATE 42K0I |

## Consequence: the AQE experiment is cancelled

The planned "disable AQE, re-run, compare" demonstration **cannot be done** — the config cannot
even be read on serverless, let alone set. AQE is on by default in Spark 4.x, so the pipeline
benefits from it; it simply cannot be demonstrated by contrast.

**Replacement experiment: broadcast join vs sort-merge join**, which is controllable via
`broadcast()` hints and visible in `explain()`.

**Pipeline rule:** never read a Spark config on serverless without a try/except.
