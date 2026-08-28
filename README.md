# E-commerce Operations Lakehouse

A production-style **Delta Lakehouse** built on real Brazilian marketplace data — Bronze → Silver
→ Gold, with incremental `MERGE`, idempotency guarantees, data-quality controls, and a
dimensional model serving business analytics.

**Stack:** Python · PySpark 4.1 · Databricks · Delta Lake · Spark SQL · Git

![Medallion architecture: Source to Bronze to Silver to Gold to Analytics, with three controls that stop the pipeline - source reconciliation, grain assertions, and idempotent MERGE](docs/images/architecture.png)

---

## The short version

99,441 real orders from **Olist**, a Brazilian e-commerce marketplace (2016–2018), loaded through
a medallion architecture and modelled into 5 dimensions and 3 fact tables.

**Three things this project does that most portfolio pipelines do not:**

1. **It caught a bug that reported success.** Spark's CSV reader silently invented 4,938 rows and
   flagged zero corrupt records. The pipeline now reconciles against an independent count and
   *fails* rather than publishing wrong data. → [ED-001](docs/engineering-decisions.md)
2. **It corrected its own analysis.** The first cohort query showed retention "collapsing" from
   7.6% to 1.2%. That was right-censoring, not business decline. Both the wrong and the corrected
   query are kept in the repo — the diff is the analysis. → [findings](docs/findings.md)
3. **It resolves a trap the dataset sets for you.** Olist has two customer keys. Using the obvious
   one reports a **0.00% repeat-purchase rate** that looks entirely plausible. The correct answer
   is 3.12%.

---

## Is Spark justified on 120 MB?

**No — and saying so is the point.**

At this size Pandas would beat Spark on a single pass. Spark is used because the *pipeline*
requires ACID upserts, schema enforcement, time travel and idempotent reprocessing — properties
Pandas does not have at any size. The performance work runs on a separately-labelled amplified
table, never on inflated claims about the real data.

Every number in this repo describes the **real 100k orders**. Nothing is padded.

---

## Architecture

```mermaid
flowchart TD
    A["Olist CSV<br/>HuggingFace mirror · 9 files · 120 MB"] --> B
    B["Local ingest<br/>SHA-256 manifest · size reconciliation"] --> C
    C["Databricks Volume<br/>/Volumes/workspace/ecom/raw"] --> D
    D["<b>BRONZE</b> · Delta<br/>all columns STRING · _row_hash · _batch_id<br/>row-count reconciliation vs source"] --> E
    E["<b>SILVER</b> · Delta<br/>typed · deduplicated · validated<br/>delivery metrics derived once"] --> F
    F["<b>GOLD</b> · Delta<br/>5 dimensions · 3 facts<br/>8 grain assertions"] --> G
    G["Spark SQL analytics<br/>window functions · cohorts · Pareto"]
    E --> H["<b>Incremental</b><br/>MERGE · batch log · late-arrival safe"]
```

Ingestion runs **locally** because Databricks Free Edition blocks outbound internet from
notebooks. That split — ingestion outside the processing cluster — is how most real platforms are
built anyway.

---

## Layers

| Layer | Rows | What happens |
|---|---|---|
| **Bronze** | 1,550,922 | Raw fidelity. Every column `STRING`, so no type guess destroys evidence at the door. Metadata: `_ingest_ts`, `_source_file`, `_batch_id`, `_row_hash`. **Reconciled against an independent CSV parse — mismatch stops the pipeline.** |
| **Silver** | — | Typing, deduplication, business rules, validation, integrity checks. Delivery metrics computed **once** so every downstream query shares one definition of "late". |
| **Gold** | — | Dimensional model. `fact_orders` (99,441) · `fact_order_items` (112,650) · `fact_payments` (103,886) · `dim_customer` (96,096) · `dim_product` · `dim_seller` · `dim_geo` · `dim_date`. |

### Grain assertions

Every fact table asserts its grain after building: **row count == distinct key count**, and
**row count == expected**. This catches *fan-out* — the classic dimensional bug where a
one-to-many join silently multiplies rows and inflates every sum with no error raised.

`fact_orders` joins items, payments **and** reviews and still lands at exactly 99,441.

---

## Data quality controls

Two different kinds, deliberately separated:

| Type | Behaviour | Example |
|---|---|---|
| **Control** | Non-zero = bug. **Raises and stops.** | Bronze row-count reconciliation; grain assertions; lookup misses |
| **Measured finding** | Non-zero = known limitation. Reported. | 610 products with no category in source; 2,965 undelivered orders |

Conflating the two means either ignoring real bugs or chasing unfixable ones forever.

Checks implemented: uniqueness, referential integrity (zero orphans across all facts), null
thresholds, valid ranges, timestamp ordering, duplicate detection, and layer-to-layer
reconciliation.

---

## Incremental pipeline

Daily batches are replayed from the real lifecycle timestamps already present in the data — an
order shows only the fields that had actually occurred by a given date. Nothing is fabricated.

| Guarantee | Proof (Delta `operationMetrics`) |
|---|---|
| **Idempotent** | Forced replay: `numSourceRows -> 3245`, `numTargetRowsUpdated -> 0` |
| **Late-arrival safe** | Stale batch replayed: `numSourceRows -> 1780`, `numTargetRowsUpdated -> 0` |
| **Recoverable** | Batch log records every batch; a crashed run resumes from it |

Two independent idempotency layers: a **batch log** (a convention the pipeline enforces) and the
**MERGE condition** `s._event_ts > t._event_ts` (a property of the operation). Conventions get
bypassed; properties do not.

Without that MERGE condition, a stale batch would silently roll rows *backwards* — a delivered
order reverting to "created", with nothing raised.

---

## Findings

Full detail with limitations: **[docs/findings.md](docs/findings.md)**

**Late delivery destroys review scores.** The strongest result:

![Bar chart: share of orders rated 1 or 2 stars by delivery outcome. Very early 8.9%, early 9.9%, on time 12.2%, late 1-7 days 49.3%, late 8+ days 79.4%](docs/images/delivery-vs-reviews.png)

| Delivery | Orders | Avg review | % 1–2 star |
|---|---|---|---|
| On time | 1,292 | 4.04 | 12.2% |
| **Late 1–7 days** | 3,672 | **2.72** | **49.3%** |
| Late 8+ days | 2,863 | 1.69 | 79.4% |

Slipping to *even one week* late **quadruples** the 1–2 star rate. Note also that 89% of orders
arrive **early** — Olist pads its delivery estimates heavily, which makes the misses more damaging
because they break an expectation the platform set generously.

**The worst sellers are inconsistent, not slow.** Every top-10 seller by late-rate has a
*negative* average delay — they deliver early on average while being late a quarter of the time.
Ranking by average delivery time would have found none of them. The mean hides variance.

**Revenue is concentrated:** 15.09% of customers produce 50% of revenue — measured with a
running-total window, not assumed from 80/20.

**Retention is structurally low, not deteriorating:** ~2% return within 90 days, stable across 20
months. Olist is a marketplace of one-time buyers.

**No geographic cancellation anomaly** — 0.44%–0.78% against a 0.63% national rate. Reported as a
negative result rather than dressed up.

---

## Repository

```
src/ingest/        download_olist.py          local download + SHA-256 manifest
src/bronze/        build_bronze.py            raw landing + reconciliation
src/silver/        silver_rules.py            the rules, with a test harness
                   build_silver.py            applies them + validation
src/gold/          build_gold.py              dimensional model + grain assertions
src/analytics/     run_analytics.py           8 business questions
                   run_analytics_fixed.py     two of them, corrected
src/incremental/   incremental_pipeline.py    MERGE, idempotency, late arrival
sql/               analytics.sql              generated from the Python source
docs/              engineering-decisions.md   ED-001 … ED-007, with costs
                   findings.md                results + limitations
                   phase0-decisions.md        domain/dataset selection, verified
                   images/                    architecture + findings charts
```

## Running it

```bash
python src/ingest/download_olist.py          # local: fetch + verify
```
Upload `data/raw/olist/` to a Databricks Volume, then run in order:
`build_bronze` → `build_silver` → `build_gold` → `run_analytics` → `incremental_pipeline`.

Each script is **self-contained** — no hidden dependency on another notebook cell having run.

---

## Data

**Olist Brazilian E-Commerce Public Dataset**, CC BY-NC-SA 4.0. Real marketplace data, ~100k
orders, Sept 2016 – Oct 2018. Kaggle requires a login; a complete HuggingFace mirror does not.

**Usable analytical window is narrower than the dataset:** January 2017 – August 2018. 2016 is a
pilot period (305 orders, and **November 2016 has zero orders** — found only by a `LEFT JOIN`
from `dim_date`, which is the concrete argument for having a date dimension).

## Known limitations

Stated in full in [docs/findings.md](docs/findings.md). In brief: `LAG` skips the 2016 data gap;
the 2018-07 cohort is partially censored; seller rankings use a 100-item volume floor; 610
products have no category; geolocation coordinates are per-zip medians; and the delivery/review
result is **correlation, not proven causation**.
