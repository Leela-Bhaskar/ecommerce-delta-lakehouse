# Résumé and Interview Assets

Everything here is backed by something that actually ran. No invented metrics.

---

## 1. Two-line project description

> Built a production-style Delta Lakehouse on 99,441 real Brazilian e-commerce orders — Bronze/
> Silver/Gold in PySpark on Databricks, with incremental `MERGE`, idempotency guarantees and
> row-count reconciliation controls that stop the pipeline on mismatch.
> Modelled 5 dimensions and 3 fact tables with automated grain assertions, then answered eight
> business questions in Spark SQL using window functions, cohort analysis and Pareto concentration.

---

## 2. Résumé bullets

Use three or four. Bullet 1 is the strongest — it describes a bug that reported success, which
almost no fresher can claim.

> - Built a **Bronze/Silver/Gold Delta Lakehouse** in **PySpark** on **Databricks** over 1.55M
>   rows across 9 source tables, and **caught a silent CSV-parsing defect that inflated one table
>   by 4,938 rows while reporting zero corrupt records**; added source reconciliation that now
>   halts the pipeline on any row-count mismatch.

> - Designed a **dimensional model** (5 dimensions, 3 facts) with **automated grain assertions**
>   that detect join fan-out, keeping `fact_orders` at exactly **99,441 rows** despite joining
>   three one-to-many tables; resolved a dataset key trap where the obvious join reports a
>   **0.00% repeat-purchase rate** instead of the correct **3.12%**.

> - Implemented an **incremental pipeline using Delta `MERGE`** with a batch log and event-time
>   condition, **proven idempotent and safe against late-arriving data** via Delta
>   `operationMetrics` (3,245 replayed rows → 0 writes); designed for mid-run failure recovery.

> - Answered 8 business questions in **Spark SQL** using **window functions** (`LAG`, `RANK`,
>   running totals), finding that **late delivery quadruples 1–2 star reviews (12.2% → 49.3%)**;
>   **identified and corrected right-censoring** in an initial cohort analysis that had wrongly
>   shown retention collapsing.

**Shorter variants** if space is tight:

> - Built a **Delta Lakehouse** (Bronze/Silver/Gold) in **PySpark**/**Databricks** over 1.55M rows;
>   caught a silent parsing defect inflating a table by 4,938 rows and added reconciliation
>   controls that halt the pipeline on mismatch.
> - Modelled 5 dimensions + 3 facts with **grain assertions** preventing join fan-out; built an
>   idempotent, late-arrival-safe **Delta `MERGE`** pipeline with a batch log.
> - Analysed delivery performance in **Spark SQL** with **window functions**: late delivery
>   quadruples 1–2 star reviews; corrected right-censoring in a cohort analysis.

---

## 3. Technical skills line

> **Data Engineering:** PySpark, Delta Lake, Spark SQL, Databricks, medallion architecture,
> dimensional modelling, incremental `MERGE`/upserts, idempotent pipelines, data quality controls,
> Python, Git

Add only if the JD asks and you have prepared it: partitioning strategy, broadcast joins,
window functions, schema evolution.

---

## 4. GitHub description (350 chars)

> Production-style Delta Lakehouse on 99k real Brazilian e-commerce orders. PySpark + Databricks,
> Bronze/Silver/Gold, incremental MERGE with proven idempotency, grain assertions preventing join
> fan-out, and Spark SQL analytics with window functions. Includes a silent data-corruption bug
> caught by reconciliation, and a corrected cohort analysis.

---

# Interview preparation

## The three stories to have ready

### Story 1 — "The hardest bug I found reported zero errors"

> Bronze loaded and said everything was clean. It was wrong. Spark read the reviews table as
> 104,162 rows when the true count is 99,224 — nearly 5,000 rows that do not exist — and reported
> **zero** corrupt records.
>
> The cause: 3,852 review comments contain a newline *inside* the quoted field. Spark's CSV
> reader defaults to `multiLine=false`, so it treated each of those as a row boundary and
> shattered single reviews into fragments. Each fragment still parsed as a structurally valid
> row, so `PERMISSIVE` mode had nothing to flag.
>
> I fixed the parser options and added reconciliation against an independent CSV parse, so the
> pipeline now fails instead of publishing. The lesson I took: **absence of parse errors is not
> evidence of correctness.**

**Follow-up — what did it cost?** `multiLine=true` makes files unsplittable: one file, one core.
Irrelevant at 61 MB. On a multi-GB file the right fix is converting to Parquet at ingest rather
than accepting single-threaded reads.

### Story 2 — "I published a wrong conclusion and caught it"

> My first cohort query showed retention falling from 7.6% to 1.2%. It looked like a business in
> decline. It was **right-censoring** — a customer acquired in January 2017 had 21 months to
> return before the data ends; one acquired in June 2018 had four. Later cohorts look worse
> automatically.
>
> I re-ran it with a fixed 90-day window and excluded cohorts without a full 90 days of
> observation. Retention is roughly **2% and stable**. The conclusion changed from "deteriorating"
> to "structurally low — a marketplace of one-time buyers", which is a different business problem.
>
> Both queries are still in the repo. The diff is the analysis.

### Story 3 — "The dataset sets a trap and most people fall in"

> Olist has two customer keys. `customer_id` is unique **per order** — 99,441 of them, exactly the
> order count. `customer_unique_id` is the actual person — 96,096.
>
> Join on the first and every customer looks brand new: a **0.00% repeat rate**, which is wrong
> and looks completely plausible. The real answer is 3.12%, with one customer ordering 17 times.
>
> Every fact table carries `customer_unique_id` as the customer key; `customer_id` is kept only
> for lineage.

---

## Expected questions, with answers grounded in this project

**"Why PySpark instead of Pandas here?"**
At 120 MB, Pandas would beat Spark on a single pass, and I would say so. I used Spark because the
*pipeline* needs idempotent `MERGE`, schema enforcement and time travel on a transactional table
format — properties Pandas does not have at any size. Volume was never the argument.

**"What makes your pipeline idempotent?"**
Two independent layers. A batch log skips any `batch_id` already recorded as successful — that is
a convention the pipeline enforces. And the `MERGE` only updates when the incoming event
timestamp is newer — that is a property of the operation. I keep both because conventions get
bypassed and properties do not. Delta's own `operationMetrics` confirm it: a forced replay of
3,245 rows produced zero writes.

**"What happens if yesterday's data arrives today?"**
The `MERGE` condition `s._event_ts > t._event_ts` rejects it. Without that condition a stale batch
would roll rows backwards — a delivered order reverting to "created" — and nothing would error. I
tested it explicitly by replaying an old snapshot after a newer one.

**"What happens if the pipeline fails halfway?"**
Delta gives ACID at the table level, so a failed `MERGE` does not leave a half-written table. The
batch log records which batches succeeded, so a re-run resumes rather than restarting.

**"How would you optimise a slow PySpark job?"**
Count the actions first. My validation code originally called `.count()` per check — ten checks
meant ten full scans of unchanged data. I rewrote it as a single aggregation emitting 1/0 per
check. Transformations are lazy and free; every action starts a job. That is the most common
mistake I see and the one I made.

**"What is join fan-out and how do you prevent it?"**
Joining a one-to-many table onto a fact at the "one" grain multiplies rows silently — no error,
just inflated sums. I nearly did it: reviews are unique per `review_id`, but one order can have
several. Every table joined into `fact_orders` is pre-aggregated to order grain first, and grain
assertions verify row count equals distinct key count afterwards.

**"Explain `PARTITION BY`."**
Careful — it means two different things. `Window.partitionBy` is a *logical* grouping for ranking
rows. `df.repartition()` is a *physical* split of data across the cluster. Same word, unrelated
concepts.

**"How do you know your data is correct?"**
I separate controls from findings. A control means non-zero is a bug and the pipeline stops — row
reconciliation, grain assertions, referential integrity. A measured finding means non-zero is a
known limitation I report — 610 products with no category, 2,965 undelivered orders. Conflating
them means either ignoring real bugs or chasing unfixable ones.

**"What would you do differently / what is missing?"**
Three things. The performance work runs on an amplified table because 120 MB cannot demonstrate
skew handling, and I label that table synthetic rather than claiming the real data is bigger. I
could not demonstrate Adaptive Query Execution because Free Edition blocks reading that config
entirely. And my delivery-versus-review finding is correlation — the effect is large and the
direction is plausible, but the data cannot rule out a struggling seller causing both.

---

## Known weak spots — prepare these before interviewing

- **Partitioning strategy.** The project does not partition Gold tables; at this size it would
  hurt. Be ready to explain *when* you would partition (large tables, high-cardinality filter
  columns, and files landing in the 128 MB–1 GB range).
- **Broadcast joins.** Understand why Spark broadcasts a small table to every executor to avoid a
  shuffle, and roughly where the threshold sits.
- **Shuffle.** Be able to say which operations cause one (joins, `groupBy`, `distinct`, window
  functions with `PARTITION BY`) and why they are expensive.
- **Schema evolution.** The project uses `overwriteSchema`; know what `mergeSchema` does and when
  each is appropriate.
