# Engineering Decisions

A record of the non-obvious choices in this project, why they were made, and what evidence
supports them. Decisions are numbered and dated so they can be revisited.

---

## ED-001 — Bronze reads CSV with `multiLine=true`, and reconciles row counts

**Date:** 2026-08-26
**Status:** Adopted
**Layer:** Bronze

### The problem

The first Bronze load reported success. It was wrong.

| Source of truth | `order_reviews` rows |
|---|---|
| Physical newline count | 104,719 |
| **Python `csv` module** | **99,224** |
| **pandas `read_csv`** | **99,224** |
| **Spark, default options** | **104,162** |
| Spark `_corrupt_record` count | **0** |

Spark produced **4,938 rows that do not exist**, and reported **zero corrupt records** while
doing it.

### Why Spark behaved that way

3,852 values in `review_comment_message` contain a newline **inside the quoted field** — normal
for free-text customer comments.

Spark's CSV reader defaults to `multiLine=false`. In that mode the reader treats every newline
as a row boundary, including ones inside quotes. A single review is shattered into fragments.

The fragments do not appear as corrupt because each one still parses as a structurally valid
row — right delimiter, columns padded with nulls. `PERMISSIVE` mode had nothing to complain
about. **This is silent corruption that reports success**, which is the most dangerous failure
mode a pipeline has.

Note also that the physical line count (104,719) is *also* wrong, for the same underlying
reason. Counting newlines is not counting records. The initial data profile made that mistake
and it propagated until Spark disagreed.

### What we changed

1. **`multiLine=true`** — the reader now respects quoted newlines.
2. **`quote='"'`, `escape='"'`** — RFC-4180 CSV escapes a literal quote as `""`. Spark's default
   escape character is a **backslash**, which mis-parses any comment containing a quotation mark.
   This had not yet caused a visible failure, but it was the same class of latent bug.
3. **`EXPECTED_ROWS` reconciliation.** Every table's Spark row count is compared against a count
   taken locally with a real CSV parser. A mismatch **raises and stops the pipeline**.

### The cost, stated honestly

`multiLine=true` makes a file **unsplittable**. Spark can no longer divide it across tasks, so
one file is read by one core.

At 61 MB (largest file here) that is irrelevant. On a multi-GB file it would be a serious
bottleneck — and the correct fix at that scale is *not* to accept single-threaded reads, but to
convert the source to a splittable format such as Parquet or JSONL at the ingestion boundary,
before Spark ever sees it.

### How we know it improved

Re-run Bronze. `order_reviews` must report **99,224** rows and the reconciliation check must
pass. If Spark disagrees with the local parser by even one row, the pipeline now fails instead
of continuing.

### Interview value

This answers several questions at once:

- *"How do you know your pipeline is correct?"* — Because it reconciles against an independent
  count and fails when it disagrees. Before that control existed, it was wrong and said it was
  fine.
- *"What is the hardest bug you have found?"* — One that reported zero errors.
- *"Why not just trust `_corrupt_record`?"* — Because malformed data can be structurally valid.
  Absence of parse errors is not evidence of correctness.

---

## ED-002 — Bronze stores every column as STRING

**Date:** 2026-08-26
**Status:** Adopted
**Layer:** Bronze

**Decision:** no type inference at the Bronze boundary. Every source column lands as `STRING`.

**Why:** type casting is a *decision*, and a lossy one. If Spark infers types at ingest, a value
like `2017-13-45` in a date column silently becomes `NULL` — indistinguishable afterwards from a
genuinely missing value. The original is destroyed at the front door, before anyone has looked
at it.

Reading as STRING means Bronze cannot lose information it has not yet interpreted. Casting
happens in Silver, where each rule is written down, tested, and reversible against Bronze.

**Cost:** Silver must do explicit casting work, and Bronze tables are larger than typed
equivalents. Both are acceptable in exchange for a recoverable raw layer.

---

## ED-003 — `_row_hash` excludes metadata columns

**Date:** 2026-08-26
**Status:** Adopted
**Layer:** Bronze

**Decision:** `_row_hash` is `sha2(concat_ws("||", <source columns only>), 256)`. The four
metadata columns (`_ingest_ts`, `_source_file`, `_batch_id`, `_row_hash`) are excluded.

**Why:** if `_ingest_ts` were part of the fingerprint, every re-run would produce different
hashes for identical source rows, and the pipeline could never recognise data it had already
seen. Idempotency in Phase 5 depends on this hash being **stable across runs** — which requires
it to depend only on the source content.

**Evidence it works:** the first Bronze load surfaced 261,831 exact duplicate rows in
`geolocation` (1,000,163 rows → 738,332 distinct hashes, 26.2% duplication) without any
dedup logic being written. The fingerprint found them on its own.

---

## ED-004 — Geolocation resolved by median coordinate + modal city

**Date:** 2026-08-26 · **Status:** Adopted · **Layer:** Silver

**Problem:** 1,000,163 geolocation rows for 19,015 zip prefixes (52.6 rows each, worst 1,146).
Downstream needs exactly one location per prefix.

**Decision:** median latitude/longitude, most frequent city/state.

**Why median over mean:** the dataset contains coordinates that fall outside Brazil. The mean is
dragged toward outliers, so one bad row shifts the answer for the whole prefix. The median
ignores extremes by construction.

**Why modal city/state:** text cannot be averaged, and a city name should be one that was
actually observed rather than a blend.

**Why not `dropDuplicates()`:** it returns whichever row Spark processed first, which can differ
between runs. A non-reproducible pipeline cannot be tested.

**Cost:** a median coordinate may match no single real address. Acceptable for regional analysis;
wrong if rooftop-accurate geocoding were required — that would need a geocoding service.

**Result:** 1,000,163 → 19,015 rows, exactly the distinct prefix count.

---

## ED-005 — Reviews deduplicated "latest wins", with a four-column tie-break

**Date:** 2026-08-26 · **Status:** Adopted · **Layer:** Silver

**Problem:** `review_id` is treated as a primary key in every published schema of this dataset.
It is not — 814 ids appear more than once, with *different* content each time and zero
fully-identical rows.

**Decision:** keep the newest version per `review_id`, ordered by `review_answer_timestamp`,
then `review_creation_date`, then `review_score`, then `review_comment_message`.

**Why latest wins:** a later answer timestamp means the review was updated. The newest state is
the current state — the same rule the Phase 5 MERGE applies to late-arriving records.

**Why four columns:** ordering on the timestamp alone is non-deterministic when two rows tie.
Each additional column only breaks ties the previous ones left, and the final one compares the
comment text, so rows can only remain tied if genuinely identical.

**Result:** 99,224 → 98,410 rows. Exactly 814 removed, matching the measured duplicate count.

---

## ED-006 — Product category: two defects, split apart

**Date:** 2026-08-26 · **Status:** Adopted · **Layer:** Silver

**Problem:** a single validation check reported **623** products with no English category. That
number conflated two unrelated causes:

| Cause | Count | Fixable |
|---|---|---|
| No category recorded in the source at all | 610 | No |
| Category present, but absent from the 71-row lookup | 13 | **Yes** |

The lookup covers 71 categories; products contain 73.

**Decisions:**

1. **Extend the reference data in code** for the two missing categories —
   `portateis_cozinha_e_preparadores_de_alimentos` and `pc_gamer`. Declared in
   `CATEGORY_TRANSLATION_ADDITIONS` so the addition is visible in review and in git history.
   Reference data may be extended; source data may not.
2. **Leave the 610 nulls as null.** No category was recorded; inventing one would be fabrication.
   Gold may group them as "unknown" for reporting.
3. **Split the check in two.** The lookup-miss check must now be **0** — it is a control. The
   null-category check is a *measured finding*, expected to sit near 610.

**The general lesson:** a check that merges different causes tells you something is wrong but not
what to do. Splitting it turned one vague warning into one fixable bug and one documented
limitation.

---

## ED-007 — Quarantine: no row leaves the pipeline without a reason

**Date:** 2026-08-28 · **Status:** Adopted · **Layer:** Silver

**The gap this closes.** Phase 0 planned a `q_silver_rejects` table. It was never built, and
Silver shipped for two days *validating and reporting* violations without recording the rows that
actually left the pipeline. The README and the architecture diagram both described quarantine as
if it existed. That was wrong and is now corrected — the claim came before the code, which is the
inverse of how this project is supposed to work.

**Decision:** `silver.q_rejects`, holding `source_table`, `record_key`, `reject_reason`,
`_quarantined_at`.

**Why it matters:** dropping rows is normal. Dropping them *silently* is not. If a row disappears
between Bronze and Silver and nothing records why, the row count moves and nobody can explain it —
the same failure mode as ED-001, where a load reported success while being wrong.

**Two categories, both real here:**

| Reason | Expected | Meaning |
|---|---|---|
| `superseded_review_version` | **814** | An older review replaced by a newer one during dedup. Not corrupt — no longer current. |
| `delivered_before_purchased` | 0 | Impossible timestamp ordering. |
| `price_null_or_not_positive` | 0 | A line item with no sale value. |

**An empty hard-failure count is a result, not an empty table.** It says the source passes every
rule Silver enforces, which is worth publishing rather than hiding.

**Cost:** `rank_reviews()` had to be split out of `dedupe_reviews()` so the losing versions could
be captured instead of discarded inside the function. Slightly more code for a complete audit
trail of every row removed.
