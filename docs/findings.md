# Findings

Results from the Gold layer. Every number here was produced by a query in
`src/analytics/`, against the real Olist data — 99,441 orders, 96,096 customers,
Sept 2016 – Oct 2018.

Limitations are stated alongside the findings, not hidden at the bottom.

---

## The analysable window is narrower than the dataset

The raw data spans Sept 2016 to Oct 2018, but the edges are not usable:

| Period | Orders | Verdict |
|---|---|---|
| 2016-09 | 4 | Pilot |
| 2016-10 | 300 | Pilot |
| **2016-11** | **0** | **Platform dark for a full month** |
| 2016-12 | 1 | Pilot |
| 2017-01 → 2018-08 | 300–7,500/mo | **Real trading** |
| 2018-09 | 16 | Data cut-off tail |
| 2018-10 | 4 | Data cut-off tail |

**Usable window: January 2017 – August 2018, twenty months.**

The empty November 2016 is invisible in any `GROUP BY` over the fact table — there are no rows
to group. It was only found by a `LEFT JOIN` from `dim_date`, which is the concrete argument for
having a date dimension at all.

---

## 1. Repeat purchase — the number the obvious query gets wrong

| Measure | Value |
|---|---|
| Distinct customers (`customer_unique_id`) | **96,096** |
| Customers who ordered more than once | **2,997** |
| **Repeat rate** | **3.12%** |
| Most orders by one person | 17 |

Joining on `customer_id` instead returns **0.00%** — because `customer_id` is unique per *order*
(99,441 of them, exactly the order count). It is an order-customer key, not a person.

A 0.00% repeat rate is wrong and looks entirely plausible. This is the single most important
correctness decision in the project.

## 2. Revenue is concentrated

**15.09% of customers produce 50% of revenue** (14,403 of 95,420 revenue-generating customers;
R$13.59M total).

Steeper than the 80/20 rule of thumb — measured with a running-total window rather than assumed.

## 3. Late delivery destroys review scores

The strongest result in the project.

| Delivery outcome | Orders | Avg review | % 1–2 star |
|---|---|---|---|
| Very early (10+ days) | 61,854 | 4.33 | 8.9% |
| Early | 26,795 | 4.23 | 9.9% |
| On time | 1,292 | 4.04 | 12.2% |
| **Late 1–7 days** | 3,672 | **2.72** | **49.3%** |
| Not delivered | 2,965 | 1.74 | 78.3% |
| Late 8+ days | 2,863 | 1.69 | 79.4% |

Slipping from on-time to **even one week late quadruples** the 1–2 star rate, from 12.2% to
49.3%. The delivery → review chain is measured, not assumed.

Note also that 88,649 of 99,441 orders (89%) arrive **early**. Olist's delivery estimates are
heavily padded — which makes the lateness that does occur more damaging, because it breaks an
expectation the platform itself set generously.

## 4. The worst sellers are inconsistent, not slow

Sellers ranked by late-delivery rate (minimum 100 items sold):

| Seller | Items | Avg delay | % late |
|---|---|---|---|
| a49928bc… | 104 | **−4.6 days** | 25.0% |
| 06a2c3af… | 402 | **−11.3 days** | 23.6% |
| cd68562d… | 129 | **−7.6 days** | 20.2% |

**Every average delay is negative** — these sellers deliver *early* on average while being late
a quarter of the time. Their problem is **variance, not speed**, and the mean completely hides
it. Ranking sellers by average delivery time would have found none of them.

## 5. Cohort retention is low and stable — the "collapse" was an artefact

**This finding was wrong on the first attempt and is reported here corrected.**

The first query asked "did this customer ever order again?" and showed retention falling from
7.59% (2017-01) to 1.23% (2018-06). That looked like a business in decline.

It was **right-censoring**. A customer acquired in January 2017 had 21 months to return before
the data ends; one acquired in June 2018 had four. Later cohorts look worse automatically.

Corrected by asking a fixed-window question — "did they return **within 90 days**?" — and
excluding cohorts without a full 90 days of observation:

| Cohort | 90-day retention |
|---|---|
| 2017-01 | 3.14% |
| 2017-06 | 2.68% |
| 2017-12 | 1.57% |
| 2018-03 | 1.78% |
| 2018-06 | 1.03% |

**Corrected reading: 90-day retention sits around 2%, roughly stable through 2017, drifting mildly
lower in the first half of 2018.**

That is a more useful conclusion than the original. Olist does not have a *deteriorating*
retention problem — it has a **structural** one. It is a marketplace of one-time buyers, and that
is a business-model characteristic rather than something that broke.

## 6. Cancellation rates show no geographic variation — a negative result

| State | Orders | Cancel rate | vs national |
|---|---|---|---|
| SP | 41,746 | 0.78% | +0.15pp |
| RJ | 12,852 | 0.67% | +0.04pp |
| ES | 2,033 | 0.44% | −0.19pp |

National rate 0.63%; the full spread across states with 500+ orders is **0.34 percentage points**.

**There is no geographic cancellation anomaly.** The query was built to find one and did not.
Reported as a negative result rather than presented as a finding.

---

# Known limitations

Stated because they affect how the numbers above should be read.

1. **`LAG` skips the data gap.** In the month-over-month query, `LAG` returns the previous
   *row*, not the previous *calendar month*. Because November and December 2016 are excluded,
   January 2017's "growth" is measured against October 2016 — a three-month jump, not a month.
   Growth figures should be read from 2017-02 onward.

2. **The 2018-07 cohort is partially censored.** 3,260 of its 6,071 customers had a full 90-day
   window and 2,811 did not, so the included portion contains only early-July buyers and remains
   mildly biased. The clean cohort range is **2016-10 → 2018-06**.

3. **Seller rankings use a 100-item volume floor.** Without it, "worst sellers" is dominated by
   sellers with a handful of orders. The threshold is a judgment call, not a derived value.

4. **610 products have no category** in the source. They appear as `unknown` in
   category-level aggregates rather than being dropped.

5. **Geolocation coordinates are medians per zip prefix** (ED-004), so they may not correspond to
   any single real address. Adequate for regional analysis, not for precise geocoding.

6. **Correlation is not causation.** Finding 3 shows late delivery *associates* with low review
   scores. The direction is plausible and the effect is large, but the data cannot rule out a
   common cause — for example, a struggling seller producing both late shipments and poor
   products.
