# BigQuery Slot Commitment Analysis
### Raymond Limited — Should We Switch from On-Demand to Capacity Pricing?
### Prepared: April 2026

---

## Recommendation: Do Not Buy Slot Commitments Now

Raymond's current bill is caused by **misconfigured systems processing far more data than needed** — not by an inefficient pricing model. Slot commitments (capacity-based pricing) change how you pay for compute but do not reduce the volume of data scanned. The root problems must be fixed first.

> Pricing basis: $6.25/TiB on-demand, Standard edition $0.04/slot-hour — [cloud.google.com/bigquery/pricing](https://cloud.google.com/bigquery/pricing) × ₹92.8/USD

---

## Background: Two Pricing Models

BigQuery offers two compute pricing models:

**On-demand pricing** — you pay per TiB (tebibyte — a unit of data volume; 1 TiB ≈ 1.1 TB) of data scanned by each query. No upfront commitment. Scales automatically up to 2,000 concurrent slots (virtual CPUs used to execute queries). Ideal for variable or bursty workloads.

**Capacity pricing (slot commitments)** — you purchase a fixed number of slots for a minimum duration. You pay per slot-hour regardless of whether queries are running. Available in three editions: Standard ($0.04/slot-hour), Enterprise ($0.06/slot-hour), Enterprise Plus ($0.10/slot-hour). Optional 1-year (10% discount) or 3-year (20% discount) commitments reduce the per-slot-hour rate further.

The two models are roughly equivalent in cost for an average, steady workload. Capacity pricing becomes cheaper when:
- Usage is **high volume** (industry guidance: above ~200 TiB/month consistently)
- Usage is **steady and predictable** (not bursty)
- You can commit to a minimum slot count for 1–3 years

---

## Why Slots Would Not Help Raymond Right Now

### Problem 1: The high bill is caused by misconfiguration, not pricing model

Raymond's current bill of ₹19L/month is driven by:
- Fivetran executing 9,288 MERGE statements (database operations that scan the full destination table to detect changes) per day on unpartitioned tables
- An internal pipeline running ~100 times/day due to an Airflow (workflow orchestration tool) retry bug — it should run 12 times/day
- A new pipeline processing 90 days of historical data nightly for reports that only need yesterday's data

Switching to slot pricing does not reduce the number of queries or the volume of data scanned. The same 3,275 TiB/month would still be processed, just billed differently.

### Problem 2: Raymond's workload is bursty — on-demand is the better model for bursty workloads

Fivetran peaks at **387 MERGE queries per hour** during business hours, then drops significantly at other times. With slot commitments, you must provision enough slots to handle peak load — and pay for those slots even when they sit idle.

On-demand pricing is specifically designed for bursty workloads: you pay only when queries run, with no idle slot cost. As one GCP engineering resource notes: *"On-demand pricing is perfect for spiky workloads since you never pay for unused slots, and your queries use all the compute power available at the time they run."*

### Problem 3: Switching to slots before fixing would likely cost more

To handle Raymond's current peak Fivetran load, approximately 700–1,000 slots would be required. At Standard edition pay-as-you-go:

| Slot Count | Monthly Cost (Standard, $0.04/slot-hour) | INR (₹92.8/USD) |
|-----------|------------------------------------------|-----------------|
| 50 slots (minimum) | $1,460 | ₹1.35L — but insufficient for the workload |
| 700 slots | $20,440 | ₹19.0L — same as current on-demand bill |
| 1,000 slots | $29,200 | ₹27.1L — more expensive |

Buying slots now would not reduce the bill and could increase it.

---

## The Correct Sequence: Fix First, Then Evaluate

### Step 1 — Implement the 6 cost optimisation recommendations

After all fixes are applied, the estimated monthly workload drops from 3,275 TiB to approximately 37–60 TiB:

| Source | Current TiB/month | After Fixes |
|--------|------------------|-------------|
| Fivetran D365 sync | 2,292 TiB | ~0.02 TiB |
| Internal pipeline (comp-1) | 1,411 TiB | ~9 TiB |
| New pipeline (comp-2) | 135 TiB | ~1.5 TiB |
| BI tools + users | ~26 TiB | ~26 TiB |
| **Total** | **3,275 TiB** | **~37–60 TiB** |

At 60 TiB/month on-demand: **~₹3.5L/month**

### Step 2 — Evaluate slots after 2–3 months of stable optimised usage

At the optimised workload level (~60 TiB/month), on-demand remains the more cost-effective model:

| Model | Monthly Cost at 60 TiB | Notes |
|-------|----------------------|-------|
| On-demand | ~₹3.5L | Pay only for data scanned |
| Standard slots (50 minimum) | ₹1.35L | Only cheaper if queries consistently consume all 50 slots |
| Standard slots (autoscaling) | Comparable to on-demand | Autoscaling charges per slot-hour consumed — similar to on-demand at this volume |

Industry guidance: capacity pricing becomes consistently cheaper above **~200 TiB/month** of steady usage. Raymond's optimised workload at ~60 TiB/month is well below this threshold.

### Step 3 — Use GCP's Slot Recommender tool

After 30 days of optimised usage, run GCP's built-in **Slot Recommender** ([cloud.google.com/bigquery/docs/slot-recommender](https://cloud.google.com/bigquery/docs/slot-recommender)). This tool analyses your actual 30-day slot consumption history and produces a cost-optimal recommendation — including whether a commitment would save money, which edition to use, and how many slots to purchase. It accounts for your actual usage patterns, not estimates.

The **Slot Estimator** ([cloud.google.com/bigquery/docs/slot-estimator](https://cloud.google.com/bigquery/docs/slot-estimator)) can also model hypothetical scenarios before committing.

---

## When Slots Would Make Sense for Raymond

Slot commitments become worth evaluating if:

1. The optimised workload grows above ~200 TiB/month consistently
2. The Slot Recommender confirms a positive ROI
3. The workload becomes more predictable (steady daily pipelines rather than bursty Fivetran syncs)

If those conditions are met, a **Standard edition** commitment with autoscaling would be the starting point — it provides the lowest per-slot-hour rate ($0.04) with no advanced features required for Raymond's current use case.

---

## Summary

| Scenario | On-demand | Slots | Verdict |
|----------|-----------|-------|---------|
| Current (broken, 3,275 TiB/month) | ₹19L | ₹19L–₹27L (estimated) | On-demand equal or better; slots don't fix the problem |
| After fixes (~60 TiB/month) | ₹3.5L | ₹1.35L+ (minimum) | On-demand wins — workload too small and intermittent |
| After fixes + growth (200+ TiB/month) | Depends | Depends | Re-evaluate with Slot Recommender |

**The correct action: implement the 6 cost optimisation recommendations first. Evaluate slot commitments after 2–3 months of stable, optimised usage using GCP's Slot Recommender tool.**

---

## References

| Topic | Source |
|-------|--------|
| BigQuery pricing (on-demand and capacity) | [cloud.google.com/bigquery/pricing](https://cloud.google.com/bigquery/pricing) |
| BigQuery Slot Recommender | [cloud.google.com/bigquery/docs/slot-recommender](https://cloud.google.com/bigquery/docs/slot-recommender) |
| BigQuery Slot Estimator | [cloud.google.com/bigquery/docs/slot-estimator](https://cloud.google.com/bigquery/docs/slot-estimator) |
| Introduction to workload management (on-demand vs capacity) | [cloud.google.com/bigquery/docs/reservations-intro](https://cloud.google.com/bigquery/docs/reservations-intro) |
| BigQuery editions overview | [cloud.google.com/bigquery/docs/editions-intro](https://cloud.google.com/bigquery/docs/editions-intro) |

---

*Report prepared: April 2026 | Analysis based on observed usage: March 7 – April 6, 2026*
*Data source: BigQuery INFORMATION_SCHEMA (system view exposing job-level metadata including bytes processed and slot usage)*
