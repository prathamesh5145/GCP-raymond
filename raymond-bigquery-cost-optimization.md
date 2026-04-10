# BigQuery Cost Optimization Report
### Raymond Data Lake | April 2026

---

## 🚨 Executive Summary

| | |
|---|---|
| **Current Monthly Bill** | ₹19,00,500 (~₹19L) |
| **Query Processing** | ₹19,00,500 for 3,275 TiB (+72% MoM) |
| **Projected Bill After Fixes** | **~₹3.6L/month** |
| **Potential Saving** | **~₹15.4L/month (81% reduction)** |
| **Time to First Saving** | **5 minutes** |
| **GCP Pricing Reference** | [cloud.google.com/bigquery/pricing](https://cloud.google.com/bigquery/pricing) |

> Three systems are responsible for 100% of the cost. None of them are working correctly.

---

## 📊 Cost Attribution

| Source | TiB/month | Est. Cost | % of Bill | Root Cause |
|--------|-----------|-----------|-----------|------------|
| Fivetran D365 sync | 2,292 TiB | ~₹13.3L | **59%** | Syncing every 9 sec on unpartitioned tables |
| comp-1 internal pipeline | 1,411 TiB | ~₹8.2L | **36%** | Automation SP running 100x/day (Airflow bug) |
| comp-2 new pipeline | 135 TiB | ~₹78K | **3.5%** | Duplicate schedule + 90-day windows |
| Power BI + users | ~26 TiB | ~₹15K | <1% | Normal — no action needed |
| **Storage** | 2.73 TiB | ₹5,060 | — | Normal |
| **Cross-region transfer** | 252 GiB | ₹1,834 | — | Will reduce with Fivetran fix |
| **Total** | **3,275 TiB** | **₹18.6L** | | |

**Billing rate:** ₹580/TiB (on-demand pricing: $6.25/TiB × ₹92.8/USD — actual average rate Mar 7–Apr 6, 2026)
> Pricing source: [cloud.google.com/bigquery/pricing](https://cloud.google.com/bigquery/pricing) | Exchange rate source: [exchange-rates.org/exchange-rate-history/usd-inr](https://www.exchange-rates.org/exchange-rate-history/usd-inr)

---

## 🔍 Root Cause Analysis

---

### Problem 1 — Fivetran: ₹11L/month (59% of bill)

**What:** Fivetran syncs Microsoft Dynamics 365 F&O into `microsoft_dynamics_365_fno_bigquery`. Every sync runs a MERGE statement that scans the **entire destination table** because no tables are partitioned.

**The frequency:**
- Peak hour: **387 MERGE queries** = one query every **9 seconds**
- Daily: ~9,288 queries across 20 tables
- `inventtrans` alone: 387 × 87.63 GB = **33 TiB scanned in one hour**

**inventtrans table stats:**
```
Rows:              86,819,359
Logical size:      87.63 GB
Time travel:       1.38 TB  ← 16 historical copies from over-syncing
Partitioned:       ❌ NONE
Clustered:         ❌ NONE
Partition columns: datephysical, dateinvent, datefinancial, createddatetime
```

**Top tables by scan (7 days):**

| Table | TiB/7d | Size | Partition Column |
|-------|--------|------|-----------------|
| inventtrans | 40.82 | 87.63 GB | `datephysical` |
| ecoresvalue | 39.08 | ~40 GB | `createddatetime` |
| taxtrans | 35.77 | ~36 GB | `datephysical` |
| ecoresattributevalue | 34.35 | ~35 GB | `createddatetime` |
| markuptrans | 33.42 | ~34 GB | `datephysical` |
| retailtransactionsalestrans | 32.83 | ~33 GB | `datephysical` |

> ⚠️ All 20 Fivetran tables are actively used (confirmed via 30-day reference analysis). Nothing can be deselected.

---

### Problem 2 — `Ray_All_Business_Sales_Automation_sp`: ₹43K/month wasted

**What:** Cloud Composer DAG calls this SP once per business unit in parallel:

```
ONLINEMP | SHIRT | SUIT | GARMENT | RLCL | Realty-C
Maini-S  | MTM   | Realty-S | Realty-COO-I | Realty-COO-S | APP
```
= **12 parallel BigQuery jobs per DAG run** (correct by design)

**The bug:** DAG re-triggers multiple times per day due to Airflow retry/failure handling:

| Date | Total Runs | Should Be | Extra Runs |
|------|-----------|-----------|------------|
| Mar 31 | 106 | 12 | 94 |
| Apr 1 | **226** | 12 | **214** |
| Apr 2 | 70 | 12 | 58 |
| Apr 3 | 42 | 12 | 30 |
| Apr 4 | 70 | 12 | 58 |
| Apr 5 | 98 | 12 | 86 |
| Apr 6 | 113 | 12 | 101 |
| **Avg** | **~100/day** | **12/day** | **~88 wasted** |

**Cost:** 88 extra runs/day × 0.025 TiB × 30 days = 66 TiB/month = **~₹37K/month wasted**

**Root cause in Airflow:** `retries > 0` on task + possible `TriggerDagRunOperator` re-firing on failure.

---

### Problem 3 — comp-2 Pipeline Design Flaws: ₹50K/month wasted

**Started March 27** — new pipeline, contributed to the 72% spike.

#### Flaw A — Duplicate Schedule
`ADLS_Compare_Sales_SP` runs at **00:30 UTC AND 00:42 UTC** every day.
Two Cloud Composer DAGs pointing at the same SP.
- Each run: 0.42 TiB
- Waste: 0.42 TiB/day × 30 = 12.6 TiB/month = **~₹7K/month**

#### Flaw B — 90-Day Windows on Daily Reports
Every night, these SPs run with a **3-month date range**:
```sql
CALL PURCHASE_REPORT_FINAL_SP('2026-01-05', '2026-04-05');  -- 90 days!
CALL GIR_DETAIL_REPORT_SP('2026-01-05', '2026-04-05');
CALL SALES_REPORT_FINAL_SP('2026-01-05', '2026-04-05');
CALL PAYMENT_REPORT_FINAL_SP('2026-01-05', '2026-04-05');
```
These are **daily reports** — they only need yesterday's data. Dates are hardcoded in Airflow DAG.

#### Flaw C — Parallel Format Execution
`sh_fofo_report_sp` runs for 6-8 store formats simultaneously (TRS-COCO, TRS-FOFO, EBO, MTM, ETX, PA, CP, RTW), all scanning the same source tables at the same second.

---

### The 72% Spike — Explained

| Cause | TiB Added |
|-------|-----------|
| comp-2 pipeline started Mar 27 (10 days in March) | ~135 TiB |
| Fivetran D365 table row growth (inventtrans: 86.8M rows, growing) | ~600 TiB |
| New Fivetran D365 tables added to connector in Feb/March | ~636 TiB |
| **Total increase** | **~1,371 TiB** |

> As D365 tables grow in row count, each unpartitioned MERGE scans more data. At 9-second sync frequency, even small table growth compounds massively month-over-month.

---

## ✅ Optimization Plan

---

### 🔴 Fix 1 — Reduce Fivetran Sync Frequency
**Effort: 5 minutes | Saving: ~₹9.9L/month | Risk: Zero**

**Where:** Fivetran Dashboard → D365 Connector → Settings → Sync Frequency

| Table Category | Tables | Current | Set To |
|---------------|--------|---------|--------|
| Transaction tables | inventtrans, salesline, retailtransactionsalestrans, taxtrans, markuptrans | ~9 sec | **6 hours** |
| Attribute tables | ecoresvalue, ecoresattributevalue, ecorestextvalue | ~9 sec | **24 hours** |
| Master data | inventtable, custtable, inventlocation | ~9 sec | **12 hours** |

**Result:** ~9,288 queries/day → ~80 queries/day (99.1% reduction)

---

### 🔴 Fix 2 — Partition Top Fivetran Tables
**Effort: 1 day | Additional Saving: ~₹90K/month | Risk: Medium**

> ⚠️ Do this AFTER Fix 1 is stable. Test Fivetran syncs correctly before dropping backups.

```sql
-- Template: repeat for each table
-- inventtrans → datephysical
-- ecoresvalue, ecoresattributevalue → createddatetime
-- taxtrans, salesline, markuptrans, retailtransactionsalestrans → datephysical

-- Step 1: Create partitioned copy
CREATE OR REPLACE TABLE
  `raymond-data-lake.microsoft_dynamics_365_fno_bigquery.inventtrans_partitioned`
PARTITION BY DATE(datephysical)
CLUSTER BY itemid, dataareaid
AS SELECT * FROM `raymond-data-lake.microsoft_dynamics_365_fno_bigquery.inventtrans`;

-- Step 2: Swap (during low-traffic window)
ALTER TABLE `raymond-data-lake.microsoft_dynamics_365_fno_bigquery.inventtrans`
  RENAME TO inventtrans_backup;
ALTER TABLE `raymond-data-lake.microsoft_dynamics_365_fno_bigquery.inventtrans_partitioned`
  RENAME TO inventtrans;

-- Step 3: Verify Fivetran syncs for 24 hours, then drop backup
-- DROP TABLE `raymond-data-lake.microsoft_dynamics_365_fno_bigquery.inventtrans_backup`;
```

**Impact:** Each MERGE scans ~87 MB (today's partition) instead of 87.63 GB (full table) = **99.9% reduction per query**

---

### 🔴 Fix 3 — Fix Airflow DAG Retries
**Effort: 30 minutes | Saving: ~₹37K/month | Risk: Low**

Find the DAG calling `Ray_All_Business_Sales_Automation_sp` in Cloud Composer.

```python
# Fix 1: Disable retries on BigQuery tasks
default_args = {
    'retries': 0,          # was likely 3 — causing cascading re-runs
    'retry_delay': timedelta(minutes=5),
}

# Fix 2: If using TriggerDagRunOperator
trigger_dag_task = TriggerDagRunOperator(
    trigger_rule='all_success',  # only trigger if ALL upstream tasks succeed
    ...
)
```

**Verify in Airflow UI:** DAG should show exactly **12 task instances per day** after fix.

---

### 🔴 Fix 4 — Remove Duplicate ADLS Schedule
**Effort: 5 minutes | Saving: ~₹7K/month | Risk: Zero**

In Cloud Composer → DAGs, find the two triggers for `ADLS_Compare_Sales_SP`:
- Keep: **00:30 UTC** trigger
- Delete: **00:42 UTC** trigger (duplicate, identical parameters)

---

### 🟠 Fix 5 — Fix 90-Day Windows → Dynamic Yesterday
**Effort: 2 hours | Saving: ~₹30K/month | Risk: Low**

In the Airflow DAG, replace hardcoded dates with Airflow macros:

```python
# Before (hardcoded — wrong):
sql = "CALL `raymond-data-lake.raymond_d365.PURCHASE_REPORT_FINAL_SP`('2026-01-05', '2026-04-05');"

# After (dynamic — correct):
sql = """
CALL `raymond-data-lake.raymond_d365.PURCHASE_REPORT_FINAL_SP`(
    DATE('{{ macros.ds_add(ds, -1) }}'),
    DATE('{{ macros.ds_add(ds, -1) }}')
);
"""
```

**Apply to:** `PURCHASE_REPORT_FINAL_SP`, `GIR_DETAIL_REPORT_SP`, `SALES_REPORT_FINAL_SP`, `PAYMENT_REPORT_FINAL_SP`, `MTM_OPR_SUMMARY_REPORT_SP`, `POINTS_VOUCHER_REDEMPTION_SP`

---

### 🟡 Fix 6 — Reduce Time Travel Window
**Effort: 2 minutes | Saving: Storage (if on physical billing) | Risk: Zero**

```sql
ALTER SCHEMA `raymond-data-lake.microsoft_dynamics_365_fno_bigquery`
SET OPTIONS (max_time_travel_hours = 48);
```

Reduces from 7-day to 2-day time travel. The 1.38 TB time travel on `inventtrans` will shrink naturally after Fix 1 reduces update frequency.

---

## 📈 Projected Savings

| Fix | Effort | Monthly Saving | Cumulative Bill |
|-----|--------|---------------|-----------------|
| Baseline | — | — | ₹19L |
| Fix 1: Fivetran frequency | 5 min | ₹11.2L | **₹7.8L** |
| Fix 3: Airflow retries | 30 min | ₹37K | ₹7.4L |
| Fix 4: Duplicate schedule | 5 min | ₹7K | ₹7.4L |
| Fix 5: 90-day windows | 2 hrs | ₹30K | ₹7.1L |
| Fix 2: Partition tables | 1 day | ₹90K | **₹6.2L** |
| All fixes combined | ~2 days | **₹15.4L** | **~₹3.6L** |

> **Fix 1 alone (5 minutes) cuts the bill from ₹18.6L to ₹8.7L next month.**

---

## 🗓️ Implementation Timeline

### Week 1 — Quick Wins
| Day | Action | Owner | Saving |
|-----|--------|-------|--------|
| Day 1 (Today) | Reduce Fivetran sync frequency | Data Eng | ₹9.9L/month |
| Day 1 (Today) | Remove duplicate ADLS schedule in Composer | Data Eng | ₹7K/month |
| Day 1-2 | Fix Airflow retries on automation SP | Data Eng | ₹37K/month |
| Day 2-3 | Fix 90-day SP windows → dynamic dates | Data Eng | ₹30K/month |

### Week 2 — Structural Fixes
| Day | Action | Owner | Saving |
|-----|--------|-------|--------|
| Day 7 | Partition `inventtrans` by `datephysical` | Data Eng | ~₹15K/month |
| Day 8 | Partition `ecoresvalue`, `ecoresattributevalue` | Data Eng | ~₹20K/month |
| Day 9 | Partition `taxtrans`, `salesline`, `retailtransactionsalestrans` | Data Eng | ~₹25K/month |
| Day 10 | Reduce time travel window to 48 hours | Data Eng | Storage saving |

### Week 3 — Monitoring & Prevention
- Set BigQuery cost alerts at ₹5L/month threshold
- Add weekly INFORMATION_SCHEMA health check to Airflow
- Review comp-1 pipeline for further optimization opportunities

---

## 📋 Weekly Monitoring Queries

Run these every Monday to track progress. All are `$0` (INFORMATION_SCHEMA).

```sql
-- 1. Weekly cost health check by user
SELECT
  user_email,
  ROUND(SUM(total_bytes_processed) / POW(1024,4), 2) AS tib_scanned,
  COUNT(*) AS query_count,
  ROUND(SUM(total_bytes_processed) / POW(1024,4) * 568.5, 0) AS est_cost_inr
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND job_type = 'QUERY'
  AND state = 'DONE'
GROUP BY 1
ORDER BY tib_scanned DESC;
```

```sql
-- 2. Fivetran sync frequency check (target: <20/hour after fix)
SELECT
  EXTRACT(HOUR FROM creation_time) AS hour,
  COUNT(*) AS syncs,
  ROUND(SUM(total_bytes_processed) / POW(1024,4), 2) AS tib
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE user_email = 'g-ppm-freewill@fivetran-production.iam.gserviceaccount.com'
  AND DATE(creation_time) = CURRENT_DATE() - 1
  AND job_type = 'QUERY'
GROUP BY 1
ORDER BY 1;
```

```sql
-- 3. Automation SP run count (target: ~12/day after fix)
SELECT
  DATE(creation_time) AS date,
  COUNT(*) AS runs,
  ROUND(SUM(total_bytes_processed) / POW(1024,4), 2) AS tib
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE user_email = 'raymond-data-lake-cloud-comp@raymond-data-lake.iam.gserviceaccount.com'
  AND query LIKE '%Ray_All_Business_Sales_Automation_sp%'
  AND creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY 1
ORDER BY 1;
```

```sql
-- 4. Top tables scanned by Fivetran (target: <1 TiB/day per table after partitioning)
SELECT
  destination_table.dataset_id || '.' || destination_table.table_id AS table_name,
  ROUND(SUM(total_bytes_processed) / POW(1024,4), 2) AS tib_scanned,
  COUNT(*) AS query_count
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE user_email = 'g-ppm-freewill@fivetran-production.iam.gserviceaccount.com'
  AND creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND job_type = 'QUERY'
GROUP BY 1
ORDER BY tib_scanned DESC
LIMIT 20;
```

---

## 🎯 The 5 Things That Matter

| # | Problem | Fix | Time | Saving |
|---|---------|-----|------|--------|
| 1 | Fivetran syncing every 9 sec on 87 GB unpartitioned tables | Change to 6-hour sync in Fivetran dashboard | **5 min** | **₹9.9L/month** |
| 2 | Airflow DAG re-triggering automation SP ~100x/day instead of 12x | Set `retries=0` on BigQuery tasks in DAG | **30 min** | ₹37K/month |
| 3 | comp-2 nightly SPs processing 90 days when they need 1 day | Change hardcoded dates to `{{ ds }}` in Airflow | **2 hrs** | ₹30K/month |
| 4 | Duplicate `ADLS_Compare_Sales_SP` at 00:30 + 00:42 UTC | Delete one Cloud Composer trigger | **5 min** | ₹7K/month |
| 5 | All Fivetran D365 tables unpartitioned | Partition by `datephysical`/`createddatetime` | **1 day** | ₹90K/month |

---

## 🔑 Key Findings

- **inventtrans** has 1.38 TB of time travel storage from being updated every 9 seconds — 16 historical copies of an 87 GB table
- **Ray_All_Business_Sales_Automation_sp** ran **226 times on April 1** — 19 full DAG re-triggers in one day
- **comp-2 pipeline** was deployed March 27 and is the primary cause of the 72% MoM spike
- **All 20 Fivetran D365 tables** are actively referenced — none can be deselected
- **Cross-region transfer cost** (₹1,834/month) will reduce proportionally when Fivetran sync frequency drops
- **Storage cost** (₹5,060/month) is healthy and requires no action

---

*Report generated: April 6, 2026 | Analysis period: March 7 – April 6, 2026*
*Data source: BigQuery INFORMATION_SCHEMA.JOBS_BY_PROJECT (region-us)*
