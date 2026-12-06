# FMCG Pipeline on AWS — Sell-In vs Sell-Out

A personal data engineering project: an FMCG company knows what it *ships* (sell-in, from ERP) but not what *sells* (sell-out, from distributor and retail POS). This pipeline joins the two on AWS so the business can answer stock-out, sell-through, and promotion questions.

**Built and run for real** on AWS (Free Tier, US East — Ohio) on 2026-12-06 with simulated sample data. This is a personal portfolio project, not employer production work.

## Architecture

```
SAP ERP files ──────┐
Distributor files ──┼──> S3 landing ──> Glue PySpark (silver) ──> Athena (gold)
Retail POS files ───┘        │                │
                             └── quarantine (bad rows + reason)
```

- **Landing / bronze:** S3 bucket `fmcg-lake-*` with `landing/`, `silver/`, `quarantine/`, `athena-results/` prefixes; source CSVs land under `landing/sell_in`, `landing/sell_out`, `landing/inventory`, `landing/master`
- **Silver:** one AWS Glue 4.0 PySpark job (`fmcg-silver-build`, G.1X × 2 workers) that dedupes on business keys, validates rows against the product master, writes bad rows to quarantine with a reason, and writes clean Parquet tables registered in the Glue Data Catalog (database `fmcg`)
- **Gold:** Amazon Athena queries over the silver tables — sell-in vs sell-out by brand, stock-out alerts, and promotion uplift

## Design decisions

- Landing is append-only; the same file delivered twice must not double-count (idempotent loads)
- Dedupe on business keys: sell-in `(order_id, line)`, sell-out `(store, receipt, line)`, inventory `(store, sku)`
- DQ gate before silver: unknown SKU or non-positive quantity goes to **quarantine with a reason**, never silently dropped
- Gold numbers must reconcile exactly back to silver

## Verified run (2026-12-06)

Glue job run: **Succeeded in 1m 14s**. Athena gold results, screenshot-verified:

| Check | Result |
|---|---|
| Sell-in by brand | Crunch **1850**, Glow **800** |
| Sell-out by brand | Crunch **182**, Glow **80** |
| Stock-out alerts | **R1 / C1** (54 units demand), **R4 / G2** (25 units) — zero-stock zero-demand stores correctly not alerted |
| Promo uplift (C1, North retailers) | baseline 36 → promo 90 = **+150%** |
| Quarantine | 2 poison rows held in `quarantine/sell_in/` (unknown SKU `XX9`, quantity `-50`), each with a reason |

The sample data deliberately includes a twice-delivered ERP file (7 duplicate rows dropped), a re-sent POS batch (2 duplicates dropped), and the 2 poison rows above.

## Files

- `FMCG-AWS-BUILD-GUIDE.md` — step-by-step build guide with checkpoints
- `glue_fmcg_silver_job.py` — the Glue PySpark job (landing → silver + quarantine)
- `athena_gold_queries.sql` — the three gold queries with expected results
- `data/` — the six sample CSVs (ERP sell-in ×2 incl. redelivery, POS sell-out ×2 incl. resend, inventory snapshot, product master)
- `fmcg-aws-pipeline-design.md` — full design document (sources, gold marts, orchestration, governance)
- `fmcg-mini-build.py` — a local Python simulation of the same pipeline; all 9 self-checks pass and its numbers match the AWS run exactly

## Stack

AWS S3 · AWS Glue (PySpark) · Glue Data Catalog · Amazon Athena · Parquet · SQL
