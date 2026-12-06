# FMCG Data Pipeline on AWS — Complete Design

*Design project by Nikhil D cruz. A complete data platform design for a fast-moving
consumer goods (FMCG) company, plus a runnable local mini-build (`fmcg-mini-build.py`)
that simulates the bronze → silver → gold flow with simulated data.
This is a design-and-build portfolio project — not a production system at an employer.*

---

## 1. The business problem

An FMCG company sells thousands of SKUs (soap, snacks, beverages…) through a chain:

**Factory → Distribution Centre → Distributor → Retailer → Consumer**

The data problem: the company sees **sell-in** (what it ships to distributors) in its ERP,
but the truth about demand is **sell-out** (what retailers actually sell to consumers),
which lives in distributor systems and retailer point-of-sale (POS) feeds that arrive
late, duplicated, and in different formats. Without joining the two, the company cannot
answer its five money questions:

| # | Question | KPI |
|---|----------|-----|
| 1 | Are shelves stocked where demand exists? | **Stock-out rate / on-shelf availability** |
| 2 | Are we shipping what will actually sell? | **Sell-in vs sell-out gap** |
| 3 | Do promotions actually lift sales, or just shift them? | **Promo uplift %** |
| 4 | How much inventory is sitting in the chain? | **Days of cover by DC / distributor** |
| 5 | Did orders arrive complete and on time? | **OTIF %** |

**Goal of the platform:** one trusted, daily-refreshed (POS: hourly) view of the whole
chain, with data-quality gates so a bad feed can never silently corrupt a KPI.

---

## 2. Source systems

| Source | Data | Pattern | Volume (illustrative) |
|--------|------|---------|----------------------|
| SAP ERP | Orders (sell-in), shipments, invoices, returns | Nightly batch extract (CSV/IDoc → file) | ~2M rows/day |
| Distributor DMS (200+ distributors) | Secondary sales, distributor stock | Daily file drop per distributor (SFTP) | ~500 files/day, uneven quality |
| Retail POS (modern trade) | Sell-out transactions | Streaming, hourly micro-batches | ~10M events/day |
| Product master | SKU → brand → category hierarchy, barcodes | Slowly changing dimension (SCD2) | ~50K SKUs |
| Promotion calendar | Trade promotions, dates, mechanics, funding | Batch, weekly + ad hoc | Small, business-critical |
| Warehouse WMS | DC inventory snapshots, dispatch status | Batch, 4×/day | ~1M rows/day |

The design assumes the messy reality: distributor files arrive late and sometimes
twice; POS events are re-sent after store outages; the product master changes under
you. Every mechanism below exists because of one of those facts.

---

## 3. Architecture

```
                        ┌──────────────────── INGESTION ────────────────────┐
 SAP ERP ──nightly files──▶ S3 landing (raw drops, immutable)               │
 Distributor DMS ──SFTP───▶ AWS Transfer Family ──▶ S3 landing             │
 Retail POS ──stream──▶ Kinesis Data Streams ──▶ Firehose ──▶ S3 landing   │
 WMS / Promo ──files──────▶ S3 landing                                      │
                        └──────────────────────┬────────────────────────────┘
                                               ▼
   BRONZE  S3 + Apache Iceberg — data exactly as received, append-only,
           partitioned by source + ingest date, lineage columns on every row
                                               ▼
   SILVER  AWS Glue ETL (PySpark) — conform & cleanse:
           dedupe on business keys · standardise units/currency ·
           validate FKs against product master (SCD2) ·
           quarantine bad rows (never drop silently) · DQ gates
                                               ▼
   GOLD    Business marts (Iceberg + Redshift Serverless):
           sell-in vs sell-out · stock-out alerts · promo uplift ·
           days-of-cover · OTIF
                                               ▼
   SERVE   QuickSight dashboards (supply chain, sales leadership) ·
           Athena for analyst ad-hoc SQL

 ORCHESTRATION  Step Functions state machine per feed, triggered by
                EventBridge schedules + S3 arrival events; retries with
                backoff; failures → SNS alert + dead-letter queue
 GOVERNANCE     Glue Data Catalog · Lake Formation (column/row security,
                LF-Tags) · KMS encryption · CloudTrail audit
 MONITORING     CloudWatch metrics/alarms on job runs + a run_log table
                (same pattern as a control-table framework)
```

### Why these services

- **S3 + Iceberg** — cheap, open-format lake; Iceberg gives ACID upserts, schema
  evolution, and time travel (replay yesterday's silver exactly as it was).
- **Kinesis + Firehose** — POS needs hourly freshness, not real-time dashboards;
  Firehose buffers and lands micro-batches to S3 with no streaming code to babysit.
- **Glue ETL (PySpark)** — serverless Spark for the heavy conform joins; Glue
  bookmarks + job metrics integrate with the catalog and CloudWatch.
- **Step Functions over a monolithic scheduler** — each feed is an independent state
  machine, so a late distributor file never blocks the ERP load.
- **Redshift Serverless for gold only** — analysts get fast SQL on curated marts
  without paying to warehouse the whole lake.
- **Athena** — zero-infra ad-hoc queries straight on silver for data science.

---

## 4. Data model

**Dimensions** (silver, conformed): `dim_product` (SKU → brand → category, SCD2),
`dim_distributor`, `dim_retailer`, `dim_dc`, `dim_promotion`, `dim_date`.

**Facts**:
- `fact_sell_in` — ERP order/shipment lines (company → distributor)
- `fact_sell_out` — POS transactions (retailer → consumer), deduped on
  `(store_id, receipt_id, line_no)`
- `fact_inventory` — stock snapshots by SKU × location × timestamp
- `fact_returns` — returns and damage claims

**Gold marts**: `mart_sell_through` (sell-in vs sell-out by SKU × region × week),
`mart_stockout_alerts` (retailer × SKU where stock = 0 and trailing demand > 0),
`mart_promo_uplift` (promo vs baseline volume by promotion), `mart_days_of_cover`,
`mart_otif`.

---

## 5. The three hard problems, and how the design answers them

**1. Duplicates are guaranteed, not possible.**
Distributors re-send files; POS terminals re-send after outages; ERP extracts get
re-run. Defence in depth:
- Bronze is append-only — duplicates land, nothing is lost, everything is auditable.
- Silver dedupes on **business keys** (order line ID, POS receipt line) keeping the
  latest record by source timestamp — loads are **idempotent**: re-running any window
  produces the same silver.
- Iceberg `MERGE INTO` on the business key makes the silver write itself idempotent.

**2. Bad data must fail loudly, never silently.**
Every silver job runs DQ gates *before* writing: schema contract, not-null keys,
referential integrity to the product master, volume sanity (±3σ vs trailing 28 days),
and value rules (no negative quantities, no future dates). A failed gate **quarantines
the batch** to a quarantine prefix with the reason recorded, stops that feed's gold
refresh, and alerts. Downstream KPIs keep yesterday's trusted numbers rather than
today's corrupt ones.

**3. Late data must repair history, not corrupt it.**
A distributor file for Monday arriving Wednesday triggers a **partition-scoped
reprocess**: silver partitions for that distributor × date are rebuilt from bronze,
and gold aggregates for the affected weeks are recomputed. Because bronze is immutable
and silver builds are idempotent, replay is a routine operation, not an incident.

---

## 6. Orchestration & operations

- One Step Functions state machine per feed: *land → validate → bronze → silver → DQ
  gate → gold refresh → publish*. EventBridge triggers on schedule (ERP, WMS) or on
  S3 object-created events (distributor files, POS micro-batches).
- Every run writes a `run_log` row (feed, window, rows in/out/quarantined, status) —
  the same control-table discipline as a metadata-driven framework, so a monitoring
  dashboard (e.g. Power BI or QuickSight over the run log) shows pipeline health.
- Retries: 3 attempts, exponential backoff, per-step; poison batches go to a DLQ for
  human inspection rather than retrying forever.
- Backfills: any historical window can be re-run by parameter (feed, date range);
  idempotent silver writes make backfills safe by construction.
- SLA: gold marts published by 06:00 local for the prior day; POS mart hourly.
  CloudWatch alarms page on SLA breach, DQ failure, or volume anomaly.

## 7. Security & governance

- Lake Formation governs the catalog: analysts see silver/gold; PII columns
  (retailer contact details) are column-masked; row filters scope regional teams to
  their region. LF-Tags classify `pii`, `financial`, `public`.
- KMS encryption at rest (S3, Redshift), TLS in transit, VPC endpoints so traffic
  never leaves the AWS network. CloudTrail + catalog audit for access history.
- Product master changes are SCD2 — historical facts always join to the product
  hierarchy *as it was* on the transaction date, so last quarter's brand totals
  never restate when a SKU changes brand.

## 8. Cost design

- Storage: bronze in S3 Standard → Intelligent-Tiering after 90 days; silver/gold in
  Iceberg with partition pruning by date and region (the two filters on ~every query).
- Compute: Glue jobs right-sized per feed (the ERP job is 10× the promo job); POS
  micro-batches sized so Firehose buffers fill efficiently. Athena queries scan
  partitions, not tables — enforced by workgroup limits.
- Redshift Serverless scales to zero-ish for the gold marts' query pattern.

---

## 9. What the mini-build proves (`fmcg-mini-build.py`)

A pure-Python (stdlib-only) simulation of the same flow on simulated FMCG data —
2 brands, 6 SKUs, 3 distributors, 8 retailers, sell-in orders, POS sell-out, inventory
snapshots, one promotion — including the failure cases the design is built for:

- a **duplicated** distributor order file (idempotent silver: stored once)
- a **poison row** (order line with an unknown SKU → quarantined, batch continues)
- a **re-sent POS batch** (receipts deduped)
- DQ gates on keys, quantities, and referential integrity

It produces the three headline gold outputs — **sell-in vs sell-out by brand**,
**stock-out alerts**, and **promo uplift** — and self-checks that gold totals reconcile
exactly to silver. Run it: `python3 fmcg-mini-build.py` (prints the run log and checks).

## 10. Interview talk-track (30 seconds)

> "I designed an FMCG pipeline on AWS around one idea: the company knows what it
> *ships*, but not what *sells* — so the platform joins ERP sell-in with distributor
> and POS sell-out. S3 and Iceberg hold an append-only bronze; Glue PySpark builds
> silver with business-key dedupe, so every load is idempotent and re-runnable;
> DQ gates quarantine bad batches instead of corrupting KPIs; gold marts in Redshift
> answer sell-through, stock-outs, and promo uplift. I built a working simulation of
> the flow — duplicates, a poison row, and all — and the gold numbers reconcile to
> silver to the unit."

**Likely follow-ups:** Why Iceberg over plain Parquet? (ACID merges + time travel for
replays.) Why Firehose instead of a streaming job? (Hourly freshness doesn't justify
24×7 streaming compute.) How do you handle a distributor changing file format?
(Schema contract check at landing; the batch quarantines and alerts — the feed's gold
stays on yesterday's trusted data.) What breaks first at 10× volume? (Glue job sizing
and small-file compaction on the POS partitions — Iceberg compaction job on a schedule.)
