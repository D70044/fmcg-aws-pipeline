# FMCG on AWS — Hands-On Build Guide

Build the real thing from `fmcg-aws-pipeline-design.md`: land the sample FMCG files in
S3, run a Glue PySpark job that builds silver (dedupe + DQ + quarantine), then answer
the three gold questions in Athena. Same data and same expected numbers as the
mini-build, so you can prove the AWS build is correct.

**Time:** ~60–90 minutes. **Cost:** new AWS customers receive $100 in credits
at sign-up (up to $200 total). If AWS offers a **Free plan**, choose it for this
build: S3, Glue, and Athena are included in the new sign-up Free Tier, and the
Free plan does not incur charges unless you upgrade or activate a paid-only
service. Use **one Region consistently** for every step.

**Files you need** (in this folder): `data/*.csv` (6 files), `glue_fmcg_silver_job.py`,
`athena_gold_queries.sql`.

---

## Step 0 — AWS account
Sign in to the AWS Console (create an account first if you don't have one).
Choose the **Free plan** if AWS offers it. Most new customers are not asked for
a payment method, although AWS may request one for verification.

**Region:** AWS's newer sign-up flow assigns US-contact projects to
**US East (Ohio) `us-east-2`**; if that is what your account shows, stay in Ohio.
If you use the advanced sign-up flow and can choose, **US East (N. Virginia)
`us-east-1`** is also fine. The build works in either Region — what matters is
creating the bucket, Glue job, catalog database, and Athena queries in the
**same** Region. Do not switch Regions midway.

> The Free plan ends after six months or when its credits are exhausted,
> whichever comes first. That is plenty for this build and its screenshots; if
> you later want to keep the live resources beyond that period, upgrade before
> the Free plan expires.

## Step 1 — Create the lake bucket
1. Open **S3** → **Create bucket**.
2. Name: `fmcg-lake-<yourname>` (must be globally unique — add your initials/numbers).
   **Write the exact name down — the Glue job needs it.**
3. Leave defaults → **Create bucket**.
4. Open the bucket → **Create folder** four times: `landing`, `silver`, `quarantine`,
   `athena-results`.
5. Inside `landing`, create folders: `sell_in`, `sell_out`, `inventory`, `master`.

## Step 2 — Upload the sample data
Upload each CSV into its folder (open folder → **Upload** → Add files → Upload):
| File | Folder |
|---|---|
| `sell_in_erp_1124.csv` | `landing/sell_in/` |
| `sell_in_erp_1124_redelivery.csv` | `landing/sell_in/` |
| `sell_out_pos_batch1.csv` | `landing/sell_out/` |
| `sell_out_pos_resend.csv` | `landing/sell_out/` |
| `inventory_snapshot.csv` | `landing/inventory/` |
| `products.csv` | `landing/master/` |

✅ **Checkpoint:** `landing/sell_in/` holds 2 files — the original extract AND its
redelivery. That duplicate is deliberate: it's the idempotency test.

## Step 3 — Create the Glue job
1. Open **AWS Glue** → **ETL Jobs** → **Create job** → **Script editor** →
   engine **Spark**, "Start fresh" → **Create**.
2. Delete the template script and paste in all of `glue_fmcg_silver_job.py`.
3. **Job details** tab:
   - Name: `fmcg-silver-build`
   - IAM role: choose **Create new IAM role** (or an existing role with
     `AWSGlueServiceRole` + read/write on your bucket) — Glue needs to read
     `landing/` and write `silver/` + `quarantine/`.
   - Glue version **4.0**; Worker type **G.1X**; Number of workers **2** (minimum —
     this is a tiny build).
4. **Job parameters** (in Job details → Advanced properties → Job parameters):
   - `--BUCKET` = your bucket name (no `s3://`)
   - `--DB` = `fmcg`
5. **Save**.

## Step 4 — Run it
Click **Run**. Watch **Run status** → Succeeded (2–4 minutes).
Open the run's **Logs / CloudWatch** output and find the `RUN_LOG` lines.

✅ **Checkpoint — you should see exactly:**
```
RUN_LOG stage=silver_sell_in     in=14 out=5  quarantined=2 status=SUCCESS
RUN_LOG stage=silver_sell_out    in=17 out=15 quarantined=0 status=SUCCESS
RUN_LOG stage=silver_inventory   in=6  out=6  quarantined=0 status=SUCCESS
```
Why: 14 sell-in rows landed (file ×2) → 7 duplicates dropped → 2 poison rows
quarantined → **5** clean. POS: 17 landed → resend deduped → **15**.
Also check S3: `quarantine/sell_in/` now holds the 2 bad rows **with reasons**
(unknown SKU XX9; qty −50), and `silver/` holds Parquet for all three tables.

📸 **Screenshot 1:** the Glue run = Succeeded.
📸 **Screenshot 2:** the quarantine file contents — your "bad data, handled" proof.

## Step 5 — Gold in Athena
1. Open **Athena** → if asked, set the query result location to
   `s3://<your-bucket>/athena-results/`.
2. Left panel: database **`fmcg`** (the Glue job created it) — you should see
   `silver_sell_in`, `silver_sell_out`, `silver_inventory`.
3. Paste and run the three queries from `athena_gold_queries.sql`, one at a time.

✅ **Checkpoint — expected results:**
- **Gold 1 (sell-in vs sell-out):** Crunch **1850 / 182**, Glow **800 / 80**
- **Gold 2 (stock-outs):** exactly 2 rows — **R1/C1 (54)**, **R4/G2 (25)**.
  R6/C2 must NOT appear (zero stock, zero demand).
- **Gold 3 (promo uplift):** baseline **36**, promo **90**, uplift **+150.0%**

If your numbers match, your AWS build is provably equivalent to the verified
mini-build. 📸 **Screenshot 3:** the Gold 1 result. **Screenshot 4:** Gold 2.

## Step 6 — Optional level-ups (any time)
- Add a **Glue Crawler** over `landing/` and compare its inferred schema with the
  job's expectations.
- Turn the three Athena queries into **QuickSight** visuals (sell-through bars,
  stock-out table) — the dashboard layer from the design.
- Re-run the Glue job: silver must come out **identical** (idempotency, live).

## Troubleshooting
| Symptom | Fix |
|---|---|
| `AccessDenied` in Glue logs | The job's IAM role lacks S3 access to your bucket — attach `AmazonS3FullAccess` for this learning build, or scope a policy to the bucket. |
| Job reads 0 files | `--BUCKET` wrong, or CSVs uploaded to the bucket root instead of `landing/<feed>/`. |
| Athena: "Database fmcg does not exist" | The Glue job didn't finish — the job creates the database. Check Step 4 status first. |
| Gold numbers differ | Check the quarantine count first (must be 2). If sell-in out ≠ 5, a CSV landed in the wrong folder. |
| Athena type error on `sale_date` | The queries already CAST it — make sure you pasted the current file. |

## Clean-up (optional)
On the Free plan, this build should not incur charges. On a Paid plan, leaving
it in place costs only S3 storage (Glue and Athena charge per use), normally
covered at this scale by sign-up credits.
To remove everything: empty and delete the bucket, delete the Glue job and the
`fmcg` database.
