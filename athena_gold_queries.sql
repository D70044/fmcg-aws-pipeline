-- =====================================================================
-- FMCG gold queries — run in Amazon Athena against the Glue catalog
-- database `fmcg` (tables built by glue_fmcg_silver_job.py).
-- Expected results with the sample data are noted above each query and
-- match fmcg-mini-build.py exactly.
-- =====================================================================

-- GOLD 1 — Sell-in vs sell-out by brand
-- Expected: Crunch  sell_in 1850  sell_out 182
--           Glow    sell_in  800  sell_out  80
SELECT
    COALESCE(i.brand, o.brand)              AS brand,
    COALESCE(i.sell_in_units, 0)            AS sell_in_units,
    COALESCE(o.sell_out_units, 0)           AS sell_out_units,
    COALESCE(i.sell_in_units, 0)
      - COALESCE(o.sell_out_units, 0)       AS gap_units
FROM (SELECT brand, SUM(qty) AS sell_in_units
      FROM fmcg.silver_sell_in GROUP BY brand) i
FULL OUTER JOIN
     (SELECT brand, SUM(qty) AS sell_out_units
      FROM fmcg.silver_sell_out GROUP BY brand) o
  ON i.brand = o.brand
ORDER BY brand;

-- GOLD 2 — Stock-out alerts: on hand = 0 while demand in window > 0
-- Expected: R1 / C1 (54 units demand), R4 / G2 (25 units demand).
-- R6 / C2 has zero stock but zero demand and must NOT appear.
SELECT
    inv.store,
    inv.sku,
    SUM(out.qty) AS demand_units
FROM fmcg.silver_inventory inv
JOIN fmcg.silver_sell_out out
  ON out.store = inv.store AND out.sku = inv.sku
WHERE inv.on_hand = 0
GROUP BY inv.store, inv.sku
HAVING SUM(out.qty) > 0
ORDER BY inv.store, inv.sku;

-- GOLD 3 — Promo uplift: PROMO1 on Crunch C1 at North (D1) retailers.
-- Retailer -> distributor mapping for the sample data:
--   D1 (North): R1, R2, R3 | D2 (South): R4, R5 | D3 (West): R6, R7, R8
-- Expected: baseline 36 units (17–20 Nov), promo 90 units (24–27 Nov),
--           uplift = +150.0%
SELECT
    SUM(CASE WHEN CAST(sale_date AS DATE) BETWEEN DATE '2026-11-17' AND DATE '2026-11-20'
             THEN qty END) AS baseline_units,
    SUM(CASE WHEN CAST(sale_date AS DATE) BETWEEN DATE '2026-11-24' AND DATE '2026-11-27'
             THEN qty END) AS promo_units,
    ROUND(
      (SUM(CASE WHEN CAST(sale_date AS DATE) BETWEEN DATE '2026-11-24' AND DATE '2026-11-27'
                THEN qty END)
       - SUM(CASE WHEN CAST(sale_date AS DATE) BETWEEN DATE '2026-11-17' AND DATE '2026-11-20'
                THEN qty END)) * 100.0
      / SUM(CASE WHEN CAST(sale_date AS DATE) BETWEEN DATE '2026-11-17' AND DATE '2026-11-20'
                THEN qty END), 1) AS uplift_pct
FROM fmcg.silver_sell_out
WHERE sku = 'C1'
  AND store IN ('R1', 'R2', 'R3');
