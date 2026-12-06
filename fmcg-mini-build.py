#!/usr/bin/env python3
"""
FMCG pipeline mini-build — a pure-stdlib simulation of the AWS design in
fmcg-aws-pipeline-design.md (S3/Iceberg bronze -> Glue silver -> gold marts).

Simulates the messy reality the design is built for:
  * a distributor order file delivered TWICE (idempotent silver: stored once)
  * a poison order line (unknown SKU) and a negative-qty line -> quarantined
  * a POS batch re-sent after a store outage (receipts deduped)
  * DQ gates on keys, quantities and referential integrity

Produces the three headline gold outputs:
  1. sell-in vs sell-out by brand
  2. stock-out alerts (stock = 0 while demand > 0)
  3. promo uplift (promo-period daily sell-out vs baseline)

Run:  python3 fmcg-mini-build.py
"""
from collections import defaultdict

# ---------------------------------------------------------------- master data
PRODUCTS = {  # sku -> (brand, name)
    "G1": ("Glow", "Shampoo 250ml"),
    "G2": ("Glow", "Soap 100g"),
    "G3": ("Glow", "Toothpaste 150g"),
    "C1": ("Crunch", "Chips 90g"),
    "C2": ("Crunch", "Cookies 200g"),
    "C3": ("Crunch", "Juice 1L"),
}
DISTRIBUTORS = {"D1": "North", "D2": "South", "D3": "West"}
RETAILER_DIST = {  # retailer -> distributor
    "R1": "D1", "R2": "D1", "R3": "D1",
    "R4": "D2", "R5": "D2",
    "R6": "D3", "R7": "D3", "R8": "D3",
}

# ------------------------------------------------------------------- bronze
# Append-only landing: rows exactly as received, with lineage. Nothing is
# ever updated or deleted here — duplicates and poison rows land too.
bronze_sell_in, bronze_sell_out, bronze_inv = [], [], []

def land(target, source, rows):
    for r in rows:
        target.append({**r, "_source": source})

# --- sell-in: ERP nightly extract (order lines) delivered once ...
erp_batch = [
    {"order_id": "O100", "line": 1, "dist": "D1", "sku": "G1", "qty": 500, "date": "2026-11-24"},
    {"order_id": "O100", "line": 2, "dist": "D1", "sku": "C1", "qty": 800, "date": "2026-11-24"},
    {"order_id": "O101", "line": 1, "dist": "D2", "sku": "G2", "qty": 300, "date": "2026-11-24"},
    {"order_id": "O102", "line": 1, "dist": "D3", "sku": "C2", "qty": 450, "date": "2026-11-25"},
    {"order_id": "O103", "line": 1, "dist": "D1", "sku": "XX9", "qty": 100, "date": "2026-11-25"},  # poison: unknown SKU
    {"order_id": "O104", "line": 1, "dist": "D2", "sku": "G3", "qty": -50, "date": "2026-11-25"},  # poison: negative qty
    {"order_id": "O105", "line": 1, "dist": "D3", "sku": "C3", "qty": 600, "date": "2026-11-26"},
]
land(bronze_sell_in, "erp_extract_1124", erp_batch)
# --- ... and the SAME file re-delivered by the ERP job an hour later
land(bronze_sell_in, "erp_extract_1124_redelivery", erp_batch)

# --- sell-out: POS receipts. Baseline week, then promo week (PROMO1: C1 at D1 stores).
def receipt(store, rid, lines, day):
    return [{"store": store, "receipt": rid, "line": i + 1, "sku": s, "qty": q, "date": day}
            for i, (s, q) in enumerate(lines)]

pos_baseline = (
    receipt("R1", "P001", [("C1", 20), ("G1", 10)], "2026-11-17") +
    receipt("R2", "P002", [("C1", 16), ("G2", 8)], "2026-11-18") +
    receipt("R4", "P003", [("G2", 25), ("C2", 12)], "2026-11-18") +
    receipt("R6", "P004", [("C3", 30), ("C1", 9)], "2026-11-19")
)
pos_promo = (
    receipt("R1", "P101", [("C1", 34), ("G1", 12)], "2026-11-25") +
    receipt("R2", "P102", [("C1", 30)], "2026-11-26") +
    receipt("R3", "P103", [("C1", 26), ("G3", 7)], "2026-11-26") +
    receipt("R5", "P104", [("G2", 18), ("C1", 5)], "2026-11-27")
)
land(bronze_sell_out, "pos_stream", pos_baseline + pos_promo)
# --- store R1's terminal re-sends its promo-day batch after an outage
land(bronze_sell_out, "pos_stream_resend", receipt("R1", "P101", [("C1", 34), ("G1", 12)], "2026-11-25"))

# --- inventory snapshot (retailer x sku on hand, end of day 2026-11-27)
land(bronze_inv, "wms_snapshot", [
    {"store": "R1", "sku": "C1", "on_hand": 0},    # stocked out, demand exists
    {"store": "R1", "sku": "G1", "on_hand": 40},
    {"store": "R2", "sku": "C1", "on_hand": 15},
    {"store": "R4", "sku": "G2", "on_hand": 0},    # stocked out, demand exists
    {"store": "R6", "sku": "C3", "on_hand": 55},
    {"store": "R6", "sku": "C2", "on_hand": 0},    # zero stock but also zero demand -> NOT an alert
])

# ------------------------------------------------------------------- silver
run_log, quarantine = [], []

def log(stage, rows_in, rows_out, quarantined, status):
    run_log.append({"stage": stage, "in": rows_in, "out": rows_out,
                    "quarantined": quarantined, "status": status})

def dedupe(rows, key):
    """Keep the LAST copy of each business key (latest delivery wins)."""
    seen = {}
    for r in rows:
        seen[key(r)] = r
    return list(seen.values()), len(rows) - len(seen)

def build_silver_sell_in():
    deduped, dups = dedupe(bronze_sell_in, lambda r: (r["order_id"], r["line"]))
    clean, bad = [], 0
    for r in deduped:
        if r["sku"] not in PRODUCTS:
            quarantine.append({**r, "reason": f"unknown SKU {r['sku']} (FK to product master)"}); bad += 1
        elif r["qty"] <= 0:
            quarantine.append({**r, "reason": f"qty {r['qty']} <= 0"}); bad += 1
        else:
            clean.append(r)
    log("silver_sell_in", len(bronze_sell_in), len(clean), bad, "SUCCESS")
    return clean, dups

def build_silver_sell_out():
    deduped, dups = dedupe(bronze_sell_out, lambda r: (r["store"], r["receipt"], r["line"]))
    clean = [r for r in deduped if r["sku"] in PRODUCTS and r["qty"] > 0]
    log("silver_sell_out", len(bronze_sell_out), len(clean), len(deduped) - len(clean), "SUCCESS")
    return clean, dups

silver_in, in_dups = build_silver_sell_in()
silver_out, out_dups = build_silver_sell_out()
silver_inv, _ = dedupe(bronze_inv, lambda r: (r["store"], r["sku"]))
log("silver_inventory", len(bronze_inv), len(silver_inv), 0, "SUCCESS")

# --------------------------------------------------------------------- gold
def brand_of(sku):
    return PRODUCTS[sku][0]

sell_in_by_brand = defaultdict(int)
for r in silver_in:
    sell_in_by_brand[brand_of(r["sku"])] += r["qty"]
sell_out_by_brand = defaultdict(int)
for r in silver_out:
    sell_out_by_brand[brand_of(r["sku"])] += r["qty"]

demand = defaultdict(int)  # units sold per store x sku in the window
for r in silver_out:
    demand[(r["store"], r["sku"])] += r["qty"]
stockouts = [(s, sku, demand[(s, sku)]) for s, sku, on_hand in
             ((r["store"], r["sku"], r["on_hand"]) for r in silver_inv)
             if on_hand == 0 and demand[(s, sku)] > 0]

# Promo uplift: C1 sell-out at D1 retailers — promo week (24–27 Nov, 4 days)
# vs baseline week (17–19 Nov sampled as 4 selling days for comparability).
d1_stores = {s for s, d in RETAILER_DIST.items() if d == "D1"}
def c1_units(rows, lo, hi):
    return sum(r["qty"] for r in rows
               if r["sku"] == "C1" and r["store"] in d1_stores and lo <= r["date"] <= hi)
base_units = c1_units(silver_out, "2026-11-17", "2026-11-20")
promo_units = c1_units(silver_out, "2026-11-24", "2026-11-27")
uplift_pct = round((promo_units - base_units) / base_units * 100, 1) if base_units else 0.0
log("gold_marts", len(silver_in) + len(silver_out), 3, 0, "SUCCESS")

# ------------------------------------------------------------------- report
print("=" * 68)
print("FMCG PIPELINE MINI-BUILD — run log")
print("=" * 68)
for e in run_log:
    print(f"  {e['stage']:<18} in={e['in']:>3}  out={e['out']:>3}  "
          f"quarantined={e['quarantined']}  {e['status']}")
print(f"\nDuplicates dropped in silver: sell-in {in_dups} (file redelivery), "
      f"sell-out {out_dups} (POS resend)")
print("\nQuarantine:")
for q in quarantine:
    print(f"  order {q['order_id']} sku {q['sku']}: {q['reason']}")

print("\nGOLD 1 — Sell-in vs sell-out by brand (units)")
for b in sorted(set(sell_in_by_brand) | set(sell_out_by_brand)):
    print(f"  {b:<8} sell-in={sell_in_by_brand[b]:>5}  sell-out={sell_out_by_brand[b]:>5}  "
          f"gap={sell_in_by_brand[b] - sell_out_by_brand[b]:>5}")

print("\nGOLD 2 — Stock-out alerts (on hand = 0, demand > 0)")
for s, sku, d in sorted(stockouts):
    print(f"  {s}  {sku} {PRODUCTS[sku][1]:<16} demand in window = {d} units")

print("\nGOLD 3 — Promo uplift (PROMO1: Crunch C1 at North/D1 retailers)")
print(f"  Baseline units = {base_units}   Promo units = {promo_units}   Uplift = {uplift_pct}%")

# --------------------------------------------------------------- self-checks
print("\nSELF-CHECKS")
checks = []
checks.append(("silver sell-in has no duplicate order lines",
               len({(r['order_id'], r['line']) for r in silver_in}) == len(silver_in)))
checks.append(("silver sell-out has no duplicate receipt lines",
               len({(r['store'], r['receipt'], r['line']) for r in silver_out}) == len(silver_out)))
checks.append(("gold sell-in total reconciles to silver",
               sum(sell_in_by_brand.values()) == sum(r['qty'] for r in silver_in)))
checks.append(("gold sell-out total reconciles to silver",
               sum(sell_out_by_brand.values()) == sum(r['qty'] for r in silver_out)))
checks.append(("every quarantined row has a reason",
               len(quarantine) == 2 and all(q.get('reason') for q in quarantine)))
checks.append(("redelivered ERP file stored exactly once (5 valid lines)",
               len(silver_in) == 5))
checks.append(("re-sent POS batch stored exactly once",
               sum(1 for r in silver_out if r['receipt'] == 'P101') == 2))
checks.append(("every stock-out alert has zero stock and real demand",
               all(d > 0 for _, _, d in stockouts) and len(stockouts) == 2))
checks.append(("zero-stock SKU with zero demand is NOT alerted (R6/C2)",
               all(not (s == 'R6' and sku == 'C2') for s, sku, _ in stockouts)))
ok = True
for name, passed in checks:
    print(f"  [{'PASS' if passed else 'FAIL'}] {name}")
    ok = ok and passed
print("\nALL CHECKS PASSED" if ok else "\nSOME CHECKS FAILED")
raise SystemExit(0 if ok else 1)
