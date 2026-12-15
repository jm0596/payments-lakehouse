"""Payments Lakehouse - synthetic source data generator.

Writes multi-part source files to a Unity Catalog volume so the pipeline can
ingest them incrementally:

    /Volumes/<catalog>/<schema>/raw_data/products/    JSON  (1 file)
    /Volumes/<catalog>/<schema>/raw_data/customers/   JSON  change feed (INSERT/UPDATE/DELETE)
    /Volumes/<catalog>/<schema>/raw_data/orders/      CSV   order line items
    /Volumes/<catalog>/<schema>/raw_data/payments/    JSON  payment attempts and refunds

Story: on Thu 2026-11-12 09:00-14:00 UTC the main gateway (atlas_pay, ~70% of
traffic) fails ~60% of attempts with multi-second latency. Enterprise
customers (~8% of customers, ~half of revenue) are hit hardest, and about a
third of the affected ones downgrade to `plus` within 14 days.

Every random draw is a hash of stable ids (order_id, customer_id, ...), so the
output is identical on every run, and adding a day never changes earlier data.

Usage (from the project root, inside the project venv):
    python src/data_gen/generate.py --mode history
    python src/data_gen/generate.py --mode add-day --date 2026-11-30
"""

from __future__ import annotations

import argparse
import math
from datetime import date, datetime, timedelta, timezone

import pandas as pd
from databricks.connect import DatabricksEnv, DatabricksSession
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

# --------------------------------------------------------------------------
# Story parameters
# --------------------------------------------------------------------------
HISTORY_START = date(2026, 10, 1)
HISTORY_END = date(2026, 11, 29)  # inclusive: 60 days
HIST_START_TS = "2026-10-01 00:00:00"
HIST_END_TS = "2026-11-29 23:59:59"

RAMP_START = "2026-11-12 08:45:00"  # atlas_pay starts degrading
OUTAGE_START = "2026-11-12 09:00:00"
OUTAGE_END = "2026-11-12 14:00:00"
RECOVERY_END = "2026-11-12 14:45:00"  # back to normal

N_CUSTOMERS = 20_000
BASE_ORDERS_PER_HOUR = 220  # x hourly/weekday weights -> ~4.2K orders/day

# UTC hour-of-day weights: lunchtime and evening peaks
HOUR_W = [0.30, 0.20, 0.15, 0.12, 0.12, 0.18, 0.35, 0.60, 0.85, 1.00, 1.10, 1.25,
          1.30, 1.25, 1.10, 1.00, 0.95, 1.00, 1.10, 1.25, 1.30, 1.10, 0.80, 0.50]
# Spark dayofweek: 1=Sun .. 7=Sat
DOW_W = [0.85, 1.00, 1.02, 1.03, 1.05, 1.10, 0.95]
SPECIAL_DAYS = {"2026-11-27": 1.6, "2026-11-28": 1.3, "2026-11-29": 1.3, "2026-11-30": 1.5}

GATEWAYS = [(0.70, "atlas_pay"), (0.90, "beacon_pay"), (1.01, "cobalt_pay")]
BASE_FAIL = {"atlas_pay": 0.02, "beacon_pay": 0.025, "cobalt_pay": 0.03}
BASE_LATENCY_MS = {"atlas_pay": 320, "beacon_pay": 410, "cobalt_pay": 480}

COUNTRIES = {
    "NA": ["US", "CA"],
    "EU": ["DE", "GB", "FR", "NL", "ES", "IT"],
    "APAC": ["AU", "JP", "SG", "IN"],
    "LATAM": ["BR", "MX", "CO", "CL"],
}
CONSUMER_DOMAINS = ["gmail.com", "outlook.com", "yahoo.com", "icloud.com"]

# (product_id, name, category, list_price) - ordered by popularity
PRODUCTS = [
    ("P001", "Wireless Earbuds", "Electronics", 79.00),
    ("P002", "Stainless Water Bottle", "Sports & Outdoors", 24.00),
    ("P003", "Vitamin C Serum", "Beauty", 29.00),
    ("P004", "Ergonomic Mouse", "Office", 39.00),
    ("P005", "Nonstick Frying Pan", "Home & Kitchen", 45.00),
    ("P006", "USB-C Charging Hub", "Electronics", 59.00),
    ("P007", "Yoga Mat Pro", "Sports & Outdoors", 49.00),
    ("P008", "Gel Ink Pen 12-Pack", "Office", 14.50),
    ("P009", "Ceramic Coffee Mug Set", "Home & Kitchen", 32.00),
    ("P010", "Hydrating Face Cream", "Beauty", 34.00),
    ("P011", "Bluetooth Speaker", "Electronics", 129.00),
    ("P012", "Resistance Band Set", "Sports & Outdoors", 27.00),
    ("P013", "A4 Copy Paper Box", "Office", 42.00),
    ("P014", "Chef Knife 8in", "Home & Kitchen", 89.00),
    ("P015", "Smartwatch Series 5", "Electronics", 299.00),
    ("P016", "Trail Running Shoes", "Sports & Outdoors", 119.00),
    ("P017", "Mechanical Keyboard", "Office", 149.00),
    ("P018", "Air Fryer XL", "Home & Kitchen", 159.00),
    ("P019", "Ionic Hair Dryer", "Beauty", 89.00),
    ("P020", "Noise-Cancelling Headphones", "Electronics", 349.00),
    ("P021", "Camping Tent 4P", "Sports & Outdoors", 229.00),
    ("P022", "Standing Desk Converter", "Office", 279.00),
    ("P023", "Robot Vacuum", "Home & Kitchen", 399.00),
    ("P024", "Electric Toothbrush", "Beauty", 99.00),
    ("P025", "27in 4K Monitor", "Electronics", 429.00),
    ("P026", "Bike Helmet", "Sports & Outdoors", 89.00),
    ("P027", "Ergonomic Office Chair", "Office", 449.00),
    ("P028", "Espresso Machine", "Home & Kitchen", 599.00),
    ("P029", "Fragrance Gift Set", "Beauty", 129.00),
    ("P030", "Tablet 11in", "Electronics", 649.00),
    ("P031", "Smart Fitness Bike", "Sports & Outdoors", 1299.00),
    ("P032", "Laser Printer", "Office", 389.00),
    ("P033", "Stand Mixer", "Home & Kitchen", 479.00),
    ("P034", "Skincare Device", "Beauty", 249.00),
    ("P035", "Laptop 14in Pro", "Electronics", 1799.00),
    ("P036", "Rowing Machine", "Sports & Outdoors", 999.00),
    ("P037", "Conference Speakerphone", "Office", 699.00),
    ("P038", "Smart Refrigerator", "Home & Kitchen", 2499.00),
    ("P039", "Pro Hair Styler", "Beauty", 549.00),
    ("P040", "Mirrorless Camera", "Electronics", 2199.00),
]

DAY = 86_400


# --------------------------------------------------------------------------
# Deterministic random helpers (hash-based, independent of partitioning)
# --------------------------------------------------------------------------
def u(*cols: Column, salt: str) -> Column:
    """Uniform (0, 1) from a hash of the given columns and a salt."""
    h = F.xxhash64(*cols, F.lit(salt))
    return (F.pmod(h, F.lit(1_000_003)).cast("double") + F.lit(0.5)) / F.lit(1_000_003.0)


def normal(*cols: Column, salt: str) -> Column:
    """Standard normal via Box-Muller."""
    u1, u2 = u(*cols, salt=salt + ":n1"), u(*cols, salt=salt + ":n2")
    return F.sqrt(F.lit(-2.0) * F.log(u1)) * F.cos(F.lit(2 * math.pi) * u2)


def lognormal(median, sigma, *cols: Column, salt: str) -> Column:
    log_median = F.log(median) if isinstance(median, Column) else F.lit(math.log(median))
    sig = sigma if isinstance(sigma, Column) else F.lit(sigma)
    return F.exp(log_median + sig * normal(*cols, salt=salt))


def ts(s: str) -> Column:
    return F.to_timestamp(F.lit(s))


def add_seconds(t: Column, secs: Column) -> Column:
    return F.timestamp_seconds(F.unix_timestamp(t) + F.floor(secs).cast("long"))


def lit_array(values) -> Column:
    return F.array(*[F.lit(v) for v in values])


def pick(thresholds: list[tuple[float, str]], r: Column) -> Column:
    expr = None
    for limit, value in thresholds:
        expr = F.when(r < limit, F.lit(value)) if expr is None else expr.when(r < limit, F.lit(value))
    return expr


# --------------------------------------------------------------------------
# Customers (master attributes, no names yet)
# --------------------------------------------------------------------------
def customers_base(spark, lo: int, hi: int) -> DataFrame:
    df = spark.range(lo, hi, numPartitions=8).withColumnRenamed("id", "cidx")
    cid = F.col("customer_id")
    df = df.withColumn("customer_id", F.concat(F.lit("C"), F.lpad((F.col("cidx") + 1).cast("string"), 6, "0")))
    df = df.withColumn("base_tier", pick([(0.08, "enterprise"), (0.28, "plus"), (1.01, "standard")], u(cid, salt="tier")))
    df = df.withColumn("region", pick([(0.45, "NA"), (0.75, "EU"), (0.93, "APAC"), (1.01, "LATAM")], u(cid, salt="region")))

    arr = None
    for region, countries in COUNTRIES.items():
        cond = F.col("region") == region
        arr = F.when(cond, lit_array(countries)) if arr is None else arr.when(cond, lit_array(countries))
    df = df.withColumn("_carr", arr)
    idx = F.floor(F.size("_carr") * F.pow(u(cid, salt="country"), 2.0)).cast("int")
    df = df.withColumn("_cidx", idx)
    df = df.withColumn("country0", F.element_at("_carr", F.col("_cidx") + 1))
    # country after an address move: next country in the same region
    df = df.withColumn("country1", F.element_at("_carr", F.pmod(F.col("_cidx") + 1, F.size("_carr")) + 1))
    return df.drop("_carr", "_cidx")


def with_segment_rank(cust: DataFrame) -> DataFrame:
    # popularity rank inside each tier; cidx breaks hash ties so the rank is stable
    w = Window.partitionBy("base_tier").orderBy(u(F.col("customer_id"), salt="rank"), F.col("cidx"))
    return cust.withColumn("seg_rank", (F.row_number().over(w) - 1).cast("long"))


# --------------------------------------------------------------------------
# Orders (header level)
# --------------------------------------------------------------------------
def order_slots(spark, end_date: date) -> DataFrame:
    n_hours = ((end_date - HISTORY_START).days + 1) * 24
    start_epoch = int(datetime(HISTORY_START.year, HISTORY_START.month, HISTORY_START.day, tzinfo=timezone.utc).timestamp())
    s = spark.range(n_hours, numPartitions=8).select(
        F.timestamp_seconds(F.lit(start_epoch) + F.col("id") * 3600).alias("slot_ts"))

    d = F.to_date("slot_ts")
    hw = F.element_at(lit_array(HOUR_W), F.hour("slot_ts") + 1)
    dw = F.element_at(lit_array(DOW_W), F.dayofweek("slot_ts"))
    sp = F.coalesce(*[F.when(d == F.lit(k).cast("date"), F.lit(v)) for k, v in SPECIAL_DAYS.items()], F.lit(1.0))
    trend = F.lit(1.0) + F.lit(0.002) * F.datediff(d, F.lit(str(HISTORY_START)).cast("date"))
    noise = F.lit(0.9) + F.lit(0.2) * u(F.col("slot_ts"), salt="slot")
    n = F.greatest(F.lit(1), F.round(F.lit(BASE_ORDERS_PER_HOUR) * hw * dw * sp * trend * noise).cast("int"))

    o = s.select("slot_ts", F.explode(F.sequence(F.lit(1), n)).alias("seq"))
    order_id = F.concat(F.lit("O"), F.date_format("slot_ts", "yyMMddHH"), F.lpad(F.col("seq").cast("string"), 4, "0"))
    o = o.select(order_id.alias("order_id"), "slot_ts")
    return o.select("order_id", add_seconds(F.col("slot_ts"), u(F.col("order_id"), salt="sec") * 3600).alias("order_ts"))


def orders_raw(spark, end_date: date, cust: DataFrame, counts: dict) -> DataFrame:
    """Order headers with the customer drawn by tier and popularity (before delete handling)."""
    o = order_slots(spark, end_date)
    oid, ots = F.col("order_id"), F.col("order_ts")
    business_hours = F.dayofweek(ots).between(2, 6) & F.hour(ots).between(8, 17)
    p_ent = F.when(business_hours, 0.28).otherwise(0.09)
    r = u(oid, salt="seg")
    seg = F.when(r < p_ent, "enterprise").when(r < p_ent + 0.27, "plus").otherwise("standard")
    o = o.withColumn("seg", seg)

    n_seg = (F.when(F.col("seg") == "enterprise", counts["enterprise"])
             .when(F.col("seg") == "plus", counts["plus"]).otherwise(counts["standard"]))
    o = o.withColumn("rank", F.floor(n_seg * F.pow(u(oid, salt="cust"), 2.5)).cast("long"))
    o = o.withColumn("fb_rank", F.pmod(F.col("rank") + 1, n_seg).cast("long"))

    lk = cust.select(F.col("base_tier").alias("seg"), F.col("seg_rank").alias("rank"), F.col("customer_id").alias("raw_cust"))
    fb = cust.select(F.col("base_tier").alias("seg"), F.col("seg_rank").alias("fb_rank"), F.col("customer_id").alias("fb_cust"))
    return o.join(lk, ["seg", "rank"]).join(fb, ["seg", "fb_rank"]).drop("rank", "fb_rank")


# --------------------------------------------------------------------------
# Customer lifecycle: signup, deletes, generic updates
# --------------------------------------------------------------------------
def customer_lifecycle(cust: DataFrame, raw: DataFrame) -> DataFrame:
    hist = (raw.filter(F.col("order_ts") <= ts(HIST_END_TS))
            .groupBy(F.col("raw_cust").alias("customer_id"))
            .agg(F.min("order_ts").alias("first_order_ts"), F.max("order_ts").alias("last_order_ts")))
    c = cust.join(hist, "customer_id", "left")
    cid = F.col("customer_id")

    gap_days = F.least(F.greatest(lognormal(200.0, 1.0, cid, salt="signup_gap"), F.lit(0.25)), F.lit(1500.0))
    signup = F.when(F.col("first_order_ts").isNotNull(),
                    add_seconds(F.col("first_order_ts"), -gap_days * DAY)) \
              .otherwise(add_seconds(ts(HIST_START_TS), -(F.lit(1.0) + u(cid, salt="signup_old") * 700) * DAY))
    c = c.withColumn("signup_ts", signup)

    deletable = (F.col("base_tier") != "enterprise") & (u(cid, salt="del") < 0.006)
    del_ts = F.when(F.col("last_order_ts").isNotNull(),
                    add_seconds(F.col("last_order_ts"), (F.lit(1.0) + u(cid, salt="del_gap") * 10) * DAY)) \
              .otherwise(add_seconds(ts(HIST_START_TS), u(cid, salt="del_gap") * 55 * DAY))
    c = c.withColumn("delete_ts", F.when(deletable & (del_ts <= ts(HIST_END_TS)), del_ts))

    # one generic update (email change or address move) for ~15% of customers;
    # enterprise updates happen before 2026-10-20 so later downgrades carry them
    lo = F.unix_timestamp(F.greatest(F.col("signup_ts"), ts(HIST_START_TS))) + 3600
    hi = F.unix_timestamp(F.when(F.col("base_tier") == "enterprise", ts("2026-10-19 23:59:59")).otherwise(ts(HIST_END_TS)))
    hi = F.when(F.col("delete_ts").isNotNull(), F.least(hi, F.unix_timestamp("delete_ts") - 3600)).otherwise(hi)
    upd_epoch = lo + F.floor(u(cid, salt="upd_ts") * (hi - lo))
    has_upd = (u(cid, salt="upd") < 0.15) & (hi > lo)
    c = c.withColumn("upd_ts", F.when(has_upd, F.timestamp_seconds(upd_epoch)))
    c = c.withColumn("upd_kind", F.when(u(cid, salt="upd_kind") < 0.6, "email").otherwise("address"))
    return c


def final_orders(raw: DataFrame, life: DataFrame) -> DataFrame:
    """Swap orders placed after a customer's deletion to the next customer in the tier (add-day only)."""
    d = life.select(F.col("customer_id").alias("raw_cust"), "delete_ts")
    o = raw.join(d, "raw_cust", "left")
    deleted = F.col("delete_ts").isNotNull() & (F.col("order_ts") > F.col("delete_ts"))
    return o.select("order_id", "order_ts", "seg",
                    F.when(deleted, F.col("fb_cust")).otherwise(F.col("raw_cust")).alias("cust_key"))


# --------------------------------------------------------------------------
# Payments plan (outcome per order, no amounts yet)
# --------------------------------------------------------------------------
def payment_plan(orders: DataFrame) -> DataFrame:
    oid, ots = F.col("order_id"), F.col("order_ts")
    p = orders.withColumn("gateway", pick(GATEWAYS, u(oid, salt="gw")))
    atlas = F.col("gateway") == "atlas_pay"
    in_outage = (ots >= ts(OUTAGE_START)) & (ots < ts(OUTAGE_END))
    degraded = ((ots >= ts(RAMP_START)) & (ots < ts(OUTAGE_START))) | ((ots >= ts(OUTAGE_END)) & (ots < ts(RECOVERY_END)))
    p = p.withColumn("phase", F.when(atlas & in_outage, "outage").when(atlas & degraded, "degraded").otherwise("normal"))

    gw = F.col("gateway")
    base_fail = F.when(gw == "atlas_pay", BASE_FAIL["atlas_pay"]).when(gw == "beacon_pay", BASE_FAIL["beacon_pay"]).otherwise(BASE_FAIL["cobalt_pay"])
    phase = F.col("phase")
    p_fail = F.when(phase == "outage", 0.60).when((phase == "degraded") & (ots < ts(OUTAGE_START)), 0.15) \
              .when(phase == "degraded", 0.12).otherwise(base_fail)
    p_retry = F.when(phase == "normal", 0.5).otherwise(0.6)
    f = [u(oid, salt=f"fail{k}") < p_fail for k in (1, 2, 3)]
    r = [u(oid, salt=f"retry{k}") < p_retry for k in (1, 2)]
    n_att = F.lit(1) + (f[0] & r[0]).cast("int") + (f[0] & r[0] & f[1] & r[1]).cast("int")

    base_lat = F.when(gw == "atlas_pay", float(BASE_LATENCY_MS["atlas_pay"])) \
                .when(gw == "beacon_pay", float(BASE_LATENCY_MS["beacon_pay"])).otherwise(float(BASE_LATENCY_MS["cobalt_pay"]))
    med = F.when(phase == "outage", 4200.0).when(phase == "degraded", 1200.0).otherwise(base_lat)
    sig = F.when(phase == "outage", 0.5).otherwise(0.35)
    lat = [F.round(lognormal(med, sig, oid, salt=f"lat{k}")).cast("int") for k in (1, 2, 3)]

    think = F.when(phase == "normal", 20.0).otherwise(60.0)
    spread = F.when(phase == "normal", 100.0).otherwise(600.0)
    t0 = F.unix_timestamp(ots).cast("double")
    t1 = t0 + F.lit(2.0) + u(oid, salt="gap1") * 18
    t2 = t1 + lat[0] / 1000.0 + think + u(oid, salt="gap2") * spread
    t3 = t2 + lat[1] / 1000.0 + think + u(oid, salt="gap3") * spread

    p = p.withColumn("n_att", n_att) \
         .withColumn("fails", F.array(*f)) \
         .withColumn("lats", F.array(*lat)) \
         .withColumn("att_epochs", F.array(*[F.floor(t).cast("long") for t in (t1, t2, t3)]))
    p = p.withColumn("first_failed", F.element_at("fails", 1)) \
         .withColumn("order_failed", F.element_at("fails", F.col("n_att")))
    return p


def downgrades(life: DataFrame, plan: DataFrame) -> DataFrame:
    cid = F.col("customer_id")
    # baseline churn: ~2% of enterprise customers downgrade at a random time from 2026-10-20
    lo = F.unix_timestamp(F.greatest(F.col("signup_ts"), ts("2026-10-20 00:00:00")))
    hi = F.unix_timestamp(ts(HIST_END_TS))
    base_dg = F.when((F.col("base_tier") == "enterprise") & (u(cid, salt="dg_base") < 0.02) & (hi > lo),
                     F.timestamp_seconds(lo + F.floor(u(cid, salt="dg_base_ts") * (hi - lo))))
    c = life.withColumn("baseline_dg_ts", base_dg)

    # affected = still enterprise at outage time and saw a failed atlas_pay attempt
    aff = (plan.filter((F.col("phase") == "outage") & (F.col("seg") == "enterprise") & F.col("first_failed"))
           .groupBy(F.col("cust_key").alias("customer_id"))
           .agg(F.max(F.col("order_failed").cast("int")).alias("had_failed_order")))
    c = c.join(aff, "customer_id", "left")
    still_ent = F.col("baseline_dg_ts").isNull() | (F.col("baseline_dg_ts") >= ts(OUTAGE_START))
    c = c.withColumn("affected", F.col("had_failed_order").isNotNull() & still_ent)

    p_dg = F.when(F.col("had_failed_order") == 1, 0.45).otherwise(0.25)
    aff_dg = F.when(F.col("affected") & (u(cid, salt="dg") < p_dg),
                    add_seconds(ts(OUTAGE_END), (F.lit(1.0) + u(cid, salt="dg_ts") * 13) * DAY))
    return c.withColumn("downgrade_ts", F.when(F.col("affected"), aff_dg).otherwise(F.col("baseline_dg_ts")))


# --------------------------------------------------------------------------
# Order lines
# --------------------------------------------------------------------------
def order_lines(orders: DataFrame, cust_dg: DataFrame, products: DataFrame) -> DataFrame:
    dg = cust_dg.select(F.col("customer_id").alias("cust_key"), "downgrade_ts")
    o = orders.join(dg, "cust_key", "left")
    oid = F.col("order_id")
    downgraded = (F.col("seg") == "enterprise") & F.col("downgrade_ts").isNotNull() & (F.col("order_ts") >= F.col("downgrade_ts"))
    o = o.withColumn("tier_at", F.when(downgraded, "plus").otherwise(F.col("seg")))
    tier = F.col("tier_at")

    ent_ch = pick([(0.55, "sales_rep"), (0.90, "web"), (1.01, "mobile_app")], u(oid, salt="channel"))
    oth_ch = pick([(0.58, "web"), (1.01, "mobile_app")], u(oid, salt="channel"))
    o = o.withColumn("channel", F.when(tier == "enterprise", ent_ch).otherwise(oth_ch))

    nl = u(oid, salt="n_lines")
    n_lines = (F.when(tier == "enterprise", 1 + F.floor(5 * F.pow(nl, 1.5)))
               .when(tier == "plus", 1 + F.floor(3 * F.pow(nl, 2.0)))
               .otherwise(1 + F.floor(2.5 * F.pow(nl, 3.0)))).cast("int")
    li = o.withColumn("line_no", F.explode(F.sequence(F.lit(1), n_lines)))
    ln = F.col("line_no")

    prank = F.floor(40 * F.pow(u(oid, ln, salt="product"), 1.8)).cast("int")
    li = li.withColumn("product_id", F.concat(F.lit("P"), F.lpad((prank + 1).cast("string"), 3, "0")))
    li = li.join(products.select("product_id", "list_price"), "product_id")

    q = u(oid, ln, salt="qty")
    qty = (F.when(tier == "enterprise", 2 + F.floor(5 * F.pow(q, 1.5)))
           .when(tier == "plus", 1 + F.floor(2.5 * F.pow(q, 2.0)))
           .otherwise(1 + (q < 0.15).cast("int"))).cast("int")
    li = li.withColumn("quantity", qty)
    li = li.withColumn("unit_price", F.round(F.col("list_price") * F.when(tier == "enterprise", 0.9).otherwise(1.0), 2))
    li = li.withColumn("clean_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    return li


def corrupt_lines(li: DataFrame) -> DataFrame:
    """Inject the deliberate quality problems and shape the CSV output."""
    oid, ln = F.col("order_id"), F.col("line_no")
    bad_amount = u(oid, ln, salt="neg") < 0.003
    amount = F.when(bad_amount, F.when(u(oid, ln, salt="neg2") < 0.5, F.lit(0.0)).otherwise(-F.col("clean_amount"))) \
              .otherwise(F.col("clean_amount"))
    future = u(oid, salt="future") < 0.001
    out_ts = F.when(future, add_seconds(F.col("order_ts"), (F.lit(30.0) + u(oid, salt="future_d") * 300) * DAY)) \
              .otherwise(F.col("order_ts"))
    out = li.select(
        "order_id", "line_no",
        F.when(u(oid, salt="no_cust") < 0.005, F.lit(None).cast("string")).otherwise(F.col("cust_key")).alias("customer_id"),
        "product_id", "quantity", F.format_string("%.2f", F.col("unit_price")).alias("unit_price"),
        F.format_string("%.2f", amount).alias("amount"),
        F.lit("USD").alias("currency"), "channel",
        F.date_format(out_ts, "yyyy-MM-dd HH:mm:ss").alias("order_ts"),
        F.col("order_ts").alias("_true_ts"),
    )
    dups = out.filter(u(F.col("order_id"), salt="dup") < 0.01)  # whole order re-sent
    return out.unionByName(dups)


# --------------------------------------------------------------------------
# Payments rows
# --------------------------------------------------------------------------
def payment_rows(plan: DataFrame, totals: DataFrame) -> DataFrame:
    oid = F.col("order_id")
    a = plan.withColumn("attempt_number", F.explode(F.sequence(F.lit(1), F.col("n_att"))))
    k = F.col("attempt_number")
    failed = F.element_at("fails", k)
    fc_r = u(oid, k, salt="fail_code")
    sys_code = pick([(0.70, "GATEWAY_TIMEOUT"), (0.95, "PROCESSOR_UNAVAILABLE"), (1.01, "CARD_DECLINED")], fc_r)
    card_code = pick([(0.50, "CARD_DECLINED"), (0.80, "INSUFFICIENT_FUNDS"), (1.01, "DO_NOT_HONOR")], fc_r)
    attempts = a.select(
        F.concat(F.lit("PAY-"), F.substring(oid, 2, 20), F.lit("-"), k.cast("string")).alias("payment_id"),
        "order_id", "gateway", "attempt_number",
        F.when(failed, "failed").otherwise("succeeded").alias("status"),
        F.when(failed, F.when(F.col("phase") != "normal", sys_code).otherwise(card_code)).alias("failure_code"),
        F.element_at("lats", k).alias("latency_ms"),
        F.timestamp_seconds(F.element_at("att_epochs", k)).alias("payment_ts"),
    )

    refund = plan.filter(~F.col("order_failed") & (u(oid, salt="refund") < 0.015))
    last_epoch = F.element_at("att_epochs", F.col("n_att"))
    refunds = refund.select(
        F.concat(F.lit("PAY-"), F.substring(oid, 2, 20), F.lit("-R")).alias("payment_id"),
        "order_id", "gateway", F.col("n_att").alias("attempt_number"),
        F.lit("refunded").alias("status"), F.lit(None).cast("string").alias("failure_code"),
        F.round(lognormal(300.0, 0.35, oid, salt="refund_lat")).cast("int").alias("latency_ms"),
        F.timestamp_seconds(last_epoch + F.floor((F.lit(1.0) + u(oid, salt="refund_d") * 9) * DAY).cast("long")).alias("payment_ts"),
    )

    p = attempts.unionByName(refunds).join(totals, "order_id", "left")
    pid = F.col("payment_id")
    unknown = F.element_at(F.array(F.lit("PENDING_REVIEW"), F.lit("UNKNWN"), F.lit(None).cast("string")),
                           (F.lit(1) + F.floor(u(pid, salt="unk2") * 3)).cast("int"))
    p = p.withColumn("status", F.when(u(pid, salt="unk") < 0.003, unknown).otherwise(F.col("status")))
    return p.select("payment_id", "order_id", "gateway", "attempt_number", "status", "failure_code",
                    "latency_ms", "amount", F.lit("USD").alias("currency"), "payment_ts")


# --------------------------------------------------------------------------
# Customer change feed
# --------------------------------------------------------------------------
@F.pandas_udf(T.StringType())
def fake_name(ids: pd.Series, tiers: pd.Series) -> pd.Series:
    from faker import Faker

    fake = Faker("en_US")
    out = []
    for i, tier in zip(ids, tiers):
        fake.seed_instance(int(i) * 7919 + 17)
        out.append(fake.company() if tier == "enterprise" else fake.name())
    return pd.Series(out)


def with_identity(c: DataFrame) -> DataFrame:
    c = c.withColumn("name", fake_name(F.col("cidx"), F.col("base_tier")))
    cid = F.col("customer_id")
    slug = F.regexp_replace(F.lower("name"), "[^a-z0-9]+", "")
    local = F.regexp_replace(F.regexp_replace(F.lower("name"), "[^a-z]+", "."), "^\\.+|\\.+$", "")
    dom_i = F.floor(u(cid, salt="domain") * len(CONSUMER_DOMAINS)).cast("int")
    dom0 = F.element_at(lit_array(CONSUMER_DOMAINS), dom_i + 1)
    dom1 = F.element_at(lit_array(CONSUMER_DOMAINS), F.pmod(dom_i + 1, F.lit(len(CONSUMER_DOMAINS))) + 1)
    ent = F.col("base_tier") == "enterprise"
    c = c.withColumn("_local", local).withColumn("_slug", slug)
    c = c.withColumn("email0", F.when(ent, F.concat(F.lit("ap@"), F.col("_slug"), F.lit(".com")))
                     .otherwise(F.concat(F.col("_local"), F.lit("@"), dom0)))
    c = c.withColumn("email1", F.when(ent, F.concat(F.lit("billing@"), F.col("_slug"), F.lit(".com")))
                     .otherwise(F.concat(F.col("_local"), F.pmod(F.col("cidx"), F.lit(97)).cast("string"), F.lit("@"), dom1)))
    return c


def cdc_row(c: DataFrame, op: str, event_ts: Column, email: Column, country: Column, tier: Column) -> DataFrame:
    return c.select(
        "customer_id", "name", email.alias("email"), "region", country.alias("country"), tier.alias("tier"),
        F.lit(op).alias("operation"), event_ts.alias("event_ts"))


def customer_feed(cd: DataFrame) -> DataFrame:
    c = with_identity(cd)
    has_upd = F.col("upd_ts").isNotNull()
    is_email = F.col("upd_kind") == "email"
    upd_email = F.when(has_upd & is_email, F.col("email1")).otherwise(F.col("email0"))
    upd_country = F.when(has_upd & ~is_email, F.col("country1")).otherwise(F.col("country0"))

    inserts = cdc_row(c, "INSERT", F.col("signup_ts"), F.col("email0"), F.col("country0"), F.col("base_tier"))
    updates = cdc_row(c.filter(has_upd), "UPDATE", F.col("upd_ts"),
                      F.when(is_email, F.col("email1")).otherwise(F.col("email0")),
                      F.when(is_email, F.col("country0")).otherwise(F.col("country1")), F.col("base_tier"))
    downgrade = cdc_row(c.filter(F.col("downgrade_ts").isNotNull()), "UPDATE", F.col("downgrade_ts"),
                        upd_email, upd_country, F.lit("plus"))
    deletes = c.filter(F.col("delete_ts").isNotNull()).select(
        "customer_id", F.lit(None).cast("string").alias("name"), F.lit(None).cast("string").alias("email"),
        F.lit(None).cast("string").alias("region"), F.lit(None).cast("string").alias("country"),
        F.lit(None).cast("string").alias("tier"), F.lit("DELETE").alias("operation"), F.col("delete_ts").alias("event_ts"))
    return inserts.unionByName(updates).unionByName(downgrade).unionByName(deletes)


def add_day_customer_rows(spark, cd: DataFrame, day: date) -> DataFrame:
    """Customer changes for one extra day: a few email changes and a few brand-new customers."""
    tag = day.strftime("%Y%m%d")
    day_start = f"{day.isoformat()} 00:00:00"
    c = with_identity(cd)
    cid = F.col("customer_id")
    has_upd = F.col("upd_ts").isNotNull()
    is_email = F.col("upd_kind") == "email"
    cur_email = F.when(has_upd & is_email, F.col("email1")).otherwise(F.col("email0"))
    cur_country = F.when(has_upd & ~is_email, F.col("country1")).otherwise(F.col("country0"))
    cur_tier = F.when(F.col("downgrade_ts").isNotNull(), F.lit("plus")).otherwise(F.col("base_tier"))
    new_email = F.regexp_replace(cur_email, "@", F.concat(F.lit("."), F.lit(tag), F.lit("@")))
    event = add_seconds(ts(day_start), u(cid, salt="addday_ts:" + tag) * DAY)
    changed = c.filter(F.col("delete_ts").isNull() & (u(cid, salt="addday:" + tag) < 0.002))
    updates = cdc_row(changed, "UPDATE", event, new_email, cur_country, cur_tier)

    lo = N_CUSTOMERS + (day - HISTORY_END).days * 100
    new = with_identity(customers_base(spark, lo, lo + 5))
    inserts = cdc_row(new, "INSERT", add_seconds(ts(day_start), u(F.col("customer_id"), salt="new_ts") * DAY),
                      F.col("email0"), F.col("country0"), F.col("base_tier"))
    return updates.unionByName(inserts)


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def build(spark, end_date: date) -> dict[str, DataFrame]:
    cust = with_segment_rank(customers_base(spark, 0, N_CUSTOMERS))
    counts = {r["base_tier"]: r["count"] for r in cust.groupBy("base_tier").count().collect()}
    raw = orders_raw(spark, end_date, cust, counts)
    life = customer_lifecycle(cust, raw)
    orders = final_orders(raw, life)
    plan = payment_plan(orders)
    cust_dg = downgrades(life, plan)

    products = spark.createDataFrame(PRODUCTS, "product_id string, name string, category string, list_price double")
    lines = order_lines(orders, cust_dg, products)
    totals = lines.groupBy("order_id").agg(F.round(F.sum("clean_amount"), 2).alias("amount"))
    return {
        "products": products,
        "cust_dg": cust_dg,
        "orders": corrupt_lines(lines),
        "payments": payment_rows(plan, totals),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["history", "add-day"], required=True)
    ap.add_argument("--date", help="Day to add (YYYY-MM-DD), after 2026-11-29. Required for --mode add-day.")
    ap.add_argument("--catalog", default="payments")
    ap.add_argument("--schema", default="payments_lake")
    ap.add_argument("--volume", default="raw_data")
    ap.add_argument("--profile", default="DEFAULT")
    args = ap.parse_args()

    if args.mode == "add-day":
        if not args.date:
            ap.error("--date is required for --mode add-day")
        day = date.fromisoformat(args.date)
        if day <= HISTORY_END:
            ap.error(f"--date must be after {HISTORY_END}")
        end_date = day
    else:
        day = None
        end_date = HISTORY_END

    spark = (DatabricksSession.builder.profile(args.profile).serverless(True)
             .withEnvironment(DatabricksEnv().withDependencies("faker"))
             .getOrCreate())
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    root = f"/Volumes/{args.catalog}/{args.schema}/{args.volume}"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{args.catalog}`.`{args.schema}`")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{args.catalog}`.`{args.schema}`.`{args.volume}`")

    dfs = build(spark, end_date)
    seq = F.unix_micros(F.col("event_ts"))

    if args.mode == "history":
        in_window = lambda c: F.col(c) <= ts(HIST_END_TS)  # noqa: E731
        customers = customer_feed(dfs["cust_dg"]).filter(in_window("event_ts"))
        mode, parts = "overwrite", {"customers": 4, "orders": 12, "payments": 12}
        dfs["products"].coalesce(1).write.mode("overwrite").option("ignoreNullFields", False).json(f"{root}/products")
        print("products  -> written")
    else:
        on_day = lambda c: F.to_date(F.col(c)) == F.lit(day.isoformat()).cast("date")  # noqa: E731
        in_window = on_day
        customers = add_day_customer_rows(spark, dfs["cust_dg"], day)
        mode, parts = "append", {"customers": 1, "orders": 2, "payments": 2}

    customers = customers.withColumn("sequence_num", seq).select(
        "customer_id", "name", "email", "region", "country", "tier", "operation", "sequence_num", "event_ts")
    customers.repartition(parts["customers"]).write.mode(mode).option("ignoreNullFields", False).json(f"{root}/customers")
    print("customers -> written")

    orders = dfs["orders"].filter(in_window("_true_ts")).drop("_true_ts")
    orders.repartition(parts["orders"]).write.mode(mode).option("header", True).csv(f"{root}/orders")
    print("orders    -> written")

    payments = dfs["payments"].filter(in_window("payment_ts"))
    payments.repartition(parts["payments"]).write.mode(mode).option("ignoreNullFields", False).json(f"{root}/payments")
    print("payments  -> written")
    print(f"Done: mode={args.mode} target={root}" + (f" day={day}" if day else ""))


if __name__ == "__main__":
    main()
