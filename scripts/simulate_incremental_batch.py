"""
Simulates a one-day incremental load to measure the real runtime
difference between a full-refresh dbt build and an incremental one,
instead of just asserting incremental "should" be faster.

"Day 2" is every order sharing the single most recent order_date in the
dataset -- a true one-day batch. (An earlier version of this script split
by an arbitrary 90/10 percentage of row count instead, which can span
weeks or months of calendar time and silently exceed the incremental
lookback window -- only ~4% of that "day 2" batch actually got
reprocessed. Splitting by the actual latest calendar date fixes that.)

Loads day 1 (everything before the latest date) and times a full dbt
build (all 20 models, is_incremental() is False on a first build), then
appends day 2 on top and times a normal whole-project dbt run (where
fct_orders/fct_order_items are incremental, and everything else -- dims,
fct_returns, marts -- rebuilds in full as always, since a real daily
production run executes the whole project, not just the two incremental
models), then times a true --full-refresh of the SAME whole project for a
fair, apples-to-apples comparison.

(An earlier version of this script restricted both timed runs to
--select fct_orders fct_order_items only. That's unrealistic -- a real
daily run always executes the full project -- and it silently left
fct_returns stale after day 2 added new returns, which
assert_row_count_reconciliation correctly caught as a real test failure.)

Usage: python scripts/simulate_incremental_batch.py [conn_str]
Requires the DBT_PG_* env vars already set in the shell, same as a normal
manual dbt run.
"""
import csv
import io
import os
import subprocess
import sys
import time
from datetime import datetime

import psycopg2

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")
DBT_PROJECT_DIR = os.path.join(os.path.dirname(__file__), "..", "dbt", "commercelens")
DBT_PROFILES_DIR = os.path.join(os.path.dirname(__file__), "..", "dbt_profile")

def parse_date(s):
    for fmt in ("%Y-%m-%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None

def read_csv(path):
    with open(path, newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = [row for row in reader]
    return header, rows

def run_dbt(args, env):
    cmd = ["dbt"] + args + ["--project-dir", DBT_PROJECT_DIR, "--profiles-dir", DBT_PROFILES_DIR]
    print(f"\n$ {' '.join(cmd)}")
    start = time.monotonic()
    result = subprocess.run(cmd, env=env, capture_output=True, text=True)
    elapsed = time.monotonic() - start
    print(result.stdout[-2000:])
    if result.returncode != 0:
        print(result.stderr[-2000:], file=sys.stderr)
        raise SystemExit(f"dbt {' '.join(args)} failed -- see output above")
    return elapsed

def load(cur, conn, table, header, rows, truncate):
    if truncate:
        cur.execute(f"TRUNCATE {table};")
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(header)
    w.writerows(rows)
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(header)}) FROM STDIN WITH CSV HEADER", buf)
    conn.commit()

def main():
    conn_str = sys.argv[1] if len(sys.argv) > 1 else os.environ.get(
        "DATABASE_URL", "postgresql://commercelens:commercelens@localhost:5432/commercelens"
    )

    orders_header, orders_rows = read_csv(os.path.join(DATA_DIR, "orders.csv"))
    items_header, items_rows = read_csv(os.path.join(DATA_DIR, "order_items.csv"))
    returns_header, returns_rows = read_csv(os.path.join(DATA_DIR, "returns.csv"))

    oid_idx = orders_header.index("order_id")
    odate_idx = orders_header.index("order_date")

    dated = [(parse_date(r[odate_idx]), r) for r in orders_rows]
    dated = [(d, r) for d, r in dated if d is not None]
    dated.sort(key=lambda x: x[0])

    most_recent_date = dated[-1][0]
    day1_orders = [r for d, r in dated if d != most_recent_date]
    day2_orders = [r for d, r in dated if d == most_recent_date]
    day1_ids = {r[oid_idx] for r in day1_orders}
    day2_ids = {r[oid_idx] for r in day2_orders}

    items_oid_idx = items_header.index("order_id")
    items_iid_idx = items_header.index("order_item_id")
    day1_items = [r for r in items_rows if r[items_oid_idx] in day1_ids]
    day2_items = [r for r in items_rows if r[items_oid_idx] in day2_ids]
    day1_item_ids = {r[items_iid_idx] for r in day1_items}
    day2_item_ids = {r[items_iid_idx] for r in day2_items}

    ret_iid_idx = returns_header.index("order_item_id")
    day1_returns = [r for r in returns_rows if r[ret_iid_idx] in day1_item_ids]
    day2_returns = [r for r in returns_rows if r[ret_iid_idx] in day2_item_ids]

    print(f"Most recent order_date in dataset: {most_recent_date}")
    print(f"Day 1 (everything before that date): "
          f"{len(day1_orders)} orders, {len(day1_items)} items, {len(day1_returns)} returns")
    print(f"Day 2 (new batch, that single date only): "
          f"{len(day2_orders)} orders, {len(day2_items)} items, {len(day2_returns)} returns")

    conn = psycopg2.connect(conn_str)
    cur = conn.cursor()

    print("\n=== Loading day 1 batch (truncate + load) ===")
    load(cur, conn, "raw.orders_raw", orders_header, day1_orders, truncate=True)
    load(cur, conn, "raw.order_items_raw", items_header, day1_items, truncate=True)
    load(cur, conn, "raw.returns_raw", returns_header, day1_returns, truncate=True)

    env = os.environ.copy()

    t_day1 = run_dbt(["run"], env)
    print(f"\n>>> Day 1 full build (20 models): {t_day1:.2f}s")

    print("\n=== Loading day 2 batch (append only, no truncate) ===")
    load(cur, conn, "raw.orders_raw", orders_header, day2_orders, truncate=False)
    load(cur, conn, "raw.order_items_raw", items_header, day2_items, truncate=False)
    load(cur, conn, "raw.returns_raw", returns_header, day2_returns, truncate=False)

    t_incremental = run_dbt(["run"], env)
    print(f"\n>>> Day 2 run, whole project (fct_orders/fct_order_items incremental, rest full): {t_incremental:.2f}s")

    t_full_combined = run_dbt(["run", "--full-refresh"], env)
    print(f"\n>>> Combined-data full-refresh, whole project (everything rebuilt from scratch): {t_full_combined:.2f}s")

    cur.execute("SELECT count(*) FROM dbt_dev_marts.fct_orders;")
    final_orders = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM dbt_dev_marts.fct_order_items;")
    final_items = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM dbt_dev_marts.fct_returns;")
    final_returns = cur.fetchone()[0]

    print("\n" + "=" * 60)
    print("SUMMARY")
    print("=" * 60)
    print(f"Most recent order_date: {most_recent_date}")
    print(f"Day 2 batch size: {len(day2_orders)} orders, {len(day2_items)} items, {len(day2_returns)} returns")
    print(f"Final fct_orders rows:      {final_orders}")
    print(f"Final fct_order_items rows: {final_items}")
    print(f"Final fct_returns rows:     {final_returns}")
    print(f"Day 1 full build (20 models):                                    {t_day1:.2f}s")
    print(f"Day 2 run, whole project (2 models incremental, rest full):      {t_incremental:.2f}s")
    print(f"Combined full-refresh, whole project (everything from scratch): {t_full_combined:.2f}s")
    if t_incremental > 0:
        print(f"Incremental run vs. full-refresh (whole project, same end state): {t_full_combined / t_incremental:.2f}x")

    cur.close()
    conn.close()

if __name__ == "__main__":
    main()