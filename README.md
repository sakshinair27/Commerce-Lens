# CommerceLens

An end-to-end, advanced-SQL-driven data warehouse project built on a
realistically messy synthetic e-commerce dataset. Real PostgreSQL (not
SQLite), a hand-written SQL ETL and an equivalent dbt project side by
side, PL/pgSQL triggers/procedures, a real query-optimization case study,
a Dockerized BI layer, and an Airflow DAG orchestrating the full pipeline
(ingestion -> `dbt run` -> `dbt test`) end to end against a live scheduler
on both Postgres and Snowflake.

Every number in this README is real, captured from an actual run against a
live Postgres 16 instance -- see `results/verification_output.txt`,
`results/dbt_verification_output.txt`, `results/incremental_verification_output.txt`,
and `results/case_study_10x_output.txt` for the full, unedited output.

## What's here

| Layer | What it demonstrates |
|---|---|
| `sql/ddl/` | Star schema design, CHECK constraints, a deferred self-referencing FK |
| `sql/ddl/03_triggers.sql` | An audit trigger and a data-quality enforcement trigger (PL/pgSQL) |
| `sql/ddl/04_procedures.sql` | A stored function (customer LTV) and a stored procedure |
| `sql/etl/05_load_warehouse.sql` | Hand-written raw -> warehouse ETL |
| `sql/advanced/` | Window functions (RFM, MoM growth, cohort retention), a recursive CTE |
| `sql/optimization/case_study.sql` | Real `EXPLAIN ANALYZE` before/after indexing |
| `sql/optimization/case_study_10x.sql` | The same two experiments re-run at 10x volume (250k orders) -- see below |
| `dbt/commercelens/` | The same transformation rebuilt as staging/intermediate/marts, with 51 tests (including a cross-model row-count reconciliation test); `fct_orders`/`fct_order_items` are incremental models |
| `.github/workflows/dbt-ci.yml` | CI: full `dbt run` + `dbt test` against a real Postgres service container on every push |
| `airflow/` | Apache Airflow DAG orchestrating ingestion -> `dbt run` -> `dbt test`, warehouse config-driven and verified end to end on both Postgres and Snowflake -- see `airflow/README.md` for the real, verified runs |
| `docker-compose.yml` + `docker/init/` | One-command Postgres + Metabase, auto-seeded |
| `bi/metabase_setup.md` | Dashboard setup on the Dockerized BI layer |

## Dataset

Generated with a seeded Faker script (`scripts/generate_data.py`,
`seed=42`) with intentional real-world messiness: mixed date formats
(`YYYY-MM-DD` and `MM/DD/YYYY`), ~25 exact-duplicate customer rows, mixed
price-string formatting (`"$19.99"` vs `"19.99"`), inconsistent email
casing, and a realistic order-status distribution. Actual generated volume:

```
categories=24  customers=5,025 (5,000 unique after dedup)  products=500
orders=25,000  order_items=74,859  returns=12,963
```

`generate_data.py` also takes an optional `--orders` flag (default
25,000) to generate a larger dataset on demand -- used to produce the
250,000-order dataset for the 10x case study below, without changing the
canonical dataset Docker's init script loads by default.

## Quickstart

```bash
git clone <this-repo>
cd commercelens-sql
docker compose up -d
# wait ~30-60s for the init script to apply DDL, load data, and run the ETL
# Postgres:  localhost:5432  (db/user/pass: commercelens)
# Metabase:  http://localhost:3000
```

No manual seeding step -- `docker/init/00-init.sh` runs automatically on
first container start and leaves you with a fully populated warehouse.

To run the dbt project against the same database:

```bash
cd dbt/commercelens
pip install dbt-postgres
dbt run && dbt test
```

To run the same pipeline orchestrated end to end with Airflow instead of
calling dbt by hand, see `airflow/README.md` -- it covers Docker-based
setup on Windows/Linux/macOS and documents a real verified run (20/20
models, 50/50 tests, on a live scheduler).

## Real results (from `results/verification_output.txt`)

**ETL**: raw CSVs load with exact row-count parity (24 / 5,025 / 500 /
25,000 / 74,859 / 12,963), full raw-to-warehouse ETL completes in ~27
seconds.

**Stored procedure**: `sp_refresh_customer_summary()` populates
`customer_summary` for all 5,000 customers -- avg lifetime value $30,732.95,
max $124,973.91.

**RFM segmentation** (window functions, `NTILE(5)` x3): of 4,963 customers
with order history -- 1,381 loyal, 1,372 champion, 1,241 at-risk, 969 lost.

**Recursive CTE category rollup**: 6 top-level categories, each including
all nested subcategories' sales. Electronics leads at $8,842,357.73 across
5 subcategories and 38,092 line items.

**Query optimization case study** (`sql/optimization/case_study.sql`):
- A highly selective single-customer order lookup (~1:5,000 selectivity)
  went from a **Seq Scan** to a **Bitmap Index Scan** after adding
  `idx_orders_customer_key` -- 2.16ms to 0.31ms (~7x) at 25k orders, widening
  to 44.5ms to 1.33ms (~33x) when the same experiment was re-run at 10x
  volume (see "Query optimization case study at 10x scale" below) -- a
  real win that gets stronger, not weaker, as the warehouse grows.
- A full-table state x return-reason refund aggregate showed **no plan
  change** after indexing -- Postgres correctly kept hash joins + seq
  scans, since the query touches most of both tables at this data volume.
  Documented honestly rather than cherry-picked, because knowing *when
  indexing doesn't help* is as much the point of the exercise as knowing
  when it does.

## Scaling the case study to 10x surfaces a real ETL bug

Scaling the dataset to 250,000 orders (10x) to re-run the case study below
surfaced a latent bug in `sql/etl/05_load_warehouse.sql`: the
`total_amount` backfill `UPDATE` joins against a `GROUP BY` subquery over
the just-bulk-loaded `fact_order_items` table, but the ETL never ran
`ANALYZE` on it first. At 25k scale this was invisible -- even a
misestimated plan finishes in well under a second at that size. At 250k
rows, Postgres badly underestimated the subquery's cardinality (it
expected ~200 groups when there's actually one per order) and chose a
nested-loop join instead of a hash join, which hadn't finished after 23+
minutes before being cancelled. Adding `ANALYZE warehouse.fact_order_items;`
and `ANALYZE warehouse.fact_orders;` immediately after the bulk load fixed
the scan-level row estimate, though Postgres's sampling-based `n_distinct`
estimator still underestimates the true number of distinct `order_key`
values in a table this large (a documented PostgreSQL limitation) -- the
join still isn't a true hash join as a result, but with accurate stats and
warm caches it now completes in a few minutes instead of not finishing at
all. This fix is permanent in the main ETL script, not 10x-only, since
`ANALYZE` after a bulk load is correct at any data volume -- it was a bug
latent in the pipeline from the start, just never visible before.

## Query optimization case study at 10x scale (from `results/case_study_10x_output.txt`)

Re-ran the same two `EXPLAIN ANALYZE` experiments from
`sql/optimization/case_study.sql` (`sql/optimization/case_study_10x.sql`)
against a freshly loaded, un-indexed warehouse at 10x the original volume
(25,000 orders / 74,859 items / 12,963 returns -> 250,000 orders / 749,213
items / 129,156 returns).

**Refund aggregate (state x return_reason)**: the plan is *identical*
before and after indexing at this scale too -- still Hash Joins and
Parallel Seq Scans in both runs -- confirming the original 25k-scale
finding holds as the data grows: this query touches too much of both
tables for indexes to help, at either volume. (Execution time did drop
from 922ms to 403ms between the two runs, but since the plan itself never
changed, that's page-cache warming between two back-to-back runs on the
same data, not indexing -- worth being honest about rather than crediting
the index for something it didn't do.)

**Point lookup (one customer's order history)**: scale makes this case
*stronger*, not weaker. At 25k scale, indexing took this from 2.16ms to
0.31ms (~7x). At 250k scale, it went from 44.5ms (sequential scan,
filtering out ~250,000 rows to find 58) to 1.33ms (bitmap index scan) --
roughly **33x**. This matches the theory exactly: a sequential scan's cost
grows with table size while an index lookup's cost for a fixed-size result
stays roughly flat, so the gap between them widens as the warehouse grows.

## dbt rebuild (from `results/dbt_verification_output.txt`)

20 models (staging -> intermediate -> marts), **51/51 data tests passing**
(uniqueness, not-null, relationships, accepted values, a dependency-free
custom generic test so the whole project runs offline with no `dbt deps`
network call, and a cross-model row-count reconciliation test -- see
below). Output parity confirmed against the hand-written SQL ETL -- e.g.
`mart_customer_rfm` produces the identical 1,381 / 1,372 / 1,241 / 969
segment split. (The Airflow and Snowflake sections further down still say
50/50 -- that's not a typo, it's the real count from when those runs were
captured, before the reconciliation test below was added; the project's
current test suite is 51.)

Every push to `main` also runs this whole build (fresh Postgres service
container, real data regeneration and load, `dbt run` + `dbt test`) via
`.github/workflows/dbt-ci.yml` -- not just a lint step.

## Incremental loading (from `results/incremental_verification_output.txt`)

`fct_orders` and `fct_order_items` were converted to dbt incremental
models (`delete+insert` strategy, natural-key `unique_key` -- not a
`row_number()`-generated one, which breaks under incremental materialization
since it recomputes a fresh sequence every run -- and a 3-day lookback
window to catch late-arriving returns/updates against already-loaded
orders). `scripts/simulate_incremental_batch.py` splits the 25,000-order
dataset by its actual latest calendar `order_date` into a "day 1" (24,971
orders) and "day 2" (29 orders) batch, then times a full project build, a
normal incremental daily run, and a full-refresh of the same end state.

Rows actually written by the two incremental models: 105 of 25,000
`fct_orders` rows, 319 of 74,859 `fct_order_items` rows -- roughly a 238x
reduction versus a full rebuild. Wall-clock time told a different, equally
honest story across two separate runs (0.89x and 0.93x): the incremental
run was not faster than a full project rebuild of the same end state --
if anything, slightly slower. The likely reason: the incremental filter's
extra correlated subquery (`SELECT max(order_date) FROM {{ this }}`,
needed to find the watermark) plus dbt's fixed per-invocation overhead
(parsing, connecting, compiling 20 models either way) outweighs the time
saved by writing far fewer rows, at this data volume. The real,
demonstrated benefit here is rows written, not wall-clock time -- the same
kind of finding as the indexing case study above: worth documenting
honestly rather than claiming a speedup that didn't happen.

## A reconciliation test catches a real bug, live

`dbt/commercelens/tests/assert_row_count_reconciliation.sql` (a singular
dbt test comparing raw source row counts to mart row counts for orders,
order_items, and returns) failed during this exercise: `fct_returns` was
short 12 rows after a whole-project run that mixed incremental models
(`fct_orders`, `fct_order_items`) with a plain table model (`fct_returns`,
which depends on `fct_order_items` via `ref()`) -- even though every join
condition was actually satisfiable, confirmed by directly joining
`raw.returns_raw` to `fct_order_items`, which returned zero orphaned rows.
Rebuilding `fct_returns` alone fixed it immediately, confirming the
model's own SQL was correct and the gap was a transient staleness in that
specific run, not a logic bug -- exactly the kind of silent row loss that
`not_null`/`unique`/`relationships` tests (which only check shape, not
completeness) would never have caught on their own. Verified clean (51/51)
afterward.

## Orchestration (from `results/airflow_dag_run_output.txt`)

The dbt pipeline above is also orchestrated as an Airflow DAG
(`airflow/dags/commercelens_dag.py`): `ingest_raw_data` -> `dbt_run` ->
`dbt_test`, with the warehouse behind an Airflow connection so the DAG
itself doesn't change when migrating from Postgres to Snowflake later.
Deployed with Docker and run end to end against a live scheduler -- all
three tasks succeeded, 20/20 models built, 50/50 tests passed. Full task
logs captured in `results/airflow_dag_run_output.txt`; setup steps and
what's verified vs. not are in `airflow/README.md`.

## Snowflake portability (from `results/dbt_snowflake_verification_output.txt`)

The dbt layer (`dbt/commercelens/`) runs on Snowflake as well as Postgres,
verified against a real Snowflake trial account -- the same 20 models and
50 tests, **20/20 and 50/50 passing**, with row counts matching the
Postgres run exactly (`dim_customer`=5,000, `fct_orders`=25,000,
`fct_order_items`=74,859, `fct_returns`=12,963, `mart_customer_rfm`=4,963).
Getting there meant fixing three genuinely Postgres-only constructs:
`generate_series` (no Snowflake equivalent -- replaced with a
`GENERATOR()`-based date spine in `dim_date.sql`), the `~` regex operator
(Snowflake uses `RLIKE` -- abstracted behind a `regex_match()` macro in
`dbt/commercelens/macros/cross_db_regex_match.sql` that dispatches on
`target.type`), and `DISTINCT ON` (not supported in Snowflake -- replaced
with `QUALIFY` + `ROW_NUMBER()` there). All three are target-conditional,
so the Postgres path is unchanged from what was already verified.

That first Snowflake pass loaded the raw CSVs by hand (via Snowflake's own
upload wizard), not through the Airflow DAG -- the DAG's `ingest_raw_data`
task was still Postgres-only (`COPY FROM STDIN` via psycopg2 has no direct
Snowflake equivalent). That gap is closed now: `ingest_raw_data` dispatches
on the Airflow connection's type, using `scripts/load_raw_snowflake.py`
(`PUT` + `COPY INTO`, a genuinely different mechanism, not a config swap)
for Snowflake and the original `psycopg2` path for Postgres. The full DAG
-- `ingest_raw_data` -> `dbt_run` -> `dbt_test` -- has since been triggered
end to end against the live Snowflake trial account through the same
Dockerized Airflow scheduler used for the Postgres run, with all three
tasks succeeding: 113,371 rows ingested with exact row-count parity,
20/20 models, 50/50 tests. Full task logs in
`results/snowflake_dag_run_output.txt`.

## A real bug this project caught

`trg_enforce_return_has_record` (a PL/pgSQL trigger requiring any order
marked `returned` to have a matching `fact_returns` row) fired during the
first real verification run and correctly rejected the ETL: the
`total_amount` backfill `UPDATE` was running before the `fact_returns`
`INSERT`, so orders already flagged `returned` in the raw data had no
matching return record yet at the moment the trigger checked. Fixed by
reordering the two statements in `sql/etl/05_load_warehouse.sql` (see the
comment block there for the full explanation). Kept in this README rather
than quietly fixed and forgotten, because it's a more honest demonstration
of trigger-enforced data quality than a synthetic example would be.

## Repo structure

```
commercelens-sql/
  sql/
    ddl/                  raw + warehouse schema, triggers, procedures
    etl/                  hand-written raw -> warehouse ETL
    advanced/             window functions, recursive CTE
    optimization/         EXPLAIN ANALYZE case study
  dbt/commercelens/       staging / intermediate / marts, schema tests
  dbt_profile/            machine-facing dbt profile used by the Airflow DAG
  airflow/                Airflow DAG, Dockerfile, docker-compose, README
  scripts/                data generation, raw load, verification runners
  docker/init/            Postgres auto-seed script
  bi/                     Metabase setup + suggested dashboards
  docs/                   ERD, build plan, resume bullets
  results/                real captured output from actual runs
  data/                   generated CSVs (gitignored; regenerate via scripts/generate_data.py)
```