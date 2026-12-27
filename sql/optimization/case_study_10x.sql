-- Query optimization case study, re-run at 10x volume (250,000 orders,
-- 749,213 order items, 129,156 returns, vs. the original 25,000/74,859/
-- 12,963) -- same two experiments as case_study.sql, against a freshly
-- reloaded, un-indexed warehouse at this larger scale. case_study.sql
-- itself is left untouched as the permanent record of the 25k-scale
-- result; this file is a separate, explicitly-scaled re-run.

-- First case: the refund-analysis aggregate. At 25k scale this showed NO
-- plan change after indexing, since the query touches most of both tables
-- regardless of data volume. Re-running it at 10x tests whether that
-- finding holds, or whether a larger table changes Postgres's calculus.

EXPLAIN ANALYZE
SELECT
    dc.state,
    fr.return_reason,
    COUNT(*) AS return_count,
    SUM(fr.refund_amount) AS total_refunded
FROM warehouse.fact_returns fr
JOIN warehouse.fact_order_items foi ON fr.order_item_key = foi.order_item_key
JOIN warehouse.fact_orders fo ON foi.order_key = fo.order_key
JOIN warehouse.dim_customer dc ON fo.customer_key = dc.customer_key
JOIN warehouse.dim_date dd ON fr.return_date_key = dd.date_key
WHERE dd.full_date >= CURRENT_DATE - INTERVAL '12 months'
GROUP BY dc.state, fr.return_reason
ORDER BY total_refunded DESC;

CREATE INDEX IF NOT EXISTS idx_returns_reason ON warehouse.fact_returns(return_reason);
CREATE INDEX IF NOT EXISTS idx_returns_date_key ON warehouse.fact_returns(return_date_key);
CREATE INDEX IF NOT EXISTS idx_customer_state ON warehouse.dim_customer(state);
CREATE INDEX IF NOT EXISTS idx_order_items_order_key ON warehouse.fact_order_items(order_key);
ANALYZE warehouse.fact_returns;
ANALYZE warehouse.fact_order_items;
ANALYZE warehouse.fact_orders;
ANALYZE warehouse.dim_customer;

EXPLAIN ANALYZE
SELECT
    dc.state,
    fr.return_reason,
    COUNT(*) AS return_count,
    SUM(fr.refund_amount) AS total_refunded
FROM warehouse.fact_returns fr
JOIN warehouse.fact_order_items foi ON fr.order_item_key = foi.order_item_key
JOIN warehouse.fact_orders fo ON foi.order_key = fo.order_key
JOIN warehouse.dim_customer dc ON fo.customer_key = dc.customer_key
JOIN warehouse.dim_date dd ON fr.return_date_key = dd.date_key
WHERE dd.full_date >= CURRENT_DATE - INTERVAL '12 months'
GROUP BY dc.state, fr.return_reason
ORDER BY total_refunded DESC;

-- Second case: the selective point lookup (one customer's order history).
-- At 25k scale this was the clear win (Seq Scan -> Bitmap Index Scan).
-- At 10x the table is 10x bigger but still the same ~1:5000 selectivity
-- per customer, so the seq scan cost grows roughly 10x while the indexed
-- lookup cost stays roughly flat -- the gap should widen, not narrow.

EXPLAIN ANALYZE
SELECT fo.order_id, fo.order_status, fo.total_amount, dd.full_date
FROM warehouse.fact_orders fo
JOIN warehouse.dim_date dd ON fo.order_date_key = dd.date_key
WHERE fo.customer_key = 123
ORDER BY dd.full_date DESC;

CREATE INDEX IF NOT EXISTS idx_orders_customer_key_pointlookup ON warehouse.fact_orders(customer_key);
ANALYZE warehouse.fact_orders;

EXPLAIN ANALYZE
SELECT fo.order_id, fo.order_status, fo.total_amount, dd.full_date
FROM warehouse.fact_orders fo
JOIN warehouse.dim_date dd ON fo.order_date_key = dd.date_key
WHERE fo.customer_key = 123
ORDER BY dd.full_date DESC;