{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert'
    )
}}

-- order_key = order_id directly (both already unique), not a
-- row_number()-generated surrogate: row_number() recomputes a fresh
-- sequence every run, so under incremental materialization (where a run
-- only sees NEW rows) the numbering restarts and collides with keys
-- already in the table. Using the natural key directly avoids that
-- entirely and loses nothing, since order_id was already unique.
--
-- order_date is stored directly here (alongside order_date_key, the FK
-- into dim_date) specifically so the incremental filter below doesn't
-- need to join back through dim_date just to find its own watermark.

select
    o.order_id as order_key,
    o.order_id,
    dc.customer_key,
    dd.date_key as order_date_key,
    o.order_date,
    o.order_status,
    o.payment_method,
    o.shipping_cost,
    o.total_amount
from {{ ref('int_order_totals') }} o
inner join {{ ref('dim_customer') }} dc on o.customer_id = dc.customer_id
left join {{ ref('dim_date') }} dd on o.order_date = dd.full_date

{% if is_incremental() %}
-- Reprocess a trailing lookback window, not just strictly-new rows:
-- total_amount here is an aggregate over this order's line items (see
-- int_order_totals), so a late-arriving/returned item for an
-- already-loaded order needs that order reprocessed too, not just
-- genuinely new orders -- a pure "> max(order_date)" filter would miss
-- that update entirely. Known, accepted limitation even with the
-- lookback: an update arriving MORE than incremental_lookback_days
-- after its order was first loaded still won't be picked up here.
where o.order_date >= (
    (select coalesce(max(order_date), '1900-01-01'::date) from {{ this }})
    - interval '{{ var("incremental_lookback_days", 3) }} days'
)::date
{% endif %}
