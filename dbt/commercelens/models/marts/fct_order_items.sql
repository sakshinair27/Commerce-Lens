{{
    config(
        materialized='incremental',
        unique_key='order_item_id',
        incremental_strategy='delete+insert'
    )
}}

-- order_item_key = order_item_id directly, same reasoning as fct_orders'
-- order_key (see that model's comment): row_number() breaks under
-- incremental materialization.
--
-- order_date is carried through here too (degenerate dimension,
-- available on int_order_items_enriched via its join to stg_orders) so
-- this model's incremental window lines up with fct_orders' -- a line
-- item is reprocessed exactly when its parent order is.

select
    oi.order_item_id as order_item_key,
    oi.order_item_id,
    fo.order_key,
    dp.product_key,
    oi.order_date,
    oi.quantity,
    oi.unit_price,
    oi.discount_pct,
    oi.line_total
from {{ ref('int_order_items_enriched') }} oi
inner join {{ ref('fct_orders') }} fo on oi.order_id = fo.order_id
inner join {{ ref('dim_product') }} dp on oi.product_id = dp.product_id

{% if is_incremental() %}
where oi.order_date >= (
    (select coalesce(max(order_date), '1900-01-01'::date) from {{ this }})
    - interval '{{ var("incremental_lookback_days", 3) }} days'
)::date
{% endif %}