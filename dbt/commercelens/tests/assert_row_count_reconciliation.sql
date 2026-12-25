-- Fails if any mart's row count doesn't match its corresponding raw source
-- count. Catches silent row loss that shape-only tests (not_null, unique,
-- relationships) can't see -- a load that silently drops rows still
-- passes every one of those.

with counts as (

    select 'orders' as entity,
           (select count(*) from {{ source('raw', 'orders_raw') }}) as raw_count,
           (select count(*) from {{ ref('fct_orders') }}) as mart_count

    union all

    select 'order_items',
           (select count(*) from {{ source('raw', 'order_items_raw') }}),
           (select count(*) from {{ ref('fct_order_items') }})

    union all

    select 'returns',
           (select count(*) from {{ source('raw', 'returns_raw') }}),
           (select count(*) from {{ ref('fct_returns') }})

)

select * from counts where raw_count != mart_count