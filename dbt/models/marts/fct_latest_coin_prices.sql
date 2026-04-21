with ranked as (
  select
    coin_id,
    symbol,
    name,
    current_price,
    market_cap,
    fetched_at,
    row_number() over (partition by coin_id order by fetched_at desc, id desc) as rn
  from {{ ref('stg_coingecko_prices') }}
)

select
  coin_id,
  symbol,
  name,
  current_price,
  market_cap,
  fetched_at as latest_fetched_at
from ranked
where rn = 1
