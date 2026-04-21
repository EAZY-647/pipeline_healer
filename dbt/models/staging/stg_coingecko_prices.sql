select
  id,
  coin_id,
  upper(symbol) as symbol,
  name,
  current_price,
  market_cap,
  fetched_at,
  inserted_at
from {{ source('raw', 'coingecko_prices') }}
