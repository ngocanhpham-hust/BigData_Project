-- Singular test: tra ve cac dong gia vi pham rang buoc OHLC / gia duong (test fail neu co dong).
select symbol, trade_date, open, high, low, close, adj_close
from {{ ref('stg_stock_prices') }}
where high < low
   or high < greatest(open, close)
   or low  > least(open, close)
   or adj_close <= 0
   or volume <= 0
