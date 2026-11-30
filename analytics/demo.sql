SELECT node_id, coordinator, state FROM system.runtime.nodes;

SELECT count(*) AS daily_rows FROM iceberg.stock.stock_prices_daily;
SELECT count(*) AS raw_messages FROM iceberg.stock.quotes_raw;
SELECT count(*) AS valid_minute_bars FROM iceberg.stock.stock_quotes_minute;

SELECT symbol, trade_date, ma20, ma50, ma200, vs_long
FROM iceberg.analytics.mart_ma_latest
ORDER BY symbol
LIMIT 10;

SELECT sector, month, total_value, active_symbols
FROM iceberg.analytics.mart_liquidity_sector_monthly
ORDER BY month DESC, total_value DESC
LIMIT 10;

SELECT symbol, sector, sessions, volatility_252d
FROM iceberg.analytics.mart_top_volatility
ORDER BY volatility_252d DESC
LIMIT 10;

SELECT snapshot_id, committed_at, operation
FROM iceberg.stock."stock_prices_daily$snapshots"
ORDER BY committed_at DESC;
