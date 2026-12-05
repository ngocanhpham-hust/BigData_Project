"""Why are daily rows rejected? Reproduces the cleaning rules of spark-jobs/lakehouse.py:clean_daily.

Each row is attributed to the first rule it fails, in the order the Spark filter applies them,
and rows that pass are checked for duplicate (symbol, trade_date) keys. The valid-row count must
equal the one Spark reports (2,649,309 on the full file).

    python etl/analyze_rejects.py [data/raw/stock_prices_daily.parquet]
"""
import sys

import numpy as np
import pandas as pd

path = sys.argv[1] if len(sys.argv) > 1 else "data/raw/stock_prices_daily.parquet"
df = pd.read_parquet(path)
sym = df["symbol"].astype("string").str.strip().str.upper()
date = pd.to_datetime(df["trade_date"], errors="coerce")
num = lambda c: pd.to_numeric(df[c], errors="coerce")
O, H, L, C, AC = (num(c) for c in ["open", "high", "low", "close", "adj_close"])
vol = num("volume")
finite_positive = lambda s: s.notna() & np.isfinite(s) & (s > 0) & (s < 1e100)

reason = pd.Series("valid", index=df.index, dtype=object)


def mark(mask, label):
    reason[mask & (reason == "valid")] = label


mark(sym.isna() | (sym.str.len() == 0), "empty symbol")
mark(date.isna(), "invalid date")
mark(vol.isna() | (vol != np.floor(vol)), "volume missing or fractional")
mark(vol == 0, "volume = 0 (no trading)")
mark(vol < 0, "volume < 0")
mark(~finite_positive(AC), "adjusted close invalid")
mark(~(finite_positive(O) & finite_positive(H) & finite_positive(L) & finite_positive(C)),
     "open/high/low/close missing or not positive")
prices = pd.concat([O, H, L, C], axis=1)
mark((H < prices.max(axis=1)) | (L > prices.min(axis=1)), "high/low inconsistent with open/close")

valid = reason == "valid"
duplicates = int(pd.DataFrame({"s": sym[valid], "d": date[valid]}).duplicated().sum())
print(f"rows: {len(df):,}")
print(reason.value_counts().to_string())
print(f"duplicate (symbol, trade_date) keys among valid rows: {duplicates:,}")
print(f"valid unique rows: {int(valid.sum()) - duplicates:,}")

exchange = df["exchange"].astype("string").str.strip().str.upper()
table = pd.DataFrame({"exchange": exchange, "zero_volume": vol == 0, "valid": valid}).groupby("exchange").agg(
    rows=("valid", "size"), zero_volume=("zero_volume", "sum"), valid=("valid", "sum"))
table["zero_volume_share_pct"] = (table.zero_volume / table.rows * 100).round(1)
print(table.to_string())
print(f"symbols: {sym.nunique():,}; dates {date.min().date()} to {date.max().date()}")
