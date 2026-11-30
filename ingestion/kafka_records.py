"""Encode CSV or chronological daily Parquet slices as key<TAB>JSON."""

import argparse
from datetime import datetime, time, timedelta
from itertools import islice
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "etl"))
from replay_to_kafka import COLUMNS, load, to_message


def parquet_tables(path):
    import pyarrow.compute as pc
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq

    parquet = pq.ParquetFile(path)
    source = ds.dataset(path, format="parquet")
    ts_column = parquet.schema.names.index("ts")
    bounds = []
    for i in range(parquet.num_row_groups):
        stats = parquet.metadata.row_group(i).column(ts_column).statistics
        if stats is None or not stats.has_min_max:
            bounds.clear()
            break
        bounds.append((stats.min, stats.max))
    if not bounds:
        for batch in parquet.iter_batches(columns=["ts"], batch_size=16_384):
            extent = pc.min_max(batch.column(0)).as_py()
            if extent["min"] is not None:
                bounds.append((extent["min"], extent["max"]))
    if not bounds:
        return
    lower = min(pair[0] for pair in bounds)
    upper = max(pair[1] for pair in bounds)
    start = datetime.combine(lower.date(), time.min, tzinfo=lower.tzinfo)
    columns = [c for c in COLUMNS if c in source.schema.names]
    while start <= upper:
        end = start + timedelta(days=1)
        table = source.to_table(
            columns=columns,
            filter=(ds.field("ts") >= start) & (ds.field("ts") < end),
            batch_size=16_384,
            batch_readahead=2,
            fragment_readahead=1,
        )
        if table.num_rows:
            yield table
        start = end


def parquet_rows(path):
    for table in parquet_tables(path):
        ordered = table.sort_by([("ts", "ascending"), ("symbol", "ascending")])
        for batch in ordered.to_batches(max_chunksize=16_384):
            for row in batch.to_pylist():
                row.setdefault("source", "synthetic")
                yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source")
    parser.add_argument("--limit", type=int)
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")

    if Path(args.source).suffix.lower() == ".csv":
        rows = load(args.source, None, None).to_dict(orient="records")
    else:
        rows = parquet_rows(args.source)
    if args.limit is not None:
        rows = islice(rows, args.limit)
    count = 0
    for row in rows:
        key, payload = to_message(row)
        sys.stdout.buffer.write(key + b"\t" + payload + b"\n")
        count += 1
    if not count:
        parser.error("the source contains no records")
    print(f"[publish] {count} encoded records", file=sys.stderr)


if __name__ == "__main__":
    main()
