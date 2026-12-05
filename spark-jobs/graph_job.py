"""Graph processing with GraphFrames: a correlation network of stocks.

Vertices are the most liquid symbols. An edge joins two symbols whose daily
returns have a correlation of at least CORR_THRESHOLD over a minimum number of
shared days. GraphFrames then gives connected components, PageRank (which
symbols sit at the centre of the network) and degrees. The job also reports how
much more often linked symbols share a sector than random pairs would.

Writes stock.spark_corr_graph (one row per vertex).
"""
import json
import os

from graphframes import GraphFrame
from pyspark.sql import functions as F

from lakehouse import build_spark

SIGNALS_TABLE = "iceberg.stock.spark_price_signals"
GRAPH_TABLE = "iceberg.stock.spark_corr_graph"


def top_symbols(signals, n, min_days):
    return (signals.groupBy("symbol", "sector")
            .agg(F.count("*").alias("days"), F.avg("volume").alias("avg_volume"))
            .filter(F.col("days") >= min_days).orderBy(F.desc("avg_volume")).limit(n))


def correlation_edges(signals, vertices, threshold, min_shared):
    syms = vertices.select("symbol")
    rets = (signals.join(syms, "symbol").filter(F.col("daily_return").isNotNull())
            .select("symbol", "trade_date", "daily_return"))
    a, b = rets.alias("a"), rets.alias("b")
    pairs = (a.join(b, (F.col("a.trade_date") == F.col("b.trade_date")) & (F.col("a.symbol") < F.col("b.symbol")))
             .groupBy(F.col("a.symbol").alias("src"), F.col("b.symbol").alias("dst"))
             .agg(F.corr("a.daily_return", "b.daily_return").alias("weight"), F.count("*").alias("shared_days")))
    return pairs.filter((F.col("shared_days") >= min_shared) & (F.col("weight") >= threshold))


def main():
    spark = build_spark("lakehouse-graph")
    n = int(os.getenv("GRAPH_SYMBOLS", "150"))
    threshold = float(os.getenv("CORR_THRESHOLD", "0.5"))
    try:
        signals = spark.table(SIGNALS_TABLE)
        vertices = top_symbols(signals, n, 300).persist()
        edges = correlation_edges(signals, vertices, threshold, 200).persist()
        v = vertices.select(F.col("symbol").alias("id"), "sector")
        g = GraphFrame(v, edges)

        components = g.connectedComponents(algorithm="graphx")
        ranks = g.pageRank(resetProbability=0.15, maxIter=10).vertices.select("id", "pagerank")
        degrees = g.degrees
        table = (components.join(ranks, "id").join(degrees, "id", "left")
                 .select(F.col("id").alias("symbol"), "sector", "component", "pagerank",
                         F.coalesce("degree", F.lit(0)).alias("degree")))
        table.writeTo(GRAPH_TABLE).using("iceberg").tableProperty("format-version", "2").createOrReplace()

        n_vertices, n_edges = vertices.count(), edges.count()
        sizes = (spark.table(GRAPH_TABLE).groupBy("component").count().orderBy(F.desc("count")))
        comp = [r["count"] for r in sizes.collect()]
        top = [(r["symbol"], r["sector"], round(r["pagerank"], 3), r["degree"]) for r in
               spark.table(GRAPH_TABLE).orderBy(F.desc("pagerank")).limit(5).collect()]
        sector_of = {r["id"]: r["sector"] for r in v.collect()}
        linked_same = sum(1 for r in edges.select("src", "dst").collect() if sector_of[r["src"]] == sector_of[r["dst"]])
        counts = {}
        for s in sector_of.values():
            counts[s] = counts.get(s, 0) + 1
        random_same = sum(c * (c - 1) for c in counts.values()) / (n_vertices * (n_vertices - 1))
        result = {"vertices": n_vertices, "edges": n_edges, "threshold": threshold,
                  "components": len(comp), "largest_component": comp[0] if comp else 0,
                  "isolated_vertices": sum(1 for c in comp if c == 1),
                  "top_pagerank": top,
                  "share_edges_same_sector": round(linked_same / n_edges, 4) if n_edges else None,
                  "share_random_pairs_same_sector": round(random_same, 4), "table": GRAPH_TABLE}
        print("[graph] " + json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
