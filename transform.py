"""Prepare the input data in every Spark format, run the analysis on each one and benchmark it.

Layout:
    data/input/csv/<table>.csv          original source files
    data/input/<fmt>/<table>/           input tables converted to <fmt>
    data/temp/<fmt>/sales/              intermediate joined dataset (purchases + products + users)
    data/output/<fmt>/category_share/   analysis result
    data/output/benchmark.csv           benchmark summary

Usage: python transform.py [scale] [runs]
    scale - purchases are replicated scale times (default 5000 -> 1 000 000 rows)
    runs  - benchmark repetitions per format, the median is reported (default 3)
"""
import csv
import os
import statistics
import sys
import time

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SCALE = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
RUNS = int(sys.argv[2]) if len(sys.argv) > 2 else 3
TABLES = ["users", "purchases", "products"]
FORMATS = ["csv", "json", "parquet", "orc", "avro", "xml"]
OPTIONS = {"csv": {"header": "true", "inferSchema": "true"}, "xml": {"rowTag": "row"}}
STEPS = ["write_input_s", "read_input_s", "write_temp_s", "analyze_s", "write_output_s"]

spark = (
    SparkSession.builder.appName("goit-de-hw-03-transform")
    # Avro is a built-in Spark module, but its jar is not bundled with pyspark
    .config("spark.jars.packages", f"org.apache.spark:spark-avro_2.13:{pyspark.__version__}")
    # local mode: serve the jar over loopback, the LAN address may be intercepted by VPN/proxy
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def path(kind, fmt, name):
    return f"data/{kind}/{fmt}/{name}"


def read(kind, fmt, name):
    return spark.read.format(fmt).options(**OPTIONS.get(fmt, {})).load(path(kind, fmt, name))


def write(df, kind, fmt, name):
    df.write.mode("overwrite").format(fmt).options(**OPTIONS.get(fmt, {})).save(path(kind, fmt, name))


def size_mb(p):
    return sum(
        os.path.getsize(os.path.join(d, f))
        for d, _, files in os.walk(p) for f in files if not f.startswith((".", "_"))
    ) / 2**20


def timed(fn):
    start = time.perf_counter()
    fn()
    return time.perf_counter() - start


def build_sales(users, purchases, products):
    """Steps 2 + join: drop rows with nulls, enrich purchases, amount = quantity * price."""
    return (
        purchases.dropna().join(products.dropna(), "product_id")
        .join(users.dropna(), "user_id")
        .withColumn("amount", F.col("quantity") * F.col("price"))
    )


def analyze(sales):
    """Steps 3-5 of main.py: per-category total and share of 18-25 spending, %."""
    total = sales.groupBy("category").agg(F.round(F.sum("amount"), 2).alias("total_amount"))
    young = (
        sales.filter(F.col("age").between(18, 25))
        .groupBy("category")
        .agg(F.round(F.sum("amount"), 2).alias("total_amount_18_25"))
    )
    young_total = young.agg(F.sum("total_amount_18_25")).first()[0]
    young = young.withColumn("percentage", F.round(F.col("total_amount_18_25") / young_total * 100, 2))
    return total.join(young, "category", "left").orderBy(F.desc("percentage"))


def same(a, b):
    # ponytail: tolerance because float sums over many rows depend on summation order per format
    return len(a) == len(b) and all(
        x.category == y.category and all(abs(x[k] - y[k]) < 0.01 for k in x.asDict() if k != "category")
        for x, y in zip(a, b)
    )


# Source data: original CSVs, purchases replicated SCALE times with unique purchase_id
users, purchases, products = [
    spark.read.csv(f"data/input/csv/{t}.csv", header=True, inferSchema=True) for t in TABLES
]
max_id = purchases.agg(F.max("purchase_id")).first()[0]
purchases = (
    purchases.crossJoin(spark.range(SCALE))
    .withColumn("purchase_id", F.col("purchase_id") + F.col("id") * max_id)
    .drop("id")
)
source = [df.cache() for df in (users, purchases, products)]
print(f"Source rows: " + ", ".join(f"{t}={df.count()}" for t, df in zip(TABLES, source)))
print("Codecs: " + ", ".join(
    f"{f}={spark.conf.get(f'spark.sql.{f}.compression.codec')}" for f in ("parquet", "orc", "avro")
))

expected, bench = None, []
for fmt in FORMATS:
    times = {s: [] for s in STEPS}
    for _ in range(RUNS):
        times["write_input_s"].append(timed(lambda: [write(df, "input", fmt, t) for t, df in zip(TABLES, source)]))
        tables = [read("input", fmt, t) for t in TABLES]
        # noop sink forces a full scan of every column without writing anything
        times["read_input_s"].append(timed(lambda: [df.write.format("noop").mode("overwrite").save() for df in tables]))
        times["write_temp_s"].append(timed(lambda: write(build_sales(*tables), "temp", fmt, "sales")))
        result = analyze(read("temp", fmt, "sales")).cache()
        times["analyze_s"].append(timed(result.collect))
        times["write_output_s"].append(timed(lambda: write(result.coalesce(1), "output", fmt, "category_share")))
        rows = result.collect()
        result.unpersist()

    print(f"=== {fmt} ===")
    for t, df in zip(TABLES, tables):
        print(f"  input/{fmt}/{t}: {df.dtypes}")
    result.show()
    expected = expected or rows
    assert same(rows, expected), f"{fmt} result differs from CSV"
    print(f"OK: {fmt} matches CSV\n")

    bench.append({
        "format": fmt,
        **{s: round(statistics.median(v), 3) for s, v in times.items()},
        "total_s": round(sum(statistics.median(v) for v in times.values()), 3),
        "input_mb": round(sum(size_mb(path("input", fmt, t)) for t in TABLES), 3),
        "temp_mb": round(size_mb(path("temp", fmt, "sales")), 3),
    })

print(f"=== Benchmark: scale={SCALE}, runs={RUNS}, median seconds ===")
spark.createDataFrame(bench).select(*bench[0].keys()).orderBy("total_s").show()

with open("data/output/benchmark.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=bench[0].keys())
    w.writeheader()
    w.writerows(bench)

spark.stop()
