"""Convert the CSV inputs to other Spark formats and check the analysis gives the same result on each."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TABLES = ["users", "purchases", "products"]
FORMATS = ["parquet", "json", "orc"]  # ponytail: avro needs the external spark-avro package, add if required

spark = SparkSession.builder.appName("goit-de-hw-03-transform").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def load(fmt):
    if fmt == "csv":
        return [spark.read.csv(f"{t}.csv", header=True, inferSchema=True) for t in TABLES]
    return [spark.read.format(fmt).load(f"data/{fmt}/{t}") for t in TABLES]


def analyze(users, purchases, products):
    """Steps 2-5 of main.py: per-category total and 18-25 share, in %."""
    sales = (
        purchases.dropna().join(products.dropna(), "product_id")
        .join(users.dropna(), "user_id")
        .withColumn("amount", F.col("quantity") * F.col("price"))
    )
    total = sales.groupBy("category").agg(F.round(F.sum("amount"), 2).alias("total_amount"))
    young = (
        sales.filter(F.col("age").between(18, 25))
        .groupBy("category")
        .agg(F.round(F.sum("amount"), 2).alias("total_amount_18_25"))
    )
    young_total = young.agg(F.sum("total_amount_18_25")).first()[0]
    young = young.withColumn("percentage", F.round(F.col("total_amount_18_25") / young_total * 100, 2))
    return total.join(young, "category", "left").orderBy(F.desc("percentage"))


# Write each CSV table out in every target format
for t, df in zip(TABLES, load("csv")):
    for fmt in FORMATS:
        df.write.mode("overwrite").format(fmt).save(f"data/{fmt}/{t}")

baseline = analyze(*load("csv"))
print("=== csv (baseline) ===")
baseline.show()
expected = baseline.collect()

for fmt in FORMATS:
    tables = load(fmt)
    for t, df in zip(TABLES, tables):
        print(f"{fmt}/{t}: {df.count()} rows, schema: {df.dtypes}")
    result = analyze(*tables)
    print(f"=== {fmt} ===")
    result.show()
    assert result.collect() == expected, f"{fmt} result differs from CSV"
    print(f"OK: {fmt} matches CSV\n")

print("Top 3 categories, age 18-25:")
baseline.select("category", "percentage").limit(3).show()

spark.stop()
