from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("goit-de-hw-03").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# 1. Load each CSV into its own DataFrame
users_df = spark.read.csv("data/input/csv/users.csv", header=True, inferSchema=True)
purchases_df = spark.read.csv("data/input/csv/purchases.csv", header=True, inferSchema=True)
products_df = spark.read.csv("data/input/csv/products.csv", header=True, inferSchema=True)

print("=== 1. Raw data ===")
for name, df in [("users", users_df), ("purchases", purchases_df), ("products", products_df)]:
    print(f"{name}: {df.count()} rows")
    df.show(5)

# 2. Drop rows with missing values
users_df = users_df.dropna()
purchases_df = purchases_df.dropna()
products_df = products_df.dropna()

print("=== 2. After dropna ===")
for name, df in [("users", users_df), ("purchases", purchases_df), ("products", products_df)]:
    print(f"{name}: {df.count()} rows")
    df.show(5)

# Purchase amount = quantity * unit price
sales_df = (
    purchases_df.join(products_df, "product_id")
    .join(users_df, "user_id")
    .withColumn("amount", F.col("quantity") * F.col("price"))
)

# 3. Total purchase amount per category
total_by_category = (
    sales_df.groupBy("category")
    .agg(F.round(F.sum("amount"), 2).alias("total_amount"))
    .orderBy(F.desc("total_amount"))
)
print("=== 3. Total purchase amount by category ===")
total_by_category.show()

# 4. Purchase amount per category, age 18-25 inclusive
young_by_category = (
    sales_df.filter(F.col("age").between(18, 25))
    .groupBy("category")
    .agg(F.round(F.sum("amount"), 2).alias("total_amount_18_25"))
    .orderBy(F.desc("total_amount_18_25"))
)
print("=== 4. Purchase amount by category, age 18-25 ===")
young_by_category.show()

# 5. Share of each category in total 18-25 spending, %
young_total = young_by_category.agg(F.sum("total_amount_18_25")).first()[0]
young_share = young_by_category.withColumn(
    "percentage", F.round(F.col("total_amount_18_25") / young_total * 100, 2)
)
print("=== 5. Category share of 18-25 spending, % ===")
young_share.show()

# 6. Top 3 categories by 18-25 spending share
print("=== 6. Top 3 categories, age 18-25 ===")
young_share.orderBy(F.desc("percentage")).limit(3).show()

spark.stop()
