import os, time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ----- Config -----
POSTGRES_URL   = os.getenv("POSTGRES_URL", "jdbc:postgresql://localhost:5432/demo")
POSTGRES_USER  = os.getenv("POSTGRES_USER", "demo")
POSTGRES_PASS  = os.getenv("POSTGRES_PASS", "demo")
POSTGRES_TABLE = os.getenv("POSTGRES_TABLE", "public.sales_agg_daily")
INPUT_PATH     = os.getenv("INPUT_PATH", "data/sales.csv")

# ----- Spark -----
spark = (
    SparkSession.builder
        .appName("pyspark-etl-sales")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

t0 = time.time()

# 1) Ingest
df = (
    spark.read
         .option("header", True)
         .csv(INPUT_PATH)
)

# 2) Normalize / cast + basic cleansing
df = (
    df
    .withColumn("day", F.to_date(F.col("day")))
    .withColumn("customer_id", F.col("customer_id").cast("bigint"))
    .withColumn("items",       F.col("items").cast("bigint"))
    .withColumn("price",       F.col("price").cast("double"))
    .withColumn("region",      F.col("region").cast("string"))
)

df_clean = df.where(
    F.col("day").isNotNull() &
    F.col("customer_id").isNotNull() &
    F.col("items").isNotNull() &
    F.col("price").isNotNull() &
    F.col("region").isNotNull()
)

# 3) Transform: daily metrics + top customer per day/region
agg_daily = (
    df_clean.groupBy("day", "region")
        .agg(
            F.countDistinct("customer_id").alias("orders"),
            F.sum("items").alias("items"),
            F.sum(F.col("items") * F.col("price")).alias("revenue")
        )
)

cust_daily = (
    df_clean.groupBy("day", "region", "customer_id")
        .agg(F.sum(F.col("items") * F.col("price")).alias("cust_rev"))
)

w = Window.partitionBy("day", "region").orderBy(F.col("cust_rev").desc())
top_cust = (
    cust_daily
        .withColumn("rn", F.row_number().over(w))
        .where(F.col("rn") == 1)
        .select(
            "day", "region",
            F.col("customer_id").alias("top_customer_id"),
            F.col("cust_rev").alias("top_customer_revenue")
        )
)

result = agg_daily.join(top_cust, on=["day", "region"], how="left")

# 4) Load → Postgres (JDBC)
(result.coalesce(4).write
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", POSTGRES_TABLE)
    .option("user", POSTGRES_USER)
    .option("password", POSTGRES_PASS)
    .option("driver", "org.postgresql.Driver")
    .mode("append")
    .save()
)

print(f"✅ Done. Rows written: {result.count()} in {time.time() - t0:.1f}s")
spark.stop()
