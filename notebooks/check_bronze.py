from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Check-Bronze") \
    .master("local[2]") \
    .config("spark.driver.memory", "512m") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

BRONZE_PATH = "E:/FINTECH PLATFORM/delta-lake/bronze/crypto_trades"

df = spark.read.parquet(BRONZE_PATH)

print("=" * 50)
print(f"✅ Total records in Bronze layer: {df.count()}")
print("=" * 50)

print("\n📊 Schema:")
df.printSchema()

print("\n🔍 Sample records (latest 10):")
df.orderBy("kafka_offset", ascending=False).show(10, truncate=False)

print("\n📈 Price stats:")
df.selectExpr(
    "count(*) as total_trades",
    "round(min(price), 2) as min_price",
    "round(max(price), 2) as max_price",
    "round(avg(price), 2) as avg_price",
    "round(sum(quantity), 6) as total_btc_traded"
).show()

print("\n⏰ Time range of data:")
df.selectExpr(
    "min(ingested_at) as earliest_trade",
    "max(ingested_at) as latest_trade"
).show(truncate=False)

spark.stop()