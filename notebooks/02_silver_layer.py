from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_unixtime, round, when, lag,
    current_timestamp, lit
)
from pyspark.sql.window import Window

# ── 1. Spark Session ──────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("FinTech-Silver-CryptoTrades") \
    .master("local[2]") \
    .config("spark.driver.memory", "512m") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("✅ Spark session created")

# ── 2. Read Bronze Parquet ────────────────────────────────────────────────────
BRONZE_PATH = "E:/FINTECH PLATFORM/delta-lake/bronze/crypto_trades"
SILVER_PATH = "E:/FINTECH PLATFORM/delta-lake/silver/crypto_trades"

print("📂 Reading Bronze layer...")
bronze_df = spark.read.parquet(BRONZE_PATH)
print(f"✅ Bronze records loaded: {bronze_df.count()}")

# ── 3. Deduplicate on trade_id ────────────────────────────────────────────────
# trade_id is unique per Binance trade — if Kafka delivered duplicates
# this removes them. Keep the first occurrence by kafka_offset.
print("🔄 Deduplicating on trade_id...")
deduped_df = bronze_df \
    .orderBy("trade_id", "kafka_offset") \
    .dropDuplicates(["trade_id"])

duplicate_count = bronze_df.count() - deduped_df.count()
print(f"✅ Duplicates removed: {duplicate_count}")
print(f"✅ Clean records: {deduped_df.count()}")

# ── 4. Transform and enrich ───────────────────────────────────────────────────
# This is where raw data becomes analytical data

print("⚙️  Applying Silver transformations...")

# Window spec for lag calculation — ordered by trade_id per symbol
window_spec = Window.partitionBy("symbol").orderBy("trade_id")

silver_df = deduped_df \
    .withColumn(
        # Convert Unix milliseconds → human readable timestamp
        # trade_time from Binance is in milliseconds, divide by 1000 for seconds
        "trade_timestamp",
        from_unixtime(col("trade_time") / 1000).cast("timestamp")
    ) \
    .withColumn(
        # USD value of each individual trade
        # This is the key financial metric — not just price or quantity alone
        "trade_value_usd",
        round(col("price") * col("quantity"), 6)
    ) \
    .withColumn(
        # Human readable direction instead of boolean
        # buyer_market_maker=True means buyer placed limit order = SELL side aggressor
        # buyer_market_maker=False means buyer placed market order = BUY side aggressor
        "trade_direction",
        when(col("buyer_market_maker") == False, "BUY")
        .otherwise("SELL")
    ) \
    .withColumn(
        # Price of previous trade for this symbol
        # lag() looks back 1 row in the window
        "prev_price",
        lag("price", 1).over(window_spec)
    ) \
    .withColumn(
        # Price change in USD vs previous trade
        # Shows tick-by-tick price movement
        "price_change_usd",
        round(col("price") - col("prev_price"), 2)
    ) \
    .withColumn(
        # Direction of price movement
        "price_movement",
        when(col("price_change_usd") > 0, "UP")
        .when(col("price_change_usd") < 0, "DOWN")
        .otherwise("FLAT")
    ) \
    .withColumn(
        # Flag large trades — institutional vs retail
        # Trades > 0.1 BTC (~$7,700) are considered large
        "is_large_trade",
        when(col("quantity") >= 0.1, True).otherwise(False)
    ) \
    .withColumn(
        "silver_loaded_at",
        current_timestamp()
    ) \
    .select(
        # Final Silver schema — clean and ordered
        "trade_id",
        "symbol",
        "trade_timestamp",
        "price",
        "quantity",
        "trade_value_usd",
        "trade_direction",
        "price_change_usd",
        "price_movement",
        "is_large_trade",
        "buyer_market_maker",
        "kafka_offset",
        "kafka_timestamp",
        "bronze_loaded_at",
        "silver_loaded_at"
    )

print("✅ Transformations applied")

# ── 5. Write Silver layer ─────────────────────────────────────────────────────
# Incremental merge logic:
# Since this is Parquet (not Delta), we overwrite Silver completely each run
# This is safe because Silver is always reproducible from Bronze
# When we add Delta Lake later, we switch to MERGE for true incremental

print(f"📂 Writing Silver layer to: {SILVER_PATH}")

silver_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(SILVER_PATH)

print(f"✅ Silver layer written successfully")

# ── 6. Verify Silver output ───────────────────────────────────────────────────
verify_df = spark.read.parquet(SILVER_PATH)

print("\n" + "=" * 55)
print(f"✅ Total Silver records: {verify_df.count()}")
print("=" * 55)

print("\n📊 Silver Schema:")
verify_df.printSchema()

print("\n🔍 Sample Silver records (5):")
verify_df.select(
    "trade_id", "trade_timestamp", "price",
    "quantity", "trade_value_usd", "trade_direction",
    "price_movement", "is_large_trade"
).show(5, truncate=False)

print("\n📈 Trade direction breakdown:")
verify_df.groupBy("trade_direction") \
    .count() \
    .orderBy("count", ascending=False) \
    .show()

print("\n📈 Price movement breakdown:")
verify_df.groupBy("price_movement") \
    .count() \
    .orderBy("count", ascending=False) \
    .show()

print("\n💰 Large trades (institutional) vs small (retail):")
verify_df.groupBy("is_large_trade") \
    .agg(
        {"trade_id": "count", "trade_value_usd": "sum"}
    ) \
    .withColumnRenamed("count(trade_id)", "trade_count") \
    .withColumnRenamed("sum(trade_value_usd)", "total_usd_volume") \
    .show()

print("\n📉 Price stats on Silver:")
verify_df.selectExpr(
    "round(min(price), 2) as min_price",
    "round(max(price), 2) as max_price",
    "round(avg(price), 2) as avg_price",
    "round(min(trade_value_usd), 6) as smallest_trade_usd",
    "round(max(trade_value_usd), 2) as largest_trade_usd",
    "round(sum(trade_value_usd), 2) as total_volume_usd"
).show()

spark.stop()
print("\n🎉 Silver layer complete!")