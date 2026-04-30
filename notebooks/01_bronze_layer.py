from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType,
    LongType, DoubleType, BooleanType
)

# ── 1. Spark Session — pure PySpark, no Delta for now ────────────────────────
spark = SparkSession.builder \
    .appName("FinTech-Bronze-CryptoTrades") \
    .master("local[2]") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2") \
    .config("spark.driver.memory", "512m") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("✅ Spark session created successfully")

# ── 2. Schema ─────────────────────────────────────────────────────────────────
trade_schema = StructType([
    StructField("trade_id",           LongType(),    True),
    StructField("symbol",             StringType(),  True),
    StructField("price",              DoubleType(),  True),
    StructField("quantity",           DoubleType(),  True),
    StructField("trade_time",         LongType(),    True),
    StructField("ingested_at",        StringType(),  True),
    StructField("buyer_market_maker", BooleanType(), True),
])
print("✅ Schema defined")

# ── 3. Read from Kafka ────────────────────────────────────────────────────────
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto_trades") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

print("✅ Connected to Kafka topic: crypto_trades")

# ── 4. Parse JSON ─────────────────────────────────────────────────────────────
parsed_stream = raw_stream \
    .select(
        col("value").cast("string").alias("raw_value"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp")
    ) \
    .select(
        from_json(col("raw_value"), trade_schema).alias("data"),
        col("offset"),
        col("kafka_timestamp")
    ) \
    .select(
        col("data.trade_id"),
        col("data.symbol"),
        col("data.price"),
        col("data.quantity"),
        col("data.trade_time"),
        col("data.ingested_at"),
        col("data.buyer_market_maker"),
        col("offset").alias("kafka_offset"),
        col("kafka_timestamp"),
        current_timestamp().alias("bronze_loaded_at")
    )

print("✅ Stream parsed successfully")

# ── 5. Write to Parquet (Bronze layer) ───────────────────────────────────────
# Parquet is the foundation of Delta Lake anyway
# Delta Lake adds transaction log on top of Parquet
# This gives us working Bronze layer immediately
# We add Delta on top once Silver layer is confirmed working

BRONZE_PATH     = "E:/FINTECH PLATFORM/delta-lake/bronze/crypto_trades"
CHECKPOINT_PATH = "E:/FINTECH PLATFORM/delta-lake/bronze/checkpoints/crypto_trades"

print(f"📂 Writing Bronze layer to: {BRONZE_PATH}")
print("🚀 Streaming started — waiting for data...")
print("Press Ctrl+C to stop after you see micro-batches processing\n")




query = parsed_stream.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("checkpointLocation", CHECKPOINT_PATH) \
    .option("path", BRONZE_PATH) \
    .trigger(processingTime="30 seconds") \
    .start()

query.awaitTermination()



#