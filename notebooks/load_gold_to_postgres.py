from pyspark.sql import SparkSession
import psycopg2

# ── 1. Spark Session ──────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("Load-Gold-To-Postgres") \
    .master("local[2]") \
    .config("spark.jars.packages",
            "org.postgresql:postgresql:42.6.0") \
    .config("spark.driver.memory", "512m") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("✅ Spark session created")

GOLD_PATH = "E:/FINTECH PLATFORM/delta-lake/gold"

PG_URL  = "jdbc:postgresql://localhost:5433/fintech_platform"
PG_PROPS = {
    "user":     "postgres",
    "password": "keerthi@2003P",
    "driver":   "org.postgresql.Driver"
}

# ── 2. Load OHLCV ─────────────────────────────────────────────────────────────
print("📂 Loading OHLCV 1-min candles...")
ohlcv_df = spark.read.parquet(f"{GOLD_PATH}/ohlcv_1min")
ohlcv_df.write \
    .option("truncate", "true") \
    .jdbc(url=PG_URL, table="gold_ohlcv_1min",
          mode="overwrite", properties=PG_PROPS)
print(f"✅ OHLCV loaded: {ohlcv_df.count()} candles")

# ── 3. Load Anomalies ─────────────────────────────────────────────────────────
print("📂 Loading trade anomalies...")
anomalies_df = spark.read.parquet(f"{GOLD_PATH}/trade_anomalies")
anomalies_df.write \
    .option("truncate", "true") \
    .jdbc(url=PG_URL, table="gold_trade_anomalies",
          mode="overwrite", properties=PG_PROPS)
print(f"✅ Anomalies loaded: {anomalies_df.count()} records")

# ── 4. Load Hourly Summary ────────────────────────────────────────────────────
print("📂 Loading hourly summary...")
hourly_df = spark.read.parquet(f"{GOLD_PATH}/hourly_summary")
hourly_df.write \
    .option("truncate", "true") \
    .jdbc(url=PG_URL, table="gold_hourly_summary",
          mode="overwrite", properties=PG_PROPS)
print(f"✅ Hourly summary loaded: {hourly_df.count()} records")

# ── 5. Load Institutional Flow ────────────────────────────────────────────────
print("📂 Loading institutional flow...")
inst_df = spark.read.parquet(f"{GOLD_PATH}/institutional_flow")
inst_df.write \
    .option("truncate", "true") \
    .jdbc(url=PG_URL, table="gold_institutional_flow",
          mode="overwrite", properties=PG_PROPS)
print(f"✅ Institutional flow loaded: {inst_df.count()} records")

spark.stop()
print("\n🎉 All Gold tables loaded into PostgreSQL successfully!")
print("\nTables created in fintech_platform database:")
print("  → gold_ohlcv_1min")
print("  → gold_trade_anomalies")
print("  → gold_hourly_summary")
print("  → gold_institutional_flow")