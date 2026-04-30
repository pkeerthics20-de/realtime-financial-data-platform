from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, min, max, first, last, sum, count,
    avg, stddev, round, when, window,
    current_timestamp, hour, minute
)

# ── 1. Spark Session ──────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("FinTech-Gold-CryptoTrades") \
    .master("local[2]") \
    .config("spark.driver.memory", "512m") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("✅ Spark session created")

# ── 2. Read Silver ────────────────────────────────────────────────────────────
SILVER_PATH = "E:/FINTECH PLATFORM/delta-lake/silver/crypto_trades"
GOLD_PATH   = "E:/FINTECH PLATFORM/delta-lake/gold"

print("📂 Reading Silver layer...")
silver_df = spark.read.parquet(SILVER_PATH)
silver_df.cache()  # cache since we query it multiple times
print(f"✅ Silver records loaded: {silver_df.count()}")

# ── 3. Gold Model 1 — OHLCV 1-Minute Candles ─────────────────────────────────
# OHLCV = Open High Low Close Volume
# The foundation of every trading chart in the world
# Every candlestick on TradingView, Binance, Zerodha is built from this logic
# window() groups trades into 1-minute time buckets automatically

print("\n⚙️  Building Gold Model 1: OHLCV 1-minute candles...")

ohlcv_1min = silver_df \
    .groupBy(
        "symbol",
        window(col("trade_timestamp"), "1 minute").alias("time_window")
    ) \
    .agg(
        first("price").alias("open"),        # first trade price in window
        max("price").alias("high"),           # highest price in window
        min("price").alias("low"),            # lowest price in window
        last("price").alias("close"),         # last trade price in window
        round(sum("quantity"), 6).alias("volume_btc"),        # total BTC traded
        round(sum("trade_value_usd"), 2).alias("volume_usd"), # total USD volume
        count("trade_id").alias("trade_count"),
        count(when(col("trade_direction") == "BUY", 1)).alias("buy_count"),
        count(when(col("trade_direction") == "SELL", 1)).alias("sell_count"),
        count(when(col("is_large_trade") == True, 1)).alias("large_trade_count"),
        current_timestamp().alias("gold_loaded_at")
    ) \
    .withColumn("candle_open",  col("time_window.start")) \
    .withColumn("candle_close", col("time_window.end")) \
    .withColumn(
        # Candle direction — did price go up or down this minute?
        "candle_direction",
        when(col("close") >= col("open"), "BULLISH").otherwise("BEARISH")
    ) \
    .withColumn(
        # Candle size in USD — how much did price move this minute?
        "candle_range_usd",
        round(col("high") - col("low"), 2)
    ) \
    .withColumn(
        # Buy pressure ratio — what % of trades were buys?
        # Above 50% = buying pressure, below 50% = selling pressure
        "buy_pressure_pct",
        round(col("buy_count") / col("trade_count") * 100, 2)
    ) \
    .select(
        "symbol", "candle_open", "candle_close",
        "open", "high", "low", "close",
        "candle_direction", "candle_range_usd",
        "volume_btc", "volume_usd", "trade_count",
        "buy_count", "sell_count", "buy_pressure_pct",
        "large_trade_count", "gold_loaded_at"
    ) \
    .orderBy("candle_open")

ohlcv_1min.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(f"{GOLD_PATH}/ohlcv_1min")

total_candles = spark.read.parquet(f"{GOLD_PATH}/ohlcv_1min").count()
print(f"✅ OHLCV candles written: {total_candles} one-minute candles")

# ── 4. Gold Model 2 — Anomaly Detection ──────────────────────────────────────
# Flag trades where price moved abnormally vs the rolling average
# Uses statistical method: mean + 2 standard deviations = upper threshold
# Any trade beyond this threshold is flagged as anomalous
# This is the same logic used in algorithmic trading and risk systems

print("\n⚙️  Building Gold Model 2: Anomaly detection...")

# Calculate global stats for anomaly threshold
stats = silver_df.selectExpr(
    "avg(price) as mean_price",
    "stddev(price) as std_price",
    "avg(trade_value_usd) as mean_value",
    "stddev(trade_value_usd) as std_value"
).collect()[0]

mean_price  = stats["mean_price"]
std_price   = stats["std_price"]
mean_value  = stats["mean_value"]
std_value   = stats["std_value"]

# 2 standard deviations = covers 95% of normal data
# Anything outside is statistically unusual
price_upper  = mean_price + (2 * std_price)
price_lower  = mean_price - (2 * std_price)
value_upper  = mean_value + (2 * std_value)

print(f"   Normal price range: ${price_lower:.2f} — ${price_upper:.2f}")
print(f"   Large value threshold: ${value_upper:.2f}")

anomalies_df = silver_df \
    .withColumn(
        "is_price_anomaly",
        when(
            (col("price") > price_upper) | (col("price") < price_lower),
            True
        ).otherwise(False)
    ) \
    .withColumn(
        "is_value_anomaly",
        when(col("trade_value_usd") > value_upper, True).otherwise(False)
    ) \
    .withColumn(
        "anomaly_type",
        when(
            (col("price") > price_upper) | (col("price") < price_lower),
            "PRICE_SPIKE"
        )
        .when(col("trade_value_usd") > value_upper, "LARGE_VALUE")
        .otherwise("NORMAL")
    ) \
    .filter(
        (col("is_price_anomaly") == True) | (col("is_value_anomaly") == True)
    ) \
    .select(
        "trade_id", "symbol", "trade_timestamp",
        "price", "quantity", "trade_value_usd",
        "trade_direction", "anomaly_type",
        "is_price_anomaly", "is_value_anomaly",
        "gold_loaded_at" if "gold_loaded_at" in silver_df.columns
        else current_timestamp().alias("gold_loaded_at")
    ) \
    .withColumn("gold_loaded_at", current_timestamp()) \
    .orderBy("trade_timestamp")

anomalies_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(f"{GOLD_PATH}/trade_anomalies")

anomaly_count = spark.read.parquet(f"{GOLD_PATH}/trade_anomalies").count()
print(f"✅ Anomalies detected: {anomaly_count}")

# ── 5. Gold Model 3 — Hourly Market Summary ───────────────────────────────────
# Aggregated hourly view — what happened each hour
# This powers the summary cards in your dashboard

print("\n⚙️  Building Gold Model 3: Hourly market summary...")

hourly_df = silver_df \
    .withColumn("hour_bucket", hour(col("trade_timestamp"))) \
    .groupBy("symbol", "hour_bucket") \
    .agg(
        count("trade_id").alias("total_trades"),
        round(sum("trade_value_usd"), 2).alias("total_volume_usd"),
        round(sum("quantity"), 6).alias("total_btc_volume"),
        round(min("price"), 2).alias("hour_low"),
        round(max("price"), 2).alias("hour_high"),
        round(avg("price"), 2).alias("hour_avg_price"),
        count(when(col("trade_direction") == "BUY", 1)).alias("buy_trades"),
        count(when(col("trade_direction") == "SELL", 1)).alias("sell_trades"),
        count(when(col("is_large_trade") == True, 1)).alias("institutional_trades"),
        round(
            sum(when(col("is_large_trade") == True, col("trade_value_usd"))),
            2
        ).alias("institutional_volume_usd"),
        current_timestamp().alias("gold_loaded_at")
    ) \
    .withColumn(
        "market_sentiment",
        when(col("buy_trades") > col("sell_trades"), "BULLISH")
        .when(col("sell_trades") > col("buy_trades"), "BEARISH")
        .otherwise("NEUTRAL")
    ) \
    .orderBy("hour_bucket")

hourly_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(f"{GOLD_PATH}/hourly_summary")

print(f"✅ Hourly summary written")

# ── 6. Gold Model 4 — Institutional Flow ─────────────────────────────────────
# Track large trades only — where is smart money moving?
# Minute by minute institutional activity

print("\n⚙️  Building Gold Model 4: Institutional flow...")

institutional_df = silver_df \
    .filter(col("is_large_trade") == True) \
    .groupBy(
        "symbol",
        window(col("trade_timestamp"), "5 minutes").alias("time_window")
    ) \
    .agg(
        count("trade_id").alias("large_trade_count"),
        round(sum("trade_value_usd"), 2).alias("institutional_volume_usd"),
        round(avg("price"), 2).alias("avg_price"),
        round(sum(
            when(col("trade_direction") == "BUY", col("trade_value_usd"))
            .otherwise(0)
        ), 2).alias("institutional_buy_volume"),
        round(sum(
            when(col("trade_direction") == "SELL", col("trade_value_usd"))
            .otherwise(0)
        ), 2).alias("institutional_sell_volume"),
        current_timestamp().alias("gold_loaded_at")
    ) \
    .withColumn("window_start", col("time_window.start")) \
    .withColumn("window_end",   col("time_window.end")) \
    .withColumn(
        "institutional_sentiment",
        when(
            col("institutional_buy_volume") > col("institutional_sell_volume"),
            "ACCUMULATING"
        ).otherwise("DISTRIBUTING")
    ) \
    .select(
        "symbol", "window_start", "window_end",
        "large_trade_count", "institutional_volume_usd",
        "avg_price", "institutional_buy_volume",
        "institutional_sell_volume", "institutional_sentiment",
        "gold_loaded_at"
    ) \
    .orderBy("window_start")

institutional_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(f"{GOLD_PATH}/institutional_flow")

print(f"✅ Institutional flow written")

# ── 7. Verify all Gold models ─────────────────────────────────────────────────
print("\n" + "=" * 55)
print("GOLD LAYER SUMMARY")
print("=" * 55)

ohlcv     = spark.read.parquet(f"{GOLD_PATH}/ohlcv_1min")
anomalies = spark.read.parquet(f"{GOLD_PATH}/trade_anomalies")
hourly    = spark.read.parquet(f"{GOLD_PATH}/hourly_summary")
inst      = spark.read.parquet(f"{GOLD_PATH}/institutional_flow")

print(f"\n📊 OHLCV 1-min candles:      {ohlcv.count()} candles")
print(f"🚨 Anomalies detected:        {anomalies.count()} trades")
print(f"📅 Hourly summaries:          {hourly.count()} hours")
print(f"🏦 Institutional flow windows: {inst.count()} windows")

print("\n🕯️  Sample OHLCV candles:")
ohlcv.select(
    "candle_open", "open", "high", "low", "close",
    "candle_direction", "candle_range_usd",
    "volume_usd", "buy_pressure_pct"
).show(5, truncate=False)

print("\n🚨 Sample anomalies:")
anomalies.select(
    "trade_timestamp", "price", "trade_value_usd",
    "trade_direction", "anomaly_type"
).show(5, truncate=False)

print("\n📅 Hourly summary:")
hourly.select(
    "hour_bucket", "total_trades", "total_volume_usd",
    "hour_low", "hour_high", "market_sentiment",
    "institutional_trades", "institutional_volume_usd"
).show(truncate=False)

print("\n🏦 Institutional flow (first 5 windows):")
inst.select(
    "window_start", "large_trade_count",
    "institutional_volume_usd", "institutional_sentiment"
).show(5, truncate=False)

silver_df.unpersist()
spark.stop()
print("\n🎉 Gold layer complete!")