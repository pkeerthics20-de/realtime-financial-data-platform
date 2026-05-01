**Real-Time Financial Data Platform**

End-to-end Bitcoin trading intelligence platform built with Apache Kafka, PySpark, Medallion Architecture, dbt, PostgreSQL and Metabase — using 100% free and open source tools.

**Live Dashboard**
<img width="1074" height="849" alt="Screenshot 2026-05-01 054012" src="https://github.com/user-attachments/assets/00aaba10-ea65-44a5-b23a-07e1a48045a5" />

**Current metrics captured in production:**

$76,276 live BTC price tracked in real time
$6.65M USD total trading volume processed
707 trade anomalies detected and classified
$3.58M institutional flow identified across 218 large trades

**Architecture**

Binance WebSocket API (live BTC/USDT trades)
         │
         ▼
Python Producer (binance_producer.py)
         │  WebSocket → JSON → Kafka publish
         ▼
Apache Kafka (Docker) — crypto_trades topic
         │  Offset tracking · 7-day retention
         ▼
PySpark Structured Streaming
         │
         ├─► Bronze Layer (Parquet) — raw trades, append-only
         │
         ├─► Silver Layer (Parquet) — deduplicated, enriched
         │     trade_value_usd · trade_direction · is_large_trade
         │
         └─► Gold Layer (Parquet) — 4 analytical models
               ohlcv_1min · trade_anomalies
               hourly_summary · institutional_flow
                       │
                       ▼
              PostgreSQL 18 (serving layer)
                       │
                       ▼
              dbt-postgres (6 models)
              3 staging views · 3 mart tables
                       │
                       ▼
              Metabase Dashboard
              Live trading intelligence

<img width="812" height="556" alt="image" src="https://github.com/user-attachments/assets/60ea5f81-cb25-44a3-80e5-14622410f3bd" />

**What This Platform Does**

**Real-Time Ingestion**
Connects to Binance WebSocket API without an API key, streaming every Bitcoin trade the moment it executes on the exchange. Each trade event — price, quantity, timestamp, buyer/seller direction — is published to a Kafka topic with sub-100ms latency.

**Medallion Architecture Processing**
Three-layer data processing pipeline following the Medallion pattern:
Bronze — append-only raw trade storage. Every trade is preserved exactly as received from Kafka, including duplicates. Checkpoint-based offset tracking ensures zero message loss across restarts.
Silver — cleaned and enriched analytical layer. Deduplication on trade_id, Unix millisecond timestamp conversion, trade_value_usd calculation, trade direction classification (BUY/SELL), price movement tracking using PySpark window functions, and institutional trade flagging (≥ 0.1 BTC threshold).
Gold — four aggregated analytical models: 1-minute OHLCV candlestick data, statistical anomaly detection (2 standard deviation threshold), hourly market summaries, and 5-minute institutional flow windows.

**dbt Transformation Layer**
Six dbt models built on top of the Gold layer. Staging views add derived columns — candle body size, anomaly severity classification, net institutional flow, buy dominance percentage. Mart tables aggregate session-level price summaries, anomaly reports, and institutional flow intelligence with cumulative net flow and market phase detection.
Trading Intelligence Dashboard
Metabase dashboard serving four visualisations — live BTC price line chart, trade anomaly severity breakdown, institutional net flow over time, and BUY vs SELL volume split. Key metric cards show current price, 24h volume, volatility index, and anomaly count.

**Key Insights From Live Data**
Running this platform on real Binance data revealed meaningful market microstructure patterns:

Institutional vs retail volume split — 218 institutional trades (≥ 0.1 BTC) moved $3.58M while 22,091 retail trades moved $3.07M. 1% of trade count generated more volume than the other 99%.
Largest single trade — $177,121 USD in one transaction, flagged as CRITICAL anomaly.
Smart money divergence — overall market sentiment was BEARISH (more sell-side trades) yet institutions were net buyers, accumulating $881K in one 5-minute window.
Price consolidation signal — 82% of trades occurred at the same price as the previous trade, indicating a tight accumulation range before a directional move.
Buy pressure spike — 17:22 candle showed 82% buy pressure, followed immediately by 24.85% — classic bull trap detected in the data.

**Project Structure**

realtime-financial-data-platform/
│
├── docker-compose.yml              # Full infrastructure stack
├── binance_producer.py             # Binance WebSocket → Kafka producer
│
├── notebooks/
│   ├── 01_bronze_layer.py          # PySpark Kafka → Bronze Parquet
│   ├── 02_silver_layer.py          # Bronze → Silver (clean + enrich)
│   ├── 03_gold_layer.py            # Silver → 4 Gold models
│   ├── load_gold_to_postgres.py    # Gold Parquet → PostgreSQL
│   └── check_bronze.py             # Bronze layer verification
│
├── fintech_dbt/
│   ├── dbt_project.yml
│   └── models/
│       ├── staging/
│       │   ├── stg_ohlcv.sql
│       │   ├── stg_anomalies.sql
│       │   └── stg_institutional.sql
│       └── marts/
│           ├── mart_price_summary.sql
│           ├── mart_anomaly_report.sql
│           └── mart_institutional_flow.sql
│
└── delta-lake/                     # gitignored — local data storage
    ├── bronze/
    ├── silver/
    └── gold/


**How To Run**

**Prerequisites**
Docker Desktop installed and running
Python 3.10+
PostgreSQL 18 (port 5433)
Git

**Step 1 — Start infrastructure**
bashdocker-compose up -d
Opens: Kafka UI at http://localhost:8080, Metabase at http://localhost:3000
**Step 2 — Install Python dependencies**
bashpip install pyspark==3.3.2 kafka-python websocket-client yfinance pandas psycopg2-binary dbt-postgres
**Step 3 — Collect live data**
bashpython binance_producer.py
# Run for 10-15 minutes then Ctrl+C
**Step 4 — Run pipeline**
bashpython notebooks/01_bronze_layer.py
python notebooks/02_silver_layer.py
python notebooks/03_gold_layer.py
python notebooks/load_gold_to_postgres.py
**Step 5 — Build dbt models**
bashcd fintech_dbt
dbt run
dbt docs generate && dbt docs serve
**Step 6 — View dashboard**
Open http://localhost:3000 — Bitcoin Trading Intelligence dashboard

<img width="826" height="662" alt="image" src="https://github.com/user-attachments/assets/af57f25c-0b47-4328-80da-f336b12ce0f0" />

<img width="807" height="322" alt="image" src="https://github.com/user-attachments/assets/774b3d2c-2005-4312-9b88-12066ceb55c9" />



**Skills Demonstrated**
This project covers the full data engineering stack relevant to production environments:

Streaming architecture — Kafka producer/consumer, WebSocket integration, offset management, checkpoint-based fault tolerance
Distributed processing — PySpark Structured Streaming, window functions, partitioning strategy, micro-batch processing
Data modelling — Medallion architecture design, incremental vs full refresh strategy per layer, SCD concepts, star schema thinking
SQL transformation — dbt staging/mart pattern, CTEs, window functions in PostgreSQL, data lineage documentation
Infrastructure — Docker Compose multi-service orchestration, internal vs external network listeners, volume management
Financial domain — OHLCV candle construction, market microstructure, institutional flow analysis, anomaly detection


**Resume Bullet Points**
- Built end-to-end real-time financial data platform ingesting live Bitcoin 
  trades via Binance WebSocket → Kafka → PySpark Medallion architecture → 
  dbt → PostgreSQL, processing 22,000+ trades with sub-100ms latency

- Implemented institutional trade intelligence detecting $3.58M in large-trade 
  accumulation patterns using 2-standard deviation anomaly detection across 
  4 Gold analytical models

- Designed Bronze/Silver/Gold Medallion architecture with layer-specific 
  load strategies: append-only Bronze, incremental merge Silver, full 
  refresh Gold aggregates

- Containerised full data stack (Kafka, Zookeeper, Spark, Metabase) using 
  Docker Compose, simulating production-grade infrastructure locally

Author
Keerthi P — Data Engineer
Bengaluru, Karnataka
https://www.linkedin.com/in/keerthi-p-78953b222/


**Built with 100% free and open source tools. No cloud account required. No credit card.**
