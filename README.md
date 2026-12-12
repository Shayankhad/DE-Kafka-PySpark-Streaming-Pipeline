# Real-Time & Batch Food Delivery Data Engineering Pipeline (Kafka + PySpark)

[![Python](https://img.shields.io/badge/Python-3.10%2B-blue.svg)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft%20%7C%20confluent--kafka-black.svg)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5%20Structured%20Streaming-e25a1c.svg)](https://spark.apache.org/)

An end-to-end **Lambda-style Data Engineering pipeline** for a simulated food-delivery platform (**Ashpaz**, built on the Zomato restaurant dataset), combining **Apache Kafka** for decoupled event ingestion, **stateless stream validation**, **PySpark Structured Streaming** for stateful windowed **fraud detection** and live operational metrics, and **PySpark Batch + Parquet** analytics for historical reporting.

---

## Architecture Overview

```text
                        ┌──────────────────────────────────────────────────────────┐
                        │                  REAL-TIME STREAMING LAYER               │
                        └──────────────────────────────────────────────────────────┘
data/zomato.csv ──▶ ashpaz_producer.py ──▶ [Kafka: ashpaz.order]
                                                   │
                                                   ▼
                                        validator_consumer.py (Stateless)
                                          ├── Invalid ──▶ [Kafka: ashpaz.error_log]
                                          └── Valid   ──▶ [Kafka: ashpaz.valid]
                                                                 │
                                                                 ▼
                                               streaming_processor.py (PySpark)
                                                 ├── Fraud Windows (10m Watermark) ──▶ [Kafka: ashpaz.fraud_alerts]
                                                 └── Live City & Item Aggregations ──▶ Console Sinks

                        ┌──────────────────────────────────────────────────────────┐
                        │                   HISTORICAL BATCH LAYER                 │
                        └──────────────────────────────────────────────────────────┘
data/historical_data.json (38,411 orders) ──▶ batch_job.py ──▶ parquets/ (8 tables) ──▶ generate_report.py ──▶ PNG Charts
```

---

## Key Engineering Highlights

### 1. Accelerated Event Simulation (`src/producer/ashpaz_producer.py`)
- Models realistic food-delivery traffic from `zomato.csv`, weighting restaurant selection by `rating × votes`, applying time-of-day demand multipliers (`3.0×` lunch/dinner peaks, `0.3×` late-night), and advancing simulated UTC event time via `TIME_ACCELERATION=5` (`1s` real time = `5m` simulated time).
- Injects controlled data-quality defects (`INVALID_PHONE`, `ORDER_MODE_CONFLICT`, `PRICE_MISMATCH`) and cross-city location anomalies (`LOCATION_ANOMALY_RATE=0.007`) to stress-test downstream validation and fraud detection.

### 2. Stateless Ingestion & Dead-Letter Routing (`src/ingestion/validator_consumer.py`)
- Consumes raw JSON events from `ashpaz.order` with **no database lookups** to keep ingestion latency minimal and horizontally scalable.
- Enforces three validation rules and classifies multi-rule failures as `MULTI`:
  - **`INVALID_PHONE`**: Phone number must start with `+91` or `080`.
  - **`ORDER_MODE_CONFLICT`**: Rejects simultaneous `request_online=True` and `request_table=True`.
  - **`PRICE_MISMATCH`**: Verifies `round(order_price, 2) == round(Σ(unit_price × quantity), 2)`.
- Routes clean orders to `ashpaz.valid` and wraps failed orders (`order_id`, `error_type`, `error_reason`, `original_order`) into `ashpaz.error_log`.
- Uses manual Kafka offset commits (`enable.auto.commit=False`, committed only after `producer.flush()`) to guarantee at-least-once forwarding.

### 3. Stateful PySpark Structured Streaming & Fraud Detection (`src/streaming/streaming_processor.py`)
- Parses validated JSON payloads from `ashpaz.valid` using explicit `StructType` schemas and normalizes ISO-8601 UTC event timestamps.
- Applies a **`10-minute` event-time watermark** (`withWatermark("order_time", "10 minutes")`) and evaluates **three windowed fraud rules**:
  1. **Velocity Violation:** `> 5` orders per `user_id` within a `60-minute` window.
  2. **Geographical Impossibility:** `> 1` distinct `restaurant_city` (`approx_count_distinct`) per `user_id` within a `30-minute` window.
  3. **High Value Burst:** Cumulative `order_price > 1000.0` per `user_id` within a `30-minute` window.
- Generates deterministic SHA-256 `alert_id` hashes for idempotent deduplication (`dropDuplicates(["alert_id"])`), persists fault-tolerant streaming state under `checkpoints/`, and publishes structured alerts to `ashpaz.fraud_alerts`.
- Runs two concurrent live analytics streams aggregating **city-level revenue/AOV** and **exploded item-level demand** (`sample_output/`).

<details>
<summary>Sample Captured Fraud Alerts & Streaming Output (from <code>sample_output/</code>)</summary>

```json
{"alert_id":"230151b0c1cfabca8aa2ebbff50f761d6a94f1e57fbf96049d88d4cf77cdf645","user_id":"user_000195","fraud_type":"Geographical Impossibility","reason":"Orders from multiple cities within 30 minutes","metric_value":"2","window_start":"2026-06-01T07:00:00.000Z","window_end":"2026-06-01T07:30:00.000Z","detected_at":"2026-06-01T02:50:53.773Z"}
{"alert_id":"ef75c1deff49ef51d3eccb0a76766600e611b9e65a2944bbd60912b24ef841e5","user_id":"user_000427","fraud_type":"High Value Burst","reason":"Total spending exceeded threshold in 30 minutes","metric_value":"1461.26","total_spent":1461.26,"window_start":"2026-06-01T06:00:00.000Z","window_end":"2026-06-01T06:30:00.000Z","detected_at":"2026-06-01T02:50:53.773Z"}
```

</details>

### 4. Historical Batch Analytics & Visual Reporting (`src/batch/`)
Processes **38,411** historical JSON order records (`order_price > 0`) in PySpark (`batch_job.py`) into **8 Snappy-compressed Parquet tables**, then renders publication-ready charts via `generate_report.py`:

1. `1_top_items` — Most frequently ordered menu items (`explode(items)`).
2. `2_top_restaurants` — Top revenue-generating restaurants.
3. `3_channels` — Online delivery vs. dine-in order breakdown per restaurant.
4. `4_hourly_patterns` — 24-hour order volume distribution.
5. `5_peak_hours` & `6_offpeak_hours` — Highest and lowest traffic hours.
6. `7_revenue_by_city` — Total revenue ranked by city/neighborhood.
7. `8_fav_food_per_city` — #1 ranked food item per city using `Window.partitionBy("restaurant_city")` + `row_number()`.

| Top Ordered Items | 24-Hour Order Patterns | Revenue by City |
| :---: | :---: | :---: |
| ![Top Items](assets/figures/1_top_items.png) | ![Hourly Patterns](assets/figures/4_hourly_patterns.png) | ![Revenue by City](assets/figures/7_revenue_by_city.png) |

<details>
<summary>View Additional Batch Analytics Charts (Restaurants, Channels, Favorite Food per City)</summary>

| Top Restaurants | Order Channels | Favorite Food per City |
| :---: | :---: | :---: |
| ![Top Restaurants](assets/figures/2_top_restaurants.png) | ![Channels](assets/figures/3_channels.png) | ![Favorite Food per City](assets/figures/8_fav_food_per_city.png) |

</details>

---

## Tech Stack

- **Streaming & Messaging:** Apache Kafka (KRaft mode), `confluent-kafka`
- **Distributed Processing:** Apache Spark 3.5 (`pyspark`, Spark SQL, Structured Streaming, Spark-Kafka connector)
- **Storage & Visualization:** Apache Parquet (Snappy), `pandas`, `pyarrow`, `matplotlib`, `seaborn`
- **Orchestration:** `tmux`, Bash (`scripts/run_ecosystem.sh`, `scripts/run_batch.sh`)

---

## Repository Structure

```text
DE-Kafka-PySpark-Streaming-Pipeline/
├── README.md
├── requirements.txt
├── .gitignore
├── docs/
│   ├── my_task.pdf                        # Project specification & architecture questions
│   └── runbook.md                         # Step-by-step Kafka + Spark operational commands
├── scripts/
│   ├── run_ecosystem.sh                   # Automated tmux launcher for Kafka, producer, validator & Spark
│   └── run_batch.sh                       # Run PySpark batch job & PNG report generator
├── assets/
│   └── figures/                           # 8 batch analytics charts embedded in README
├── sample_output/
│   ├── fraud_alerts_sample.txt            # 204 captured real-time fraud alert JSON events
│   └── streaming_processor_output.txt     # Sample Spark console sink output
├── src/
│   ├── config.py                          # Centralized paths, topics & env configuration
│   ├── producer/
│   │   └── ashpaz_producer.py             # Simulated food-order Kafka producer
│   ├── ingestion/
│   │   └── validator_consumer.py          # Stateless Kafka order validator & DLQ router
│   ├── streaming/
│   │   └── streaming_processor.py         # Spark Structured Streaming fraud & analytics engine
│   └── batch/
│       ├── batch_job.py                   # PySpark batch aggregations -> Parquet
│       └── generate_report.py             # Parquet-to-PNG visualization generator
├── data/                                  # Place zomato.csv & historical_data.json here (gitignored)
├── jars/                                  # Spark-Kafka connector JARs (gitignored)
├── parquets/                              # Generated Parquet outputs (gitignored)
├── checkpoints/                           # Spark Structured Streaming checkpoints (gitignored)
└── outputs/                               # Runtime-generated figures (gitignored)
```

---

## Setup & Usage

### 1. Install Dependencies
```bash
git clone https://github.com/Shayankhad/DE-Kafka-PySpark-Streaming-Pipeline.git
cd DE-Kafka-PySpark-Streaming-Pipeline

python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Prerequisites (Data & Spark-Kafka JARs)
- Place `zomato.csv` and `historical_data.json` inside `data/`.
- Ensure Apache Kafka (KRaft) is available at `$KAFKA_HOME` (defaults to `~/kafka_server`) and Spark 3.5 Kafka connector JARs (`spark-sql-kafka-0-10_2.12-3.5.0.jar`, `kafka-clients-3.5.0.jar`, `commons-pool2-2.11.1.jar`, `spark-token-provider-kafka-0-10_2.12-3.5.0.jar`, `bson-4.8.2.jar`) are inside `jars/`.

### 3. Run the Streaming Pipeline
```bash
# Option A: Automated tmux ecosystem
./scripts/run_ecosystem.sh

# Option B: Manual terminal-by-terminal execution (see docs/runbook.md)
```

### 4. Run the Batch Pipeline
```bash
./scripts/run_batch.sh
```
