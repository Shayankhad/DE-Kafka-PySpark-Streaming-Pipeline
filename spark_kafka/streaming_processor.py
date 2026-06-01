from pyspark.sql import SparkSession
from pyspark.sql.functions import approx_count_distinct
from pyspark.sql.functions import (
    col,
    from_json,
    to_json,
    struct,
    lit,
    count,
    countDistinct,
    sum as _sum,
    avg as _avg,
    window,
    explode,
    size,
    coalesce,
    to_timestamp,
    sha2,
    concat_ws,
    date_format,
    current_timestamp
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    IntegerType,
    BooleanType,
    ArrayType
)

# ==================================================
# 1) Spark Session
# ==================================================
spark = SparkSession.builder \
    .appName("AshpazStreamingFraudDetector") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ==================================================
# 2) Kafka / Checkpoint Config
# ==================================================
KAFKA_BOOTSTRAP = "localhost:9092"
INPUT_TOPIC = "ashpaz.valid"
FRAUD_TOPIC = "ashpaz.fraud_alerts"

CHECKPOINT_FRAUD = "./checkpoints/fraud_alerts"
CHECKPOINT_CITY = "./checkpoints/analytics_city"
CHECKPOINT_FOOD = "./checkpoints/analytics_food"

# Thresholds
VELOCITY_WINDOW = "60 minutes"
VELOCITY_THRESHOLD = 5

GEO_WINDOW = "30 minutes"
GEO_THRESHOLD = 1   # alert when city_count > 1

HIGH_VALUE_WINDOW = "30 minutes"
HIGH_VALUE_THRESHOLD = 1000.0

WATERMARK_DELAY = "10 minutes"

# ==================================================
# 3) Schema
# ==================================================
item_schema = StructType([
    StructField("food_item", StringType(), True),
    StructField("category", StringType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("quantity", IntegerType(), True)
])

order_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("restaurant_id", IntegerType(), True),
    StructField("restaurant_name", StringType(), True),
    StructField("restaurant_city", StringType(), True),
    StructField("cuisines", ArrayType(StringType()), True),
    StructField("phone_number", StringType(), True),
    StructField("request_online", BooleanType(), True),
    StructField("request_table", BooleanType(), True),
    StructField("order_time", StringType(), True),   # اول string می‌گیریم، بعد robust parse می‌کنیم
    StructField("items", ArrayType(item_schema), True),
    StructField("order_price", DoubleType(), True)
])

# ==================================================
# 4) Read from Kafka
# ==================================================
raw_kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", INPUT_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

raw_values = raw_kafka_df.selectExpr(
    "CAST(key AS STRING) AS kafka_key",
    "CAST(value AS STRING) AS raw_value",
    "timestamp AS kafka_timestamp"
)

# ==================================================
# 5) Parse JSON
# ==================================================
parsed_df = raw_values.select(
    col("kafka_key"),
    col("raw_value"),
    col("kafka_timestamp"),
    from_json(col("raw_value"), order_schema).alias("data")
)

orders_raw = parsed_df.select(
    col("kafka_key"),
    col("raw_value"),
    col("kafka_timestamp"),
    col("data.order_id").alias("order_id"),
    col("data.user_id").alias("user_id"),
    col("data.restaurant_id").alias("restaurant_id"),
    col("data.restaurant_name").alias("restaurant_name"),
    col("data.restaurant_city").alias("restaurant_city"),
    col("data.cuisines").alias("cuisines"),
    col("data.phone_number").alias("phone_number"),
    col("data.request_online").alias("request_online"),
    col("data.request_table").alias("request_table"),
    col("data.order_time").alias("order_time_raw"),
    col("data.items").alias("items"),
    col("data.order_price").alias("order_price")
)

# ==================================================
# 6) Robust timestamp parsing
#    Handles examples like: 2026-06-01T10:38:51.667873Z
# ==================================================
orders_with_ts = orders_raw.withColumn(
    "order_time",
    coalesce(
        to_timestamp(col("order_time_raw"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"),
        to_timestamp(col("order_time_raw"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
        to_timestamp(col("order_time_raw"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        to_timestamp(col("order_time_raw"))
    )
)

# ==================================================
# 7) Sanity checks on already-valid stream
# ==================================================
orders_clean = orders_with_ts.filter(
    col("order_id").isNotNull() &
    col("user_id").isNotNull() &
    col("restaurant_city").isNotNull() &
    col("order_time").isNotNull() &
    col("order_price").isNotNull() &
    (col("order_price") > 0) &
    col("items").isNotNull() &
    (size(col("items")) > 0)
)

# ==================================================
# 8) Watermark
# ==================================================
orders_wm = orders_clean.withWatermark("order_time", WATERMARK_DELAY)

# ==================================================
# 9) Fraud Rule #1: Velocity Check
#    More than 5 orders by same user in 60 minutes
# ==================================================
velocity_fraud = orders_wm.groupBy(
    window(col("order_time"), VELOCITY_WINDOW),
    col("user_id")
).agg(
    count("*").alias("order_count"),
    _sum("order_price").alias("total_spent")
).filter(
    col("order_count") > VELOCITY_THRESHOLD
).select(
    col("user_id"),
    lit("Velocity Violation").alias("fraud_type"),
    lit("More than 5 orders in 60 minutes").alias("reason"),
    col("order_count").cast("string").alias("metric_value"),
    col("total_spent").cast("double").alias("total_spent"),
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end")
)

# ==================================================
# 10) Fraud Rule #2: Geographical Impossibility
#     More than 1 city for same user in 30 minutes
# ==================================================
geo_fraud = orders_wm.groupBy(
    window(col("order_time"), GEO_WINDOW),
    col("user_id")
).agg(
    approx_count_distinct("restaurant_city").alias("city_count")
).filter(
    col("city_count") > GEO_THRESHOLD
).select(
    col("user_id"),
    lit("Geographical Impossibility").alias("fraud_type"),
    lit("Orders from multiple cities within 30 minutes").alias("reason"),
    col("city_count").cast("string").alias("metric_value"),
    lit(None).cast("double").alias("total_spent"),
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end")
)

# ==================================================
# 11) Fraud Rule #3: High Value Burst
#     Sum(order_price) > 1000 in 30 minutes
# ==================================================
high_value_fraud = orders_wm.groupBy(
    window(col("order_time"), HIGH_VALUE_WINDOW),
    col("user_id")
).agg(
    _sum("order_price").alias("window_total_spent"),
    count("*").alias("order_count")
).filter(
    col("window_total_spent") > HIGH_VALUE_THRESHOLD
).select(
    col("user_id"),
    lit("High Value Burst").alias("fraud_type"),
    lit("Total spending exceeded threshold in 30 minutes").alias("reason"),
    col("window_total_spent").cast("string").alias("metric_value"),
    col("window_total_spent").cast("double").alias("total_spent"),
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end")
)

# ==================================================
# 12) Union alerts
# ==================================================
fraud_alerts_base = velocity_fraud.unionByName(geo_fraud).unionByName(high_value_fraud)

# ==================================================
# 13) Deterministic alert_id for deduplication / traceability
# ==================================================
fraud_alerts = fraud_alerts_base.withColumn(
    "alert_id",
    sha2(
        concat_ws(
            "||",
            col("user_id"),
            col("fraud_type"),
            date_format(col("window_start"), "yyyy-MM-dd HH:mm:ss"),
            date_format(col("window_end"), "yyyy-MM-dd HH:mm:ss"),
            col("metric_value")
        ),
        256
    )
).withColumn(
    "detected_at",
    current_timestamp()
).dropDuplicates(["alert_id"])
# ==================================================
# 14) Sinks for fraud alerts (Kafka + Console)
# ==================================================

# A) Kafka Sink
fraud_to_kafka = fraud_alerts.selectExpr(
    "CAST(alert_id AS STRING) AS key",
    """
    to_json(
        struct(
            alert_id,
            user_id,
            fraud_type,
            reason,
            metric_value,
            total_spent,
            window_start,
            window_end,
            detected_at
        )
    ) AS value
    """
)

query_fraud_kafka = fraud_to_kafka.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("topic", FRAUD_TOPIC) \
    .option("checkpointLocation", CHECKPOINT_FRAUD) \
    .outputMode("append") \
    .start()

# B) Console Sink (Added for debugging/monitoring in terminal)
# توجه: از یک checkpointLocation متفاوت استفاده می‌کنیم
query_fraud_console = fraud_alerts.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option("numRows", 20) \
    .option("checkpointLocation", "./checkpoints/fraud_alerts_console") \
    .start()

# ==================================================
# 15) Optional analytics #1: city-level live aggregates
# ==================================================
analytics_by_city = orders_wm.groupBy("restaurant_city").agg(
    count("*").alias("total_orders"),
    _sum("order_price").alias("total_revenue"),
    _avg("order_price").alias("avg_order_value")
)

query_city_analytics = analytics_by_city.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .option("checkpointLocation", CHECKPOINT_CITY) \
    .start()

# ==================================================
# 16) Optional analytics #2: most ordered food items
# ==================================================
exploded_items = orders_wm.select(
    "order_id",
    "user_id",
    "restaurant_city",
    "order_time",
    explode("items").alias("item")
)

analytics_by_food = exploded_items.groupBy(
    col("item.food_item").alias("food_item")
).agg(
    count("*").alias("times_ordered"),
    _sum((col("item.unit_price") * col("item.quantity"))).alias("estimated_revenue")
)

query_food_analytics = analytics_by_food.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .option("checkpointLocation", CHECKPOINT_FOOD) \
    .start()

# ==================================================
# 17) Await termination
# ==================================================
spark.streams.awaitAnyTermination()
