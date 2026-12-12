"""Spark Structured Streaming consumer for real-time fraud detection and analytics."""

import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    approx_count_distinct,
    avg as _avg,
    coalesce,
    col,
    concat_ws,
    count,
    current_timestamp,
    date_format,
    explode,
    from_json,
    lit,
    sha2,
    size,
    sum as _sum,
    to_timestamp,
    window,
)
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

if __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.config import (
    CHECKPOINTS_DIR,
    KAFKA_BROKER,
    TOPIC_FRAUD_ALERTS,
    TOPIC_VALID,
    ensure_dirs,
)

VELOCITY_WINDOW = "60 minutes"
VELOCITY_THRESHOLD = 5

GEO_WINDOW = "30 minutes"
GEO_THRESHOLD = 1

HIGH_VALUE_WINDOW = "30 minutes"
HIGH_VALUE_THRESHOLD = 1000.0

WATERMARK_DELAY = "10 minutes"


def main() -> None:
    ensure_dirs()

    checkpoint_fraud = str(CHECKPOINTS_DIR / "fraud_alerts")
    checkpoint_city = str(CHECKPOINTS_DIR / "analytics_city")
    checkpoint_food = str(CHECKPOINTS_DIR / "analytics_food")

    spark = (
        SparkSession.builder.appName("AshpazStreamingFraudDetector")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    item_schema = StructType(
        [
            StructField("food_item", StringType(), True),
            StructField("category", StringType(), True),
            StructField("unit_price", DoubleType(), True),
            StructField("quantity", IntegerType(), True),
        ]
    )

    order_schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("restaurant_id", IntegerType(), True),
            StructField("restaurant_name", StringType(), True),
            StructField("restaurant_city", StringType(), True),
            StructField("cuisines", ArrayType(StringType()), True),
            StructField("phone_number", StringType(), True),
            StructField("request_online", BooleanType(), True),
            StructField("request_table", BooleanType(), True),
            StructField("order_time", StringType(), True),
            StructField("items", ArrayType(item_schema), True),
            StructField("order_price", DoubleType(), True),
        ]
    )

    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", TOPIC_VALID)
        .option("startingOffsets", "latest")
        .load()
    )

    raw_values = raw_kafka_df.selectExpr(
        "CAST(key AS STRING) AS kafka_key",
        "CAST(value AS STRING) AS raw_value",
        "timestamp AS kafka_timestamp",
    )

    parsed_df = raw_values.select(
        col("kafka_key"),
        col("raw_value"),
        col("kafka_timestamp"),
        from_json(col("raw_value"), order_schema).alias("data"),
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
        col("data.order_price").alias("order_price"),
    )

    orders_with_ts = orders_raw.withColumn(
        "order_time",
        coalesce(
            to_timestamp(col("order_time_raw"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"),
            to_timestamp(col("order_time_raw"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
            to_timestamp(col("order_time_raw"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
            to_timestamp(col("order_time_raw")),
        ),
    )

    orders_clean = orders_with_ts.filter(
        col("order_id").isNotNull()
        & col("user_id").isNotNull()
        & col("restaurant_city").isNotNull()
        & col("order_time").isNotNull()
        & col("order_price").isNotNull()
        & (col("order_price") > 0)
        & col("items").isNotNull()
        & (size(col("items")) > 0)
    )

    orders_wm = orders_clean.withWatermark("order_time", WATERMARK_DELAY)

    velocity_fraud = (
        orders_wm.groupBy(window(col("order_time"), VELOCITY_WINDOW), col("user_id"))
        .agg(count("*").alias("order_count"), _sum("order_price").alias("total_spent"))
        .filter(col("order_count") > VELOCITY_THRESHOLD)
        .select(
            col("user_id"),
            lit("Velocity Violation").alias("fraud_type"),
            lit("More than 5 orders in 60 minutes").alias("reason"),
            col("order_count").cast("string").alias("metric_value"),
            col("total_spent").cast("double").alias("total_spent"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
        )
    )

    geo_fraud = (
        orders_wm.groupBy(window(col("order_time"), GEO_WINDOW), col("user_id"))
        .agg(approx_count_distinct("restaurant_city").alias("city_count"))
        .filter(col("city_count") > GEO_THRESHOLD)
        .select(
            col("user_id"),
            lit("Geographical Impossibility").alias("fraud_type"),
            lit("Orders from multiple cities within 30 minutes").alias("reason"),
            col("city_count").cast("string").alias("metric_value"),
            lit(None).cast("double").alias("total_spent"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
        )
    )

    high_value_fraud = (
        orders_wm.groupBy(window(col("order_time"), HIGH_VALUE_WINDOW), col("user_id"))
        .agg(
            _sum("order_price").alias("window_total_spent"),
            count("*").alias("order_count"),
        )
        .filter(col("window_total_spent") > HIGH_VALUE_THRESHOLD)
        .select(
            col("user_id"),
            lit("High Value Burst").alias("fraud_type"),
            lit("Total spending exceeded threshold in 30 minutes").alias("reason"),
            col("window_total_spent").cast("string").alias("metric_value"),
            col("window_total_spent").cast("double").alias("total_spent"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
        )
    )

    fraud_alerts_base = velocity_fraud.unionByName(geo_fraud).unionByName(
        high_value_fraud
    )

    fraud_alerts = (
        fraud_alerts_base.withColumn(
            "alert_id",
            sha2(
                concat_ws(
                    "||",
                    col("user_id"),
                    col("fraud_type"),
                    date_format(col("window_start"), "yyyy-MM-dd HH:mm:ss"),
                    date_format(col("window_end"), "yyyy-MM-dd HH:mm:ss"),
                    col("metric_value"),
                ),
                256,
            ),
        )
        .withColumn("detected_at", current_timestamp())
        .dropDuplicates(["alert_id"])
    )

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
        """,
    )

    fraud_to_kafka.writeStream.format("kafka").option(
        "kafka.bootstrap.servers", KAFKA_BROKER
    ).option("topic", TOPIC_FRAUD_ALERTS).option(
        "checkpointLocation", checkpoint_fraud
    ).outputMode("append").start()

    analytics_by_city = orders_wm.groupBy("restaurant_city").agg(
        count("*").alias("total_orders"),
        _sum("order_price").alias("total_revenue"),
        _avg("order_price").alias("avg_order_value"),
    )

    analytics_by_city.writeStream.format("console").outputMode("complete").option(
        "truncate", False
    ).option("checkpointLocation", checkpoint_city).start()

    exploded_items = orders_wm.select(
        "order_id",
        "user_id",
        "restaurant_city",
        "order_time",
        explode("items").alias("item"),
    )

    analytics_by_food = exploded_items.groupBy(
        col("item.food_item").alias("food_item")
    ).agg(
        count("*").alias("times_ordered"),
        _sum(col("item.unit_price") * col("item.quantity")).alias("estimated_revenue"),
    )

    analytics_by_food.writeStream.format("console").outputMode("complete").option(
        "truncate", False
    ).option("checkpointLocation", checkpoint_food).start()

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
