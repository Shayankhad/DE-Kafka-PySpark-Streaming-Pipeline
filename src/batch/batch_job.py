"""PySpark batch processing job computing 8 historical analytics tables into Parquet."""

import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count as Fcount,
    desc,
    explode,
    hour,
    max as Fmax,
    min as Fmin,
    regexp_replace,
    row_number,
    sum as Fsum,
    to_timestamp,
    when,
)
from pyspark.sql.window import Window

if __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.config import HISTORICAL_DATA_JSON, PARQUETS_DIR, ensure_dirs


def main(
    input_path: str = str(HISTORICAL_DATA_JSON),
    output_path: str = str(PARQUETS_DIR),
) -> None:
    ensure_dirs()
    spark = SparkSession.builder.appName("Ashpaz-Final-Batch").getOrCreate()

    df = spark.read.json(input_path)
    df = df.filter(col("order_price") > 0)

    df = df.withColumn(
        "order_time_clean", regexp_replace(col("order_time"), "Z$", "+00:00")
    ).withColumn("event_time", to_timestamp(col("order_time_clean")))

    top_items = (
        df.select(explode(col("items")).alias("it"))
        .groupBy("it.food_item")
        .agg(Fcount("*").alias("frequency"))
        .orderBy(desc("frequency"))
    )

    top_restaurants = (
        df.groupBy("restaurant_id", "restaurant_name")
        .agg(Fsum("order_price").alias("total_earnings"))
        .orderBy(desc("total_earnings"))
    )

    channels = df.groupBy("restaurant_id", "restaurant_name").agg(
        Fsum(when(col("request_online") == True, 1).otherwise(0)).alias("online_orders"),
        Fsum(when(col("request_table") == True, 1).otherwise(0)).alias("dinein_orders"),
    )

    hourly_df = (
        df.withColumn("order_hour", hour(col("event_time")))
        .groupBy("order_hour")
        .agg(Fcount("*").alias("volume"))
        .orderBy("order_hour")
    )

    max_vol = hourly_df.select(Fmax("volume")).collect()[0][0]
    min_vol = hourly_df.select(Fmin("volume")).collect()[0][0]

    peak_hours = hourly_df.filter(col("volume") == max_vol)
    offpeak_hours = hourly_df.filter(col("volume") == min_vol)

    revenue_city = (
        df.groupBy("restaurant_city")
        .agg(Fsum("order_price").alias("total_revenue"))
        .orderBy(desc("total_revenue"))
    )

    city_items = df.select("restaurant_city", explode(col("items")).alias("it"))
    city_fav = city_items.groupBy("restaurant_city", "it.food_item").agg(
        Fcount("*").alias("cnt")
    )
    w = Window.partitionBy("restaurant_city").orderBy(desc("cnt"))
    fav_food = (
        city_fav.withColumn("rank", row_number().over(w))
        .filter(col("rank") == 1)
        .drop("rank")
    )

    top_items.write.mode("overwrite").parquet(f"{output_path}/1_top_items")
    top_restaurants.write.mode("overwrite").parquet(f"{output_path}/2_top_restaurants")
    channels.write.mode("overwrite").parquet(f"{output_path}/3_channels")
    hourly_df.write.mode("overwrite").parquet(f"{output_path}/4_hourly_patterns")
    peak_hours.write.mode("overwrite").parquet(f"{output_path}/5_peak_hours")
    offpeak_hours.write.mode("overwrite").parquet(f"{output_path}/6_offpeak_hours")
    revenue_city.write.mode("overwrite").parquet(f"{output_path}/7_revenue_by_city")
    fav_food.write.mode("overwrite").parquet(f"{output_path}/8_fav_food_per_city")

    print("Batch Processing Completed Successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
