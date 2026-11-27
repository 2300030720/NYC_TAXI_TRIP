
from pyspark.sql.functions import (
    sum as spark_sum,
    count,
    avg,
    col,
    desc,
    when
)


# 1. Analyze revenue by day
def daily_revenue(df):

    result = df.groupBy(
        col("tpep_pickup_datetime").cast("date").alias("trip_date")
    ).agg(
        spark_sum("total_amount").alias("total_revenue"),
        count("*").alias("total_trips"),
        avg("total_amount").alias("average_trip_amount")
    ).orderBy("trip_date")

    return result


# 2. Analyze revenue by payment type
def payment_analysis(df):

    result = df.groupBy(
        "payment_type"
    ).agg(
        count("*").alias("total_trips"),
        spark_sum("total_amount").alias("total_revenue")
    ).orderBy(
        desc("total_trips")
    )

    return result


# 3. Analyze average fare by trip distance
def distance_fare_analysis(df):

    result = df.withColumn(
        "distance_range",
        when(col("trip_distance") <= 2, "0-2 miles")
        .when(col("trip_distance") <= 5, "2-5 miles")
        .when(col("trip_distance") <= 10, "5-10 miles")
        .when(col("trip_distance") <= 20, "10-20 miles")
        .otherwise("Above 20 miles")
    ).groupBy(
        "distance_range"
    ).agg(
        count("*").alias("total_trips"),
        avg("fare_amount").alias("average_fare"),
        avg("total_amount").alias("average_total_amount")
    )

    return result
