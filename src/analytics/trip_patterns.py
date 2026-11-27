
from pyspark.sql.functions import (
    col,
    unix_timestamp,
    avg,
    count,
    when
)


# 1. Calculate trip duration and average speed
def trip_duration_analysis(df):

    trip_data = df.withColumn(
        "duration_minutes",
        (
            unix_timestamp("tpep_dropoff_datetime") -
            unix_timestamp("tpep_pickup_datetime")
        ) / 60
    )

    trip_data = trip_data.withColumn(
        "speed_mph",
        (col("trip_distance") * 60) / col("duration_minutes")
    )

    # Keep reasonable trip durations for analysis
    valid_trips = trip_data.filter(
        (col("duration_minutes") > 0) &
        (col("duration_minutes") <= 300) &
        (col("speed_mph") > 0) &
        (col("speed_mph") <= 100)
    )

    result = valid_trips.agg(
        count("*").alias("valid_trips"),
        avg("duration_minutes").alias("average_duration_minutes"),
        avg("speed_mph").alias("average_speed_mph")
    )

    return result


# 2. Analyze trips by duration category
def duration_category_analysis(df):

    trip_data = df.withColumn(
        "duration_minutes",
        (
            unix_timestamp("tpep_dropoff_datetime") -
            unix_timestamp("tpep_pickup_datetime")
        ) / 60
    )

    trip_data = trip_data.withColumn(
        "duration_category",
        when(col("duration_minutes") <= 10, "0-10 minutes")
        .when(col("duration_minutes") <= 20, "10-20 minutes")
        .when(col("duration_minutes") <= 30, "20-30 minutes")
        .when(col("duration_minutes") <= 60, "30-60 minutes")
        .otherwise("Above 60 minutes")
    )

    result = trip_data.groupBy(
        "duration_category"
    ).agg(
        count("*").alias("total_trips"),
        avg("trip_distance").alias("average_distance")
    )

    return result
