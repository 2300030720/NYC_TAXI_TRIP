
from pyspark.sql.functions import (
    count,
    hour,
    dayofweek,
    date_format
)


# 1. Analyze taxi demand by hour
def hourly_trip_demand(df):

    hourly_data = df.groupBy(
        hour("tpep_pickup_datetime").alias("pickup_hour")
    ).agg(
        count("*").alias("total_trips")
    ).orderBy("pickup_hour")

    return hourly_data


# 2. Analyze taxi demand by day of the week
def weekly_trip_demand(df):

    weekly_data = df.groupBy(
        dayofweek("tpep_pickup_datetime").alias("day_number"),
        date_format("tpep_pickup_datetime", "EEEE").alias("day_name")
    ).agg(
        count("*").alias("total_trips")
    ).orderBy("day_number")

    return weekly_data
