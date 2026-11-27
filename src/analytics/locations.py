
from pyspark.sql.functions import (
    col,
    count,
    desc
)


# 1. Analyze the busiest pickup locations
def top_pickup_locations(df, zone_df, limit=10):

    pickup_data = df.groupBy(
        "PULocationID"
    ).agg(
        count("*").alias("total_pickups")
    )

    result = pickup_data.join(
        zone_df,
        pickup_data["PULocationID"] == zone_df["LocationID"],
        "left"
    ).select(
        col("PULocationID").alias("location_id"),
        col("Zone").alias("zone_name"),
        col("Borough").alias("borough"),
        col("total_pickups")
    ).orderBy(
        desc("total_pickups")
    ).limit(limit)

    return result


# 2. Analyze the busiest drop-off locations
def top_dropoff_locations(df, zone_df, limit=10):

    dropoff_data = df.groupBy(
        "DOLocationID"
    ).agg(
        count("*").alias("total_dropoffs")
    )

    result = dropoff_data.join(
        zone_df,
        dropoff_data["DOLocationID"] == zone_df["LocationID"],
        "left"
    ).select(
        col("DOLocationID").alias("location_id"),
        col("Zone").alias("zone_name"),
        col("Borough").alias("borough"),
        col("total_dropoffs")
    ).orderBy(
        desc("total_dropoffs")
    ).limit(limit)

    return result
