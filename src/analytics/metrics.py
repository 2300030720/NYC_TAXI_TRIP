
from pyspark.sql.functions import (
    count,
    sum as spark_sum,
    avg
)


def calculate_kpis(df):

    # Calculate important taxi business metrics
    result = df.agg(
        count("*").alias("total_trips"),

        spark_sum("total_amount").alias("total_revenue"),

        avg("total_amount").alias("average_trip_amount"),

        avg("fare_amount").alias("average_fare"),

        avg("trip_distance").alias("average_distance")
    ).first()

    # Store results in a dictionary
    kpis = {
        "total_trips": result["total_trips"],
        "total_revenue": round(result["total_revenue"], 2),
        "average_trip_amount": round(result["average_trip_amount"], 2),
        "average_fare": round(result["average_fare"], 2),
        "average_distance": round(result["average_distance"], 2)
    }

    return kpis
