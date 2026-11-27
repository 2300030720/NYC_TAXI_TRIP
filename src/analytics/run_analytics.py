
import os

# Configure Spark for Windows
python_path = r"C:\Users\madhurima\AppData\Local\Programs\Python\Python311\python.exe"

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

# Configure Spark temporary storage
spark_temp_path = r"D:\NYC_Taxi_SparkTemp"
os.makedirs(spark_temp_path, exist_ok=True)

from pyspark.sql import SparkSession

from src.analytics.metrics import calculate_kpis
from src.analytics.demand import (
    hourly_trip_demand,
    weekly_trip_demand
)
from src.analytics.locations import (
    top_pickup_locations,
    top_dropoff_locations
)
from src.analytics.revenue import (
    daily_revenue,
    payment_analysis,
    distance_fare_analysis
)
from src.analytics.trip_patterns import (
    trip_duration_analysis,
    duration_category_analysis
)


def main():

    spark = SparkSession.builder \
        .appName("NYC Taxi Analytics") \
        .master("local[*]") \
        .config("spark.local.dir", spark_temp_path) \
        .config("spark.sql.shuffle.partitions", "32") \
        .getOrCreate()

    try:

        # Load cleaned taxi data
        taxi_path = "data/processed/yellow_tripdata_2026-07-cleaned"

        df = spark.read.parquet(taxi_path)

        # Load taxi zone lookup
        zone_path = "data/raw/taxi_zone_lookup.csv"

        zone_df = spark.read.option(
            "header", True
        ).option(
            "inferSchema", True
        ).csv(zone_path)

        print("\n========== NYC TAXI ANALYTICS ==========")

        # 1. KPI Analysis
        print("\n1. KEY PERFORMANCE INDICATORS")

        kpis = calculate_kpis(df)

        for key, value in kpis.items():
            print(key, ":", value)

        # 2. Demand Analysis
        print("\n2. HOURLY TRIP DEMAND")
        hourly_trip_demand(df).show(24, truncate=False)

        print("\n3. WEEKLY TRIP DEMAND")
        weekly_trip_demand(df).show(7, truncate=False)

        # 3. Location Analysis
        print("\n4. TOP PICKUP LOCATIONS")
        top_pickup_locations(df, zone_df).show(10, truncate=False)

        print("\n5. TOP DROPOFF LOCATIONS")
        top_dropoff_locations(df, zone_df).show(10, truncate=False)

        # 4. Revenue Analysis
        print("\n6. DAILY REVENUE")
        daily_revenue(df).show(10, truncate=False)

        print("\n7. PAYMENT ANALYSIS")
        payment_analysis(df).show(truncate=False)

        print("\n8. DISTANCE AND FARE ANALYSIS")
        distance_fare_analysis(df).show(truncate=False)

        # 5. Trip Pattern Analysis
        print("\n9. TRIP DURATION AND SPEED")
        trip_duration_analysis(df).show(truncate=False)

        print("\n10. DURATION CATEGORY ANALYSIS")
        duration_category_analysis(df).show(truncate=False)

        print("\nALL ANALYTICS COMPLETED SUCCESSFULLY!")

    finally:

        spark.stop()
        print("\nSpark session stopped.")


if __name__ == "__main__":
    main()
