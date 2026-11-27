
import os
import json

# Configure Python for Spark workers
python_path = r"C:\Users\madhurima\AppData\Local\Programs\Python\Python311\python.exe"

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

# Configure Hadoop for Windows
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

# Spark temporary directory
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


def save_report(dataframe, report_name, output_folder):

    output_path = os.path.join(output_folder, report_name)

    dataframe.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(output_path)

    print("Saved:", report_name)


def main():

    spark = SparkSession.builder \
        .appName("NYC Taxi Analytics Export") \
        .master("local[*]") \
        .config("spark.local.dir", spark_temp_path) \
        .config("spark.sql.shuffle.partitions", "32") \
        .getOrCreate()

    try:

        # Create report directory
        output_folder = "data/reports"
        os.makedirs(output_folder, exist_ok=True)

        # Load cleaned taxi data
        taxi_path = "data/processed/yellow_tripdata_2026-07-cleaned"
        df = spark.read.parquet(taxi_path)

        # Load original data for quality summary
        raw_path = "data/raw/yellow_tripdata_2026-07.parquet"
        raw_df = spark.read.parquet(raw_path)

        print("\nEXPORTING DASHBOARD ANALYTICS")

        # 1. KPI report
        kpis = calculate_kpis(df)

        with open(
            os.path.join(output_folder, "kpis.json"),
            "w"
        ) as file:
            json.dump(kpis, file, indent=4)

        print("Saved: kpis.json")

        # 2. Data quality summary
        original_records = raw_df.count()
        cleaned_records = df.count()

        quality_summary = {
            "original_records": original_records,
            "cleaned_records": cleaned_records,
            "removed_records": original_records - cleaned_records,
            "retained_percentage": round(
                (cleaned_records / original_records) * 100, 2
            )
        }

        with open(
            os.path.join(output_folder, "quality_summary.json"),
            "w"
        ) as file:
            json.dump(quality_summary, file, indent=4)

        print("Saved: quality_summary.json")

        # 3. Load taxi zone lookup
        zone_df = spark.read.option(
            "header", True
        ).option(
            "inferSchema", True
        ).csv("data/raw/taxi_zone_lookup.csv")

        # 4. Demand analysis
        save_report(
            hourly_trip_demand(df),
            "hourly_demand",
            output_folder
        )

        save_report(
            weekly_trip_demand(df),
            "weekly_demand",
            output_folder
        )

        # 5. Location analysis
        save_report(
            top_pickup_locations(df, zone_df),
            "pickup_locations",
            output_folder
        )

        save_report(
            top_dropoff_locations(df, zone_df),
            "dropoff_locations",
            output_folder
        )

        # 6. Revenue analysis
        save_report(
            daily_revenue(df),
            "daily_revenue",
            output_folder
        )

        save_report(
            payment_analysis(df),
            "payment_analysis",
            output_folder
        )

        save_report(
            distance_fare_analysis(df),
            "distance_fare_analysis",
            output_folder
        )

        # 7. Trip pattern analysis
        save_report(
            trip_duration_analysis(df),
            "trip_duration",
            output_folder
        )

        save_report(
            duration_category_analysis(df),
            "duration_categories",
            output_folder
        )

        print("\nALL DASHBOARD REPORTS EXPORTED SUCCESSFULLY!")

    finally:

        spark.stop()
        print("\nSpark session stopped.")


if __name__ == "__main__":
    main()
