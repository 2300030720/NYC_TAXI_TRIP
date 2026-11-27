
import os
from datetime import datetime, time, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    min as spark_min,
    max as spark_max
)
from pyspark.storagelevel import StorageLevel


# ==================================================
# 1. CREATE SPARK SESSION
# ==================================================

def create_dashboard_spark():

    python_path = (
        r"C:\Users\madhurima\AppData\Local\Programs"
        r"\Python\Python311\python.exe"
    )

    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["hadoop.home.dir"] = r"C:\hadoop"

    os.environ["PATH"] = (
        r"C:\hadoop\bin;" + os.environ["PATH"]
    )

    spark_temp_path = r"D:\NYC_Taxi_SparkTemp"

    os.makedirs(
        spark_temp_path,
        exist_ok=True
    )

    spark = (
        SparkSession.builder
        .appName("NYC Taxi Dashboard")
        .master("local[*]")
        .config(
            "spark.local.dir",
            spark_temp_path
        )
        .config(
            "spark.sql.shuffle.partitions",
            "32"
        )
        .config(
            "spark.sql.adaptive.enabled",
            "true"
        )
        .getOrCreate()
    )

    return spark


# ==================================================
# 2. LOAD DATASETS
# ==================================================

def load_dashboard_data(spark):

    taxi_path = (
        "data/processed/"
        "yellow_tripdata_2026-07-cleaned"
    )

    zone_path = "data/raw/taxi_zone_lookup.csv"

    if not os.path.exists(taxi_path):
        raise FileNotFoundError(
            "Cleaned taxi dataset was not found."
        )

    if not os.path.exists(zone_path):
        raise FileNotFoundError(
            "Taxi zone lookup file was not found."
        )

    taxi_df = spark.read.parquet(taxi_path)

    taxi_df = taxi_df.persist(
        StorageLevel.MEMORY_AND_DISK
    )

    total_records = taxi_df.count()

    print(
        "Taxi dataset loaded and cached:",
        f"{total_records:,} records"
    )

    zone_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(zone_path)
        .select(
            "LocationID",
            "Borough",
            "Zone"
        )
        .cache()
    )

    zone_df.count()

    print(
        "Taxi zone lookup loaded successfully."
    )

    return taxi_df, zone_df


# ==================================================
# 3. GET FILTER OPTIONS
# ==================================================

def get_filter_options(taxi_df, zone_df):

    date_result = taxi_df.agg(
        spark_min(
            "tpep_pickup_datetime"
        ).alias("minimum_date"),

        spark_max(
            "tpep_pickup_datetime"
        ).alias("maximum_date")
    ).first()

    minimum_date = (
        date_result["minimum_date"].date()
    )

    maximum_date = (
        date_result["maximum_date"].date()
    )

    zone_records = zone_df.collect()

    boroughs = sorted({
        row["Borough"]
        for row in zone_records
        if row["Borough"] is not None
    })

    zones = sorted({
        row["Zone"]
        for row in zone_records
        if row["Zone"] is not None
    })

    payment_types = sorted(
        row["payment_type"]
        for row in (
            taxi_df
            .select("payment_type")
            .distinct()
            .collect()
        )
        if row["payment_type"] is not None
    )

    return {

        "minimum_date": minimum_date,

        "maximum_date": maximum_date,

        "boroughs": boroughs,

        "zones": zones,

        "payment_types": payment_types
    }


# ==================================================
# 4. FILTER TAXI DATA
# ==================================================

def filter_taxi_data(
    taxi_df,
    zone_df,
    start_date,
    end_date,
    pickup_borough=None,
    dropoff_borough=None,
    pickup_zone=None,
    dropoff_zone=None,
    payment_type=None
):

    # ----------------------------------------------
    # DATE FILTER
    # ----------------------------------------------

    start_timestamp = datetime.combine(
        start_date,
        time.min
    )

    end_timestamp = datetime.combine(
        end_date + timedelta(days=1),
        time.min
    )

    filtered_df = taxi_df.filter(

        (
            col("tpep_pickup_datetime")
            >= start_timestamp
        )

        &

        (
            col("tpep_pickup_datetime")
            < end_timestamp
        )
    )

    # ----------------------------------------------
    # PICKUP BOROUGH FILTER
    # ----------------------------------------------

    if pickup_borough and pickup_borough != "All":

        pickup_ids = [
            row["LocationID"]
            for row in (
                zone_df
                .filter(
                    col("Borough") == pickup_borough
                )
                .select("LocationID")
                .collect()
            )
        ]

        filtered_df = filtered_df.filter(
            col("PULocationID").isin(pickup_ids)
        )

    # ----------------------------------------------
    # DROPOFF BOROUGH FILTER
    # ----------------------------------------------

    if dropoff_borough and dropoff_borough != "All":

        dropoff_ids = [
            row["LocationID"]
            for row in (
                zone_df
                .filter(
                    col("Borough") == dropoff_borough
                )
                .select("LocationID")
                .collect()
            )
        ]

        filtered_df = filtered_df.filter(
            col("DOLocationID").isin(dropoff_ids)
        )

    # ----------------------------------------------
    # PICKUP ZONE FILTER
    # ----------------------------------------------

    if pickup_zone and pickup_zone != "All":

        pickup_ids = [
            row["LocationID"]
            for row in (
                zone_df
                .filter(
                    col("Zone") == pickup_zone
                )
                .select("LocationID")
                .collect()
            )
        ]

        filtered_df = filtered_df.filter(
            col("PULocationID").isin(pickup_ids)
        )

    # ----------------------------------------------
    # DROPOFF ZONE FILTER
    # ----------------------------------------------

    if dropoff_zone and dropoff_zone != "All":

        dropoff_ids = [
            row["LocationID"]
            for row in (
                zone_df
                .filter(
                    col("Zone") == dropoff_zone
                )
                .select("LocationID")
                .collect()
            )
        ]

        filtered_df = filtered_df.filter(
            col("DOLocationID").isin(dropoff_ids)
        )

    # ----------------------------------------------
    # PAYMENT TYPE FILTER
    # ----------------------------------------------

    if payment_type is not None and payment_type != "All":

        filtered_df = filtered_df.filter(
            col("payment_type") == int(payment_type)
        )

    return filtered_df
