
import os


def load_taxi_data(spark, file_path):

    # Check whether the dataset exists
    if not os.path.exists(file_path):
        raise FileNotFoundError("Taxi dataset not found!")

    # Load Parquet file into Spark DataFrame
    df = spark.read.parquet(file_path)

    return df
