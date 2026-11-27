
import os

# 1. Configure Python for Spark workers
python_path = r"C:\Users\madhurima\AppData\Local\Programs\Python\Python311\python.exe"

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

# 2. Configure Hadoop for Windows
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

# 3. Create Spark temporary directory on D drive
spark_temp_path = r"D:\NYC_Taxi_SparkTemp"
os.makedirs(spark_temp_path, exist_ok=True)

# 4. Import required modules
from pyspark.sql import SparkSession

from src.ingestion.loader import load_taxi_data

from src.validation.data_quality import (
    check_missing_values,
    check_duplicates,
    check_invalid_values
)

from src.cleaning.cleaner import clean_taxi_data


def main():

    # 5. Start Spark session
    spark = SparkSession.builder \
        .appName("NYC Taxi Analytics") \
        .master("local[*]") \
        .config("spark.local.dir", spark_temp_path) \
        .config("spark.sql.shuffle.partitions", "32") \
        .getOrCreate()

    try:

        print("Spark started successfully!")
        print("Spark Version:", spark.version)

        # 6. Load raw taxi dataset
        file_path = "data/raw/yellow_tripdata_2026-07.parquet"

        df = load_taxi_data(spark, file_path)

        print("\nDATASET LOADED SUCCESSFULLY")

        # 7. Display dataset information
        print("\nDATASET SCHEMA")
        df.printSchema()

        print("\nFIRST 5 RECORDS")
        df.show(5)

        total_records = df.count()

        print("\nDATASET INFORMATION")
        print("Total Records:", total_records)
        print("Total Columns:", len(df.columns))

        # 8. Check missing values
        missing_report = check_missing_values(df)

        # 9. Check duplicate records
        duplicate_report = check_duplicates(df)

        # 10. Check invalid values
        invalid_report = check_invalid_values(df)

        # 11. Clean the dataset
        clean_df = clean_taxi_data(df)

        cleaned_records = clean_df.count()

        removed_records = total_records - cleaned_records

        # 12. Display cleaning summary
        print("\nCLEANING SUMMARY")
        print("----------------")
        print("Original Records:", total_records)
        print("Cleaned Records:", cleaned_records)
        print("Removed Records:", removed_records)

        print(
            "Records Retained:",
            round((cleaned_records / total_records) * 100, 2),
            "%"
        )

        # 13. Save cleaned dataset as Parquet
        output_path = "data/processed/yellow_tripdata_2026-07-cleaned"

        clean_df.write \
            .mode("overwrite") \
            .parquet(output_path)

        print("\nCleaned dataset saved successfully!")
        print("Output Location:", output_path)

        print("\nDATA QUALITY AND CLEANING COMPLETED!")

    finally:

        # 14. Stop Spark session
        spark.stop()
        print("\nSpark session stopped.")


if __name__ == "__main__":
    main()
