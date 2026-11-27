
from pyspark.sql.functions import col


def clean_taxi_data(df):

    print("\nSTARTING DATA CLEANING")
    print("----------------------")

    # Apply data cleaning rules
    clean_df = df.filter(

        # Remove zero or negative trip distances
        (col("trip_distance") > 0) &

        # Remove negative fare amounts
        (col("fare_amount") >= 0) &

        # Remove negative total amounts
        (col("total_amount") >= 0) &

        # Keep missing passenger counts,
        # but remove zero or negative counts
        (
            col("passenger_count").isNull() |
            (col("passenger_count") > 0)
        ) &

        # Remove incorrect trip timestamps
        (
            col("tpep_dropoff_datetime") >=
            col("tpep_pickup_datetime")
        )
    )

    print("Cleaning rules applied successfully!")

    return clean_df
