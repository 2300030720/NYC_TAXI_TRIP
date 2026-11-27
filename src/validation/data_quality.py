
from pyspark.sql.functions import col, sum, when


# 1. Check missing values
def check_missing_values(df):

    missing_counts = df.select([
        sum(
            when(col(column).isNull(), 1).otherwise(0)
        ).alias(column)
        for column in df.columns
    ])

    result = missing_counts.collect()[0]

    print("\nMISSING VALUE REPORT")
    print("--------------------")

    for column in df.columns:
        print(column, ":", result[column])

    return result


# 2. Check duplicate records
def check_duplicates(df):

    total_records = df.count()
    unique_records = df.dropDuplicates().count()

    duplicate_records = total_records - unique_records

    print("\nDUPLICATE RECORD REPORT")
    print("----------------------")
    print("Total Records:", total_records)
    print("Unique Records:", unique_records)
    print("Duplicate Records:", duplicate_records)

    return duplicate_records


# 3. Check invalid values
def check_invalid_values(df):

    invalid_conditions = {
        "Negative trip distance": col("trip_distance") < 0,
        "Zero trip distance": col("trip_distance") == 0,
        "Negative fare amount": col("fare_amount") < 0,
        "Negative total amount": col("total_amount") < 0,
        "Invalid passenger count": (
            col("passenger_count").isNotNull() &
            (col("passenger_count") <= 0)
        ),
        "Drop-off before pickup": (
            col("tpep_dropoff_datetime") <
            col("tpep_pickup_datetime")
        )
    }

    print("\nINVALID VALUE REPORT")
    print("--------------------")

    report = {}

    for name, condition in invalid_conditions.items():

        count = df.filter(condition).count()

        report[name] = count

        print(name, ":", count)

    return report
