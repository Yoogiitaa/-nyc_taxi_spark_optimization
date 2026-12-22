
"""
Module: cleaning.py
Project: NYC Taxi Spark Optimization

Purpose:
    Clean Bronze data and create Silver Delta data.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, sum, when


# -----------------------------------------
# 1. ANALYSE NULL VALUES
# -----------------------------------------

def analyze_nulls(df: DataFrame):

    null_counts = df.select([
        count(
            when(col(c).isNull(), 1)
        ).alias(c)
        for c in df.columns
    ])

    print("NULL VALUE ANALYSIS")
    null_counts.show(truncate=False)

    return null_counts


# -----------------------------------------
# 2. ANALYSE INVALID RECORDS
# -----------------------------------------

def analyze_invalid_records(df: DataFrame):

    print("INVALID RECORD ANALYSIS")

    invalid_counts = df.select(

        sum(
            when(col("tpep_pickup_datetime").isNull(), 1)
            .otherwise(0)
        ).alias("null_pickup"),

        sum(
            when(col("tpep_dropoff_datetime").isNull(), 1)
            .otherwise(0)
        ).alias("null_dropoff"),

        sum(
            when(col("PULocationID").isNull(), 1)
            .otherwise(0)
        ).alias("null_pickup_location"),

        sum(
            when(col("DOLocationID").isNull(), 1)
            .otherwise(0)
        ).alias("null_dropoff_location"),

        sum(
            when(col("fare_amount").isNull(), 1)
            .otherwise(0)
        ).alias("null_fare"),

        sum(
            when(col("trip_distance").isNull(), 1)
            .otherwise(0)
        ).alias("null_distance"),

        sum(
            when(col("fare_amount") < 0, 1)
            .otherwise(0)
        ).alias("negative_fare"),

        sum(
            when(col("trip_distance") == 0, 1)
            .otherwise(0)
        ).alias("zero_distance"),

        sum(
            when(col("trip_distance") < 0, 1)
            .otherwise(0)
        ).alias("negative_distance"),

        sum(
            when(
                col("tpep_dropoff_datetime") <=
                col("tpep_pickup_datetime"), 1
            ).otherwise(0)
        ).alias("invalid_duration")

    )

    invalid_counts.show(truncate=False)

    return invalid_counts


# -----------------------------------------
# 3. REMOVE EXACT DUPLICATES
# -----------------------------------------

def remove_duplicates(df: DataFrame) -> DataFrame:

    before_count = df.count()

    deduplicated_df = df.dropDuplicates()

    after_count = deduplicated_df.count()

    print("Records before deduplication:", before_count)
    print("Records after deduplication:", after_count)
    print("Duplicates removed:", before_count - after_count)

    return deduplicated_df


# -----------------------------------------
# 4. CLEAN INVALID RECORDS
# -----------------------------------------

def clean_taxi_data(df: DataFrame) -> DataFrame:

    # Remove records with missing essential fields
    cleaned_df = df.dropna(
        subset=[
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "fare_amount",
            "trip_distance"
        ]
    )

    # Remove records with invalid trip duration.
    # Negative fares and zero distances are retained.
    cleaned_df = cleaned_df.filter(
        col("tpep_dropoff_datetime") >
        col("tpep_pickup_datetime")
    )

    return cleaned_df


# -----------------------------------------
# 5. ROW COUNT VALIDATION
# -----------------------------------------

def validate_row_count(
    bronze_df: DataFrame,
    silver_df: DataFrame
):

    bronze_count = bronze_df.count()
    silver_count = silver_df.count()

    print("Bronze record count:", bronze_count)
    print("Silver record count:", silver_count)
    print("Records removed:", bronze_count - silver_count)


# -----------------------------------------
# 6. MAIN EXECUTION
# -----------------------------------------

def main():

    base_path = "/Volumes/workspace/default/nyc_taxi_raw"

    bronze_path = f"{base_path}/bronze/taxi_trips"
    silver_path = f"{base_path}/silver/taxi_trips"

    # Read Bronze Delta data
    bronze_df = (
        spark.read
        .format("delta")
        .load(bronze_path)
    )

    print("BRONZE DATA SCHEMA")
    bronze_df.printSchema()

    # Analyse null and unusual records
    analyze_nulls(bronze_df)
    analyze_invalid_records(bronze_df)

    # Remove exact duplicates
    deduplicated_df = remove_duplicates(bronze_df)

    # Clean records
    silver_df = clean_taxi_data(deduplicated_df)

    # Validate row counts
    validate_row_count(bronze_df, silver_df)

    # Write Silver Delta data
    (
        silver_df.write
        .format("delta")
        .mode("overwrite")
        .save(silver_path)
    )

    print("SILVER DATA WRITTEN SUCCESSFULLY")

    # Read back and verify
    final_df = (
        spark.read
        .format("delta")
        .load(silver_path)
    )

    print("FINAL SILVER COUNT:", final_df.count())

    final_df.show(5, truncate=False)


if __name__ == "__main__":
    main()
