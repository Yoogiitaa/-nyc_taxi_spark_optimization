
"""
Module: ingestion.py

Project: NYC Taxi Spark Optimization

Purpose:
    Ingest raw NYC Taxi datasets into the Bronze layer
    using Delta Lake.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    current_timestamp,
    lit
)


# ------------------------------------------------
# 1. CREATE SPARK SESSION
# ------------------------------------------------

def create_spark_session() -> SparkSession:

    spark = (
        SparkSession.builder
        .appName("NYC_Taxi_Bronze_Ingestion")
        .getOrCreate()
    )

    return spark


# ------------------------------------------------
# 2. READ SOURCE DATA
# ------------------------------------------------

def read_taxi_data(
    spark: SparkSession,
    file_path: str
) -> DataFrame:

    return spark.read.parquet(file_path)


def read_zone_data(
    spark: SparkSession,
    file_path: str
) -> DataFrame:

    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(file_path)
    )


# ------------------------------------------------
# 3. ADD INGESTION METADATA
# ------------------------------------------------

def add_ingestion_metadata(df: DataFrame) -> DataFrame:

    return (
        df
        .withColumn(
            "ingestion_timestamp",
            current_timestamp()
        )
        .withColumn(
            "source_system",
            lit("NYC_TLC")
        )
    )


# ------------------------------------------------
# 4. WRITE BRONZE DATA
# ------------------------------------------------

def write_bronze_data(
    df: DataFrame,
    output_path: str
) -> None:

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(output_path)
    )

    print(f"Bronze data written successfully: {output_path}")


# ------------------------------------------------
# 5. VALIDATE BRONZE DATA
# ------------------------------------------------

def validate_bronze_data(
    spark: SparkSession,
    output_path: str
) -> None:

    bronze_df = (
        spark.read
        .format("delta")
        .load(output_path)
    )

    print("Bronze record count:", bronze_df.count())

    bronze_df.printSchema()

    bronze_df.show(5, truncate=False)


# ------------------------------------------------
# 6. MAIN EXECUTION
# ------------------------------------------------

def main():

    spark = create_spark_session()

    # Source paths
    base_path = "/Volumes/workspace/default/nyc_taxi_raw"

    taxi_source_path = (
        f"{base_path}/yellow_tripdata_2025-01.parquet"
    )

    zone_source_path = (
        f"{base_path}/taxi_zone_lookup.csv"
    )

    # Bronze output paths
    taxi_bronze_path = (
        f"{base_path}/bronze/taxi_trips"
    )

    zone_bronze_path = (
        f"{base_path}/bronze/taxi_zones"
    )

    # Read source datasets
    taxi_df = read_taxi_data(
        spark,
        taxi_source_path
    )

    zone_df = read_zone_data(
        spark,
        zone_source_path
    )

    # Add metadata
    taxi_bronze_df = add_ingestion_metadata(taxi_df)

    zone_bronze_df = add_ingestion_metadata(zone_df)

    # Write Delta datasets
    write_bronze_data(
        taxi_bronze_df,
        taxi_bronze_path
    )

    write_bronze_data(
        zone_bronze_df,
        zone_bronze_path
    )

    # Validate
    print("\nVALIDATING TAXI BRONZE DATA")

    validate_bronze_data(
        spark,
        taxi_bronze_path
    )

    print("\nVALIDATING ZONE BRONZE DATA")

    validate_bronze_data(
        spark,
        zone_bronze_path
    )


if __name__ == "__main__":
    main()
