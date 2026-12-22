

"""
Module: ingestion.py
Project: NYC Taxi Spark Optimization

Purpose:
    Read raw NYC Taxi trip records and taxi zone lookup data
    from Unity Catalog Volume.
"""

from pyspark.sql import SparkSession, DataFrame


def create_spark_session() -> SparkSession:
    """
    Create or retrieve Spark session.
    """

    spark = (
        SparkSession.builder
        .appName("NYC_Taxi_Data_Engineering")
        .getOrCreate()
    )

    return spark


def read_taxi_data(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read NYC Yellow Taxi trip records from Parquet.
    """

    taxi_df = spark.read.format("parquet").load(file_path)

    return taxi_df


def read_zone_data(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read taxi zone lookup data from CSV.
    """

    zone_df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load(file_path)
    )

    return zone_df


def main():

    spark = create_spark_session()

    # Unity Catalog Volume paths
    taxi_path = "/Volumes/workspace/default/nyc_taxi_raw/yellow_tripdata_2025-01.parquet"

    zone_path = "/Volumes/workspace/default/nyc_taxi_raw/taxi_zone_lookup.csv"

    # Read source datasets
    taxi_df = read_taxi_data(spark, taxi_path)

    zone_df = read_zone_data(spark, zone_path)

    # Display source information
    print("NYC TAXI TRIP DATA")
    print("Total records:", taxi_df.count())
    taxi_df.printSchema()
    taxi_df.show(5, truncate=False)

    print("TAXI ZONE LOOKUP DATA")
    print("Total records:", zone_df.count())
    zone_df.printSchema()
    zone_df.show(5, truncate=False)


if __name__ == "__main__":
    main()
