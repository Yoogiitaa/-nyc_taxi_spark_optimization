
"""
Module: transformations.py
Project: NYC Taxi Spark Optimization

Purpose:
    Enrich Silver taxi trip data with pickup
    and drop-off taxi zone information.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col


# -----------------------------------------
# 1. ENRICH TAXI TRIPS WITH ZONE INFORMATION
# -----------------------------------------

def enrich_taxi_with_zones(
    trips_df: DataFrame,
    zones_df: DataFrame
) -> DataFrame:

    # Create separate aliases for pickup and drop-off
    pickup_zones = zones_df.alias("pickup")
    dropoff_zones = zones_df.alias("dropoff")

    trips = trips_df.alias("trips")

    # Join pickup location
    enriched_df = trips.join(
        pickup_zones,
        col("trips.PULocationID") == col("pickup.LocationID"),
        "left"
    )

    # Join drop-off location
    enriched_df = enriched_df.join(
        dropoff_zones,
        col("trips.DOLocationID") == col("dropoff.LocationID"),
        "left"
    )

    # Select required columns and rename zone information
    enriched_df = enriched_df.select(

        "trips.*",

        col("pickup.Borough").alias("pickup_borough"),
        col("pickup.Zone").alias("pickup_zone"),

        col("dropoff.Borough").alias("dropoff_borough"),
        col("dropoff.Zone").alias("dropoff_zone")

    )

    return enriched_df


# -----------------------------------------
# 2. MAIN EXECUTION
# -----------------------------------------

def main():

    base_path = "/Volumes/workspace/default/nyc_taxi_raw"

    silver_path = f"{base_path}/silver/taxi_trips"
    zones_path = f"{base_path}/bronze/taxi_zones"

    enriched_path = f"{base_path}/silver/taxi_trips_enriched"

    # Read Silver taxi trips
    trips_df = (
        spark.read
        .format("delta")
        .load(silver_path)
    )

    # Read Bronze taxi zone lookup
    zones_df = (
        spark.read
        .format("delta")
        .load(zones_path)
    )

    print("TAXI ZONE SCHEMA")
    zones_df.printSchema()

    print("TAXI ZONE SAMPLE")
    zones_df.show(5, truncate=False)

    # Perform joins
    enriched_df = enrich_taxi_with_zones(
        trips_df,
        zones_df
    )

    print("ENRICHED DATA SCHEMA")
    enriched_df.printSchema()

    print("ENRICHED DATA SAMPLE")
    enriched_df.show(10, truncate=False)

    # Validate record count
    print("Silver record count:", trips_df.count())
    print("Enriched record count:", enriched_df.count())

    # Write enriched Silver data
    (
        enriched_df.write
        .format("delta")
        .mode("overwrite")
        .save(enriched_path)
    )

    print("ENRICHED SILVER DATA WRITTEN SUCCESSFULLY")


if __name__ == "__main__":
    main()

