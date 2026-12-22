
enriched_df = (
    spark.read
    .format("delta")
    .load("/Volumes/workspace/default/nyc_taxi_raw/silver/taxi_trips_enriched")
)

print(
    "Number of partitions:",
    enriched_df.rdd.getNumPartitions()
)

#RDDS not supported n serverledd