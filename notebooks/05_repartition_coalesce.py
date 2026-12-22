#understnding Partition and Coalese
enriched_df = (
    spark.read
    .format("delta")
    .load("/Volumes/workspace/default/nyc_taxi_raw/silver/taxi_trips_enriched")
)
repartitioned_df = enriched_df.repartition(8)

repartitioned_df.explain("formatted")
###
coalesced_df = repartitioned_df.coalesce(4)

coalesced_df.explain("formatted")