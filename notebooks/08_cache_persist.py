import time
enriched_df = (
    spark.read
    .format("delta")
    .load("/Volumes/workspace/default/nyc_taxi_raw/silver/taxi_trips_enriched")
)

cached_df = enriched_df.cache()
for i in range(1, 4):
    start = time.time()

    cached_df.groupBy("pickup_borough").count().show()

    print(
        f"Cached run {i}: "
        f"{time.time() - start:.3f} seconds"
    )



start = time.time()

cached_df.count()

print("Cache materialization time:", time.time() - start)


enriched_df.groupBy("pickup_borough").count().show()

print("Execution time:", time.time() - start)
