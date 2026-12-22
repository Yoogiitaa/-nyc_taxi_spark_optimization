
from pyspark.sql.functions import col, count
from pyspark.sql.functions import sum, col

enriched_df = (
    spark.read
    .format("delta")
    .load("/Volumes/workspace/default/nyc_taxi_raw/silver/taxi_trips_enriched")
)

#without salting
borough_distribution = (
    enriched_df
    .groupBy("pickup_borough")
    .agg(
        count("*").alias("trip_count")
    )
    .orderBy(
        col("trip_count").desc()
    )
)

borough_distribution.show(truncate=False)


##use salting 

from pyspark.sql.functions import col, rand, floor, count
enriched_df = (
    spark.read
    .format("delta")
    .load("/Volumes/workspace/default/nyc_taxi_raw/silver/taxi_trips_enriched")
)



salted_df = enriched_df.withColumn(
    "salt",
    floor(rand(seed=42) * 8).cast("int")
)

partial_counts = (
    salted_df
    .groupBy("pickup_borough", "salt")
    .agg(count("*").alias("partial_trip_count"))
)

final_counts = (
    partial_counts
    .groupBy("pickup_borough")
    .agg(sum("partial_trip_count").alias("trip_count"))
)
final_counts.count()


#Two stage aggregation 

final_counts = (
    partial_counts
    .groupBy("pickup_borough")
    .agg(
        sum("partial_trip_count").alias("trip_count")
    )
    .orderBy(col("trip_count").desc())
)

final_counts.show(truncate=False)
