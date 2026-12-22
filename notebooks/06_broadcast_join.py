#Manual Broadcast join 
from pyspark.sql.functions import broadcast, col

pickup_zones = broadcast(zones_df.alias("pickup"))
dropoff_zones = broadcast(zones_df.alias("dropoff"))

trips = trips_df.alias("trips")

manual_broadcast_df = (
    trips
    .join(
        pickup_zones,
        col("trips.PULocationID") == col("pickup.LocationID"),
        "left"
    )
    .join(
        dropoff_zones,
        col("trips.DOLocationID") == col("dropoff.LocationID"),
        "left"
    )
)

manual_broadcast_df.explain("formatted")
