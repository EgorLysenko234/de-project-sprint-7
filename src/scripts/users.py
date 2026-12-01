"""One row per actor, with consecutive city visits and their last local activity."""

from pyspark.sql import Window, functions as F

from lake import run_mart


def build(events):
    messages = events.where("has_fix").select("user_id", "event_ts", "message_id", "location.*")
    order = Window.partitionBy("user_id").orderBy("event_ts", "message_id", "lat", "lon")
    previous = F.lag("zone_id").over(order)
    marked = messages.withColumn("starts_visit", F.when(previous == F.col("zone_id"), 0).otherwise(1))
    running = order.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    visits = (marked.withColumn("visit", F.sum("starts_visit").over(running))
              .groupBy("user_id", "visit", "city", "timezone")
              .agg(F.min("event_ts").alias("arrival"), F.max("event_ts").alias("last_seen")))
    # Silence between two messages in the same uninterrupted visit is allowed.
    qualifies = F.expr("last_seen > arrival + INTERVAL 27 DAYS")
    ordered_city = F.struct("visit", "city")
    stays = visits.groupBy("user_id").agg(
        F.sort_array(F.collect_list(ordered_city)).alias("route"),
        F.max(F.struct("visit", "city", "timezone")).alias("latest"),
        F.max(F.when(qualifies, ordered_city)).alias("home"),
    )
    activity = events.groupBy("user_id").agg(F.max("event_ts").alias("last_event"))
    profiles = activity.join(stays, "user_id", "left").withColumn(
        "travel_array", F.coalesce(F.expr("transform(route, x -> x.city)"),
                                   F.expr("cast(array() as array<string>)"))
    )
    return profiles.select(
        "user_id", F.col("latest.city").alias("act_city"), F.col("home.city").alias("home_city"),
        F.size("travel_array").alias("travel_count"), "travel_array",
        F.from_utc_timestamp("last_event", F.col("latest.timezone")).alias("local_time"),
    )


if __name__ == "__main__":
    run_mart("users", build)
