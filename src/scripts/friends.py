"""Unordered pairs within one kilometre, sharing a channel and no direct history."""

from pyspark.sql import functions as F

from lake import EARTH_RADIUS_KM, distance_km, run_mart


RADIUS_KM = 1.0
CELL_AXES = ("cx", "cy", "cz")


def nearby_members(events):
    memberships = (events.where("event_type = 'subscription' AND channel_id IS NOT NULL")
                   .select("channel_id", "user_id").distinct())
    fixes = events.where("has_fix").groupBy("user_id").agg(
        F.max(F.struct("event_ts", "message_id", "location")).alias("latest")
    ).select("user_id", "latest.location.*")
    members = memberships.join(fixes, "user_id")

    # A spherical arc <= 1 km implies a chord <= 1 km. In Cartesian km each
    # coordinate can therefore differ by at most one grid cell, even across city borders.
    phi, lam = F.radians("lat"), F.radians("lon")
    scale = EARTH_RADIUS_KM / RADIUS_KM
    cells = [F.floor(scale * value).cast("int").alias(axis) for axis, value in zip(
        CELL_AXES, (F.cos(phi) * F.cos(lam), F.cos(phi) * F.sin(lam), F.sin(phi))
    )]
    indexed = members.select("*", *cells)
    left = indexed.select(
        "channel_id", *CELL_AXES, F.col("user_id").alias("user_left"), "zone_id", "timezone",
        F.col("lat").alias("lat_left"), F.col("lon").alias("lon_left"),
    )
    right = indexed.select(
        "channel_id", *CELL_AXES, F.col("user_id").alias("user_right"),
        F.col("lat").alias("lat_right"), F.col("lon").alias("lon_right"),
    )
    for axis in CELL_AXES:
        cell = F.col(axis)
        right = right.withColumn(axis, F.explode(F.array(cell - 1, cell, cell + 1)))
    candidates = left.join(right, ["channel_id", *CELL_AXES]).where("user_left < user_right")
    distance = distance_km(F.col("lat_left"), F.col("lon_left"), F.col("lat_right"), F.col("lon_right"))
    return (candidates.where(distance <= RADIUS_KM)
            .select("user_left", "user_right", "zone_id", "timezone").distinct())


def build(events, processed_at):
    direct = events.where("event_type = 'message' AND peer_id IS NOT NULL").select(
        F.least("user_id", "peer_id").alias("user_left"),
        F.greatest("user_id", "peer_id").alias("user_right"),
    ).distinct()
    eligible = nearby_members(events).join(direct, ["user_left", "user_right"], "left_anti")
    return eligible.withColumn("processed_dttm", processed_at).select(
        "user_left", "user_right", "processed_dttm", "zone_id",
        F.from_utc_timestamp("processed_dttm", F.col("timezone")).alias("local_time"),
    )


if __name__ == "__main__":
    run_mart("friends", build, with_clock=True)
