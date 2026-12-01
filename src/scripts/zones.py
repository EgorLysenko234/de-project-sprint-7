"""Calendar week and month totals by city, including first-message registrations."""

from pyspark.sql import Window, functions as F

from lake import run_mart


def build(events):
    dated = events.where("location IS NOT NULL").select(
        F.trunc(F.to_date("event_ts"), "month").alias("month"),
        F.to_date(F.date_trunc("week", "event_ts")).alias("week"),
        F.col("location.zone_id").alias("zone_id"), "event_type", "is_registration",
    )
    metrics = {
        "message": F.col("event_type") == "message",
        "reaction": F.col("event_type") == "reaction",
        "subscription": F.col("event_type") == "subscription",
        "user": F.col("is_registration"),
    }
    cells = dated.groupBy("month", "week", "zone_id").agg(*[
        F.sum(F.when(condition, 1).otherwise(0)).alias(name) for name, condition in metrics.items()
    ])
    # A week can overlap two months. Sum the small intersection cells independently.
    totals = [
        F.sum(name).over(Window.partitionBy(period, "zone_id")).alias(period + "_" + name)
        for period in ("week", "month") for name in metrics
    ]
    return cells.select("month", "week", "zone_id", *totals)


if __name__ == "__main__":
    run_mart("zones", build)
