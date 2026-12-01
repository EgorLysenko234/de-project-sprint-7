"""Create a small copy of the course schema, or check a run against known answers."""

import math
import sys

from pyspark.sql import functions as F

from lake import session


SYD = (-33.865, 151.2094)
MEL = (-37.8136, 144.9631)
PER = (-31.9522, 115.8589)
ADL = (-34.9289, 138.6011)
DRW = (-12.4381, 130.8411)
SCHEMA = """
    event_type string, date string, lat double, lon double,
    event struct<message_from:bigint,message_to:bigint,message_channel_to:bigint,
                 message_id:bigint,message_ts:string,datetime:string,reaction_from:bigint,
                 user:bigint,subscription_channel:bigint>
"""


def create(spark, base):
    rows = []

    def msg(user, ts, point, peer=None, channel=None):
        payload = (user, peer, channel, len(rows) + 1, ts, None, None, None, None)
        rows.append(("message", ts[:10], *point, payload))

    def action(kind, user, ts, channel=None):
        reactor = user if kind == "reaction" else None
        subscriber = user if kind == "subscription" else None
        payload = (None, None, None, None, None, ts, reactor, subscriber, channel)
        rows.append((kind, ts[:10], None, None, payload))

    msg(1, "2022-01-01 00:00:00", SYD)
    msg(1, "2022-01-29 01:00:00", SYD, peer=2, channel=888)
    msg(1, "2022-01-31 09:00:00", MEL)
    action("reaction", 1, "2022-01-31 08:00:00")
    action("reaction", 1, "2022-01-31 12:00:00")
    msg(1, "2022-02-01 01:00:00", SYD)
    action("reaction", 1, "2022-02-02T20:00:00Z")
    msg(2, "2022-01-02 02:00:00", (SYD[0] + math.degrees(0.999 / 6371), SYD[1]))
    msg(3, "2022-01-01 00:00:00", (None, None), peer=1)
    msg(3, "2022-02-01 02:00:00", SYD)
    msg(4, "2022-01-02 03:00:00", (SYD[0] + math.degrees(1.001 / 6371), SYD[1]))
    msg(5, "2022-01-02 04:00:00", SYD)
    # Opposite sides of the Sydney/Wollongong boundary, about 445 m apart.
    msg(6, "2022-01-02 06:00:00", (-34.14705, 151.04625))
    msg(7, "2022-01-02 07:00:00", (-34.15105, 151.04625))
    for user, channel in [(1, 11), (1, 12), (2, 11), (2, 12), (2, 12),
                          (1, 13), (3, 13), (1, 14), (4, 14), (6, 67), (7, 67)]:
        action("subscription", user, "2022-01-05 00:00:00", channel)
    action("subscription", 2, "2021-12-31 00:00:00", 11)
    msg(2, "2022-02-03 00:00:00", SYD, peer=1)  # Outside the snapshot.
    msg(8, "2022-01-01 00:00:00", PER)
    msg(8, "2022-01-28 00:00:00", PER)  # Exactly 27 days.
    action("reaction", 10, "2022-01-03 00:00:00")
    for ts, point in [("2021-10-01", SYD), ("2021-11-12", SYD), ("2021-11-20", MEL),
                      ("2021-12-18", MEL), ("2022-01-01", ADL)]:
        msg(11, ts + " 12:00:00", point)
    msg(20, "2022-01-31 18:00:00", DRW)
    action("reaction", 20, "2022-01-31 18:00:00")
    msg(20, "2022-02-01 07:00:00", DRW)
    action("subscription", 20, "2022-02-01 23:45:00", 20)
    (spark.createDataFrame(list(reversed(rows)), SCHEMA).write
     .partitionBy("date", "event_type").parquet(base + "/input"))


def check(spark, base):
    def read(layer, name):
        return spark.read.parquet("{}/sandbox/{}/{}/as_of_date=2022-02-02".format(base, layer, name))

    events = read("dds", "events")
    users = read("marts", "users")
    zones = read("marts", "zones")
    friends = read("marts", "friends")
    assert users.columns == ["user_id", "act_city", "home_city", "travel_count", "travel_array", "local_time"]
    assert friends.columns == ["user_left", "user_right", "processed_dttm", "zone_id", "local_time"]
    assert zones.columns == ["month", "week", "zone_id", "week_message", "week_reaction",
                             "week_subscription", "week_user", "month_message", "month_reaction",
                             "month_subscription", "month_user"]

    profiles = users.collect()
    by_id = {row.user_id: row for row in profiles}
    assert len(profiles) == len(by_id) == 11
    one = by_id[1]
    assert (one.act_city, one.home_city, one.travel_count) == ("Sydney", "Sydney", 3), one
    assert one.travel_array == ["Sydney", "Melbourne", "Sydney"], one
    assert str(one.local_time) == "2022-02-03 07:00:00", one
    assert by_id[8].home_city is None and by_id[8].travel_count == 1
    assert by_id[11].home_city == "Melbourne" and by_id[11].act_city == "Adelaide"
    assert by_id[10].travel_array == [] and by_id[10].travel_count == 0
    assert by_id[10].local_time is None and by_id[10].act_city is None
    assert by_id[6].act_city == "Sydney" and by_id[7].act_city == "Wollongong"
    assert str(by_id[20].local_time) == "2022-02-02 09:15:00"

    reactions = (events.where("user_id = 1 AND event_type = 'reaction'").orderBy("event_ts")
                 .select("location.city").collect())
    assert [r.city for r in reactions] == ["Sydney", "Melbourne", "Sydney"]
    first = events.where("user_id = 3 AND is_registration").select("location").collect()
    assert len(first) == 1 and first[0].location is None
    assert events.where("event_ts >= timestamp '2022-02-03 00:00:00'").count() == 0

    darwin = zones.where("zone_id = 17").orderBy("month").collect()
    assert len(darwin) == 2, darwin
    for row in darwin:
        assert str(row.week) == "2022-01-31"
        assert (row.week_message, row.week_reaction, row.week_subscription, row.week_user) == (2, 1, 1, 1)
    assert [(str(r.month), r.month_message, r.month_reaction, r.month_subscription, r.month_user)
            for r in darwin] == [("2022-01-01", 1, 1, 0, 1), ("2022-02-01", 1, 0, 1, 0)]
    assert zones.groupBy("month", "week", "zone_id").count().where(F.col("count") > 1).count() == 0

    pairs = friends.orderBy("user_left", "user_right").collect()
    assert [(p.user_left, p.user_right, p.zone_id) for p in pairs] == [(1, 2, 1), (6, 7, 1)], pairs
    for pair in pairs:
        assert str(pair.processed_dttm) == "2022-02-03 00:00:00"
        assert str(pair.local_time) == "2022-02-03 11:00:00"
    print("PASS: 11 users, calendar totals, as-of locations, 2 unique nearby pairs.")


if __name__ == "__main__":
    operation, root = sys.argv[1:]
    spark = session("example_" + operation)
    try:
        {"create": create, "check": check}[operation](spark, root)
    finally:
        spark.stop()
