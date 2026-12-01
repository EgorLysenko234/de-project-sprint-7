"""Read the course Parquet, locate outgoing messages and label the event timeline."""

from datetime import date, timedelta

from pyspark.sql import Window, functions as F
from pyspark.sql.types import StructType

from lake import DEFAULT_EVENTS, Snapshot, arguments, distance_km, session, valid_point, write_snapshot


# IANA regions for all 24 city centres in the supplied geo.csv.
REGIONS = {
    "Australia/Sydney": ("Sydney", "Canberra", "Newcastle", "Wollongong", "Maitland"),
    "Australia/Melbourne": ("Melbourne", "Cranbourne", "Geelong", "Ballarat", "Bendigo"),
    "Australia/Brisbane": ("Brisbane", "Gold Coast", "Townsville", "Ipswich", "Cairns",
                           "Toowoomba", "Mackay", "Rockhampton"),
    "Australia/Perth": ("Perth", "Bunbury"),
    "Australia/Adelaide": ("Adelaide",),
    "Australia/Hobart": ("Hobart", "Launceston"),
    "Australia/Darwin": ("Darwin",),
}


def coordinate(column):
    return F.regexp_replace(column.cast("string"), ",", ".").cast("double")


def read_cities(spark, path):
    raw = spark.read.options(header=True, sep=";", mode="FAILFAST").csv(path)
    mapping = [F.lit(item) for zone, cities in REGIONS.items()
               for city in cities for item in (city, zone)]
    cities = raw.select(
        F.col("id").cast("long").alias("zone_id"), F.trim("city").alias("city"),
        coordinate(F.col("lat")).alias("city_lat"), coordinate(F.col("lng")).alias("city_lon"),
    ).withColumn("timezone", F.create_map(*mapping)[F.col("city")])
    valid = valid_point(F.col("city_lat"), F.col("city_lon")) & F.col("timezone").isNotNull()
    stats = cities.agg(
        F.count("*").alias("total"), F.countDistinct("zone_id").alias("ids"),
        F.countDistinct("city").alias("names"), F.count(F.when(valid, 1)).alias("valid"),
    ).first()
    if not stats.total or any(n != stats.total for n in (stats.ids, stats.names, stats.valid)):
        raise ValueError("Check geo.csv: unique id/city, valid lat/lng and a REGIONS entry "
                         "are required for every city. Counts: {}".format(stats.asDict()))
    return cities


def normalize(raw, as_of, history_start=None):
    """Project the course schema to one actor and UTC timestamp for each event."""
    available = set(raw.columns)
    if "event" in available and isinstance(raw.schema["event"].dataType, StructType):
        available.update("event." + name for name in raw.schema["event"].dataType.fieldNames())

    def field(*names, dtype="string", required=False):
        found = [F.col(name).cast(dtype) for name in names if name in available]
        if found:
            return F.coalesce(*found)
        if required:
            raise ValueError("Source schema lacks any of {}. Found {}".format(names, sorted(available)))
        return F.lit(None).cast(dtype)

    end = as_of + timedelta(days=1)
    if "date" in available:
        raw = raw.where(F.col("date") < F.lit(end))
        if history_start:
            raw = raw.where(F.col("date") >= F.lit(history_start))

    kind = field("event_type", required=True)
    message = kind == "message"
    reaction = kind == "reaction"
    subscription = kind == "subscription"
    sender = field("event.message_from", "message_from", dtype="long", required=True)
    reactor = field("event.reaction_from", "reaction_from", dtype="long")
    subscriber = field("event.user", "event.subscription_from", "user", dtype="long")
    actor = F.when(message, sender).when(reaction, reactor).when(subscription, subscriber)
    message_time = field("event.message_ts", "message_ts", dtype="timestamp")
    event_time = field("event.datetime", "datetime", "TIME_UTC", dtype="timestamp")
    direct = message & field("event.message_channel_to", "message_channel_to").isNull()
    lat = coordinate(field("lat", "event.lat", required=True))
    lon = coordinate(field("lon", "lng", "event.lon", "event.lng", required=True))
    events = raw.select(
        kind.alias("event_type"), actor.alias("user_id"),
        F.coalesce(F.when(message, message_time), event_time).alias("event_ts"),
        F.when(message, field("event.message_id", "message_id", dtype="long")).alias("message_id"),
        F.when(direct, field("event.message_to", "message_to", dtype="long")).alias("peer_id"),
        F.when(subscription, field("event.subscription_channel", "subscription_channel")).alias("channel_id"),
        F.when(message, lat).alias("lat"), F.when(message, lon).alias("lon"),
    ).where(F.col("user_id").isNotNull() & (F.col("event_ts") < F.lit(end).cast("timestamp")))
    if history_start:
        events = events.where(F.col("event_ts") >= F.lit(history_start).cast("timestamp"))
    return events


def locate_messages(events, cities):
    points = events.where(valid_point(F.col("lat"), F.col("lon"))).select("lat", "lon").distinct()
    candidates = points.crossJoin(F.broadcast(cities))
    distance = distance_km(F.col("lat"), F.col("lon"), F.col("city_lat"), F.col("city_lon"))
    # min(struct) breaks an equal-distance tie by the smaller city id.
    nearest = candidates.groupBy("lat", "lon").agg(
        F.min(F.struct(distance.alias("km"), "zone_id", "city", "timezone")).alias("nearest")
    )
    fixes = nearest.select("lat", "lon", F.struct(
        "lat", "lon", "nearest.zone_id", "nearest.city", "nearest.timezone"
    ).alias("fix"))
    return events.join(fixes, ["lat", "lon"], "left")


def label_timeline(events):
    message = F.col("event_type") == "message"
    # All messages at time t are available to reactions and subscriptions at time t.
    history = Window.partitionBy("user_id").orderBy(
        "event_ts", F.when(message, 0).otherwise(1), "message_id", "lat", "lon", "peer_id"
    ).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    message_number = F.sum(F.when(message, 1).otherwise(0)).over(history)
    return events.select(
        "user_id", "event_type", "event_ts", "message_id", "peer_id", "channel_id",
        F.col("fix").isNotNull().alias("has_fix"),
        F.last("fix", ignorenulls=True).over(history).alias("location"),
        (message & (message_number == 1)).alias("is_registration"),
    )


def read_source(spark, path, as_of, history_start):
    reader = spark.read.option("mergeSchema", "true")
    if not history_start:
        return reader.parquet(path)

    # Spark discovers files before it can apply a DataFrame partition filter.
    # Limit discovery to the requested days when the source has date directories.
    jvm = spark.sparkContext._jvm
    source = jvm.org.apache.hadoop.fs.Path(path)
    fs = source.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    partitions = {entry.getPath().getName(): entry.getPath().toString()
                  for entry in fs.listStatus(source)
                  if entry.isDirectory() and entry.getPath().getName().startswith("date=")}
    if not partitions:
        return reader.parquet(path)
    low, high = "date=" + history_start.isoformat(), "date=" + as_of.isoformat()
    selected = [partitions[name] for name in sorted(partitions) if low <= name <= high]
    if not selected:
        raise ValueError("No date partitions in the selected sandbox interval")
    return reader.option("basePath", path).parquet(*selected)


def main():
    parser = arguments("Prepare the geocoded event history")
    parser.add_argument("--events", default=DEFAULT_EVENTS)
    parser.add_argument("--geo", help="Defaults to BASE/reference/geo.csv")
    parser.add_argument("--history-start", type=date.fromisoformat,
                        help="First included UTC date for a limited sandbox run")
    args = parser.parse_args()
    if args.history_start and (args.area != "sandbox" or args.history_start > args.as_of):
        parser.error("--history-start requires sandbox and must be on or before --as-of")
    snapshot = Snapshot(args.base, args.area, args.as_of)
    spark = session("prepare_events")
    try:
        cities = read_cities(spark, args.geo or snapshot.geo)
        raw = read_source(spark, args.events, args.as_of, args.history_start)
        events = normalize(raw, args.as_of, args.history_start)
        if not events.take(1):
            raise ValueError("No supported events with a user and a UTC timestamp in the selected "
                             "range. Check the source partitions and printSchema().")
        write_snapshot(label_timeline(locate_messages(events, cities)), snapshot.events)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
