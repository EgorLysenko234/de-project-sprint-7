"""Shared paths, Spark settings and geographic calculations for the three marts."""

import argparse
import logging
from dataclasses import dataclass
from datetime import date, datetime, timezone

from pyspark.sql import SparkSession, functions as F


EARTH_RADIUS_KM = 6371.0
DEFAULT_EVENTS = "/user/master/data/geo/events"
LOG = logging.getLogger("sprint7")


@dataclass(frozen=True)
class Snapshot:
    base: str
    area: str
    as_of: date

    def path(self, layer, dataset):
        return "{}/{}/{}/{}/as_of_date={}".format(
            self.base.rstrip("/"), self.area, layer, dataset, self.as_of.isoformat()
        )

    @property
    def events(self):
        return self.path("dds", "events")

    @property
    def geo(self):
        return self.base.rstrip("/") + "/reference/geo.csv"


def arguments(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--base", required=True, help="Project directory in HDFS")
    parser.add_argument("--area", choices=["sandbox", "prod"], default="sandbox")
    parser.add_argument("--as-of", type=date.fromisoformat, required=True,
                        help="Include events through this UTC date (YYYY-MM-DD)")
    return parser


def session(name):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return (SparkSession.builder.appName("sprint7_" + name)
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())


def distance_km(lat1, lon1, lat2, lon2):
    """Great-circle distance for non-null degrees, using Spark SQL expressions."""
    phi1, phi2 = F.radians(lat1), F.radians(lat2)
    dphi = phi2 - phi1
    dlambda = F.radians(lon2 - lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(phi1) * F.cos(phi2) * F.sin(dlambda / 2) ** 2
    # Roundoff near the antipodes can put the argument slightly outside [0, 1].
    a = F.greatest(F.lit(0.0), F.least(F.lit(1.0), a))
    return 2 * EARTH_RADIUS_KM * F.asin(F.sqrt(a))


def valid_point(lat, lon):
    return lat.between(-90.0, 90.0) & lon.between(-180.0, 180.0)


def utc_instant(value):
    """Accept an ISO instant with offset, or assume UTC for a naive value."""
    instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if instant.tzinfo is None:
        instant = instant.replace(tzinfo=timezone.utc)
    return instant.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")


def write_snapshot(frame, path):
    LOG.info("Writing Parquet to %s", path)
    frame.write.mode("overwrite").option("compression", "snappy").parquet(path)


def run_mart(name, transform, with_clock=False):
    parser = arguments("Build the " + name + " mart")
    if with_clock:
        parser.add_argument("--processed-at", type=utc_instant,
                            help="UTC calculation time (defaults to Spark query time)")
    args = parser.parse_args()
    snapshot = Snapshot(args.base, args.area, args.as_of)
    spark = session(name)
    try:
        events = spark.read.parquet(snapshot.events)
        if with_clock:
            clock = (F.lit(args.processed_at).cast("timestamp") if args.processed_at
                     else F.current_timestamp())
            result = transform(events, clock)
        else:
            result = transform(events)
        write_snapshot(result, snapshot.path("marts", name))
    finally:
        spark.stop()
