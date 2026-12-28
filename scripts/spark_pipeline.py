"""Activity 2.3. Build date-partitioned Silver and Gold directly from landing."""
import argparse
import csv
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def read_files(spark, landing, snapshots, filename):
    paths = [str(landing / folder / filename) for folder in snapshots]
    reader = spark.read.option("mode", "FAILFAST")
    if filename.endswith(".csv"):
        df = reader.option("header", True).option("inferSchema", False).csv(paths)
    else:
        df = reader.option("multiLine", True).json(paths)
    # Every input path ends in /YYYY-MM-DD/<run_id>/<filename>.
    parts = F.split(F.input_file_name(), "/")
    return (df.withColumn("batch_date", F.to_date(F.element_at(parts, -3)))
              .withColumn("run_id", F.element_at(parts, -2)))


def clean_text(col):
    value = F.trim(F.col(col))
    return F.when(value != "", value)


def integer(col):
    text = F.trim(F.col(col))
    return F.when(text.rlike("^[0-9]+$"), text.try_cast("int"))


def timestamp(col):
    text = F.regexp_replace(F.trim(F.col(col)), r"^(\d{2})/(\d{2})/(\d{4}) ", "$3-$2-$1 ")
    pattern = r"^\d{4}-\d{2}-\d{2}[ T]([01]\d|2[0-3]):[0-5]\d:[0-5]\d$"
    return F.when(text.rlike(pattern), F.try_to_timestamp(text))


def unique_reference(df, key, fields):
    # Merge identical copies. Exclude IDs with multiple valid versions on one day.
    cols = ["batch_date", key]
    return (df.where(F.col(key).isNotNull()).select(*cols, *fields).distinct()
              .groupBy(*cols).agg(F.count("*").alias("versions"),
                                  *[F.max(c).alias(c) for c in fields])
              .where("versions = 1").drop("versions"))


def clean_journeys(journeys, routes, vehicles):
    routes = routes.select("batch_date", F.upper(clean_text("route_id")).alias("route_id"),
                           clean_text("route_name").alias("route_name"),
                           clean_text("service_area").alias("service_area"))
    routes = unique_reference(routes, "route_id", ["route_name", "service_area"])
    vehicles = vehicles.select("batch_date", F.upper(clean_text("vehicle_id")).alias("vehicle_id"),
                               integer("capacity").alias("capacity")).where("capacity > 0")
    vehicles = unique_reference(vehicles, "vehicle_id", ["capacity"])

    # Select only the data needed for reporting and lineage. Omit driver IDs and GPS.
    typed = journeys.select(
        "batch_date", "run_id",
        *[F.upper(clean_text(c)).alias(c) for c in ("journey_id", "route_id", "vehicle_id")],
        F.lower(clean_text("status")).alias("status"),
        timestamp("scheduled_departure").alias("scheduled_departure"),
        timestamp("actual_departure").alias("actual_departure"),
        integer("passenger_count").alias("passenger_count")
    ).where("journey_id is not null")

    # Count distinct structs so NULL and a known value are different versions.
    # A conflict in a measurement only invalidates that measurement.
    keys = ["batch_date", "route_id", "scheduled_departure", "status"]
    grouped = typed.groupBy("journey_id").agg(
        F.countDistinct(F.struct(*keys)).alias("versions"),
        F.countDistinct(F.struct("vehicle_id")).alias("vehicle_versions"),
        *[F.max(c).alias(c) for c in keys + ["run_id", "vehicle_id"]],
        *[F.when(F.countDistinct(F.struct(c)) == 1, F.max(c)).alias(c)
          for c in ("actual_departure", "passenger_count")]
    )
    eligible = grouped.where("""
        versions = 1 AND scheduled_departure IS NOT NULL
        AND (status = 'cancelled' OR (status = 'operated' AND vehicle_versions = 1))
    """)
    matched = (eligible.join(routes, ["batch_date", "route_id"], "inner")
               .join(vehicles, ["batch_date", "vehicle_id"], "left")
               .where("status = 'cancelled' OR capacity IS NOT NULL"))

    operated = F.col("status") == "operated"
    count = F.col("passenger_count")
    checked = (matched.withColumn("vehicle_id", F.when(F.col("capacity").isNotNull(), F.col("vehicle_id")))
               .withColumn("passenger_count", F.when(operated & count.between(0, F.col("capacity")), count))
               .withColumn("actual_departure", F.when(operated, F.col("actual_departure"))))
    minutes = (F.unix_seconds("actual_departure") - F.unix_seconds("scheduled_departure")) / 60.0
    return checked.select(
        F.to_date("scheduled_departure").alias("business_date"),
        "journey_id", "route_id", "route_name", "service_area", "vehicle_id", "status",
        "scheduled_departure", "actual_departure", "passenger_count",
        F.col("passenger_count").isNotNull().alias("is_valid_passenger_count"),
        F.col("actual_departure").isNotNull().alias("is_valid_delay"),
        # Guard NULL first. An early departure is a valid zero, a missing time is unknown.
        F.when(F.col("actual_departure").isNotNull(), F.greatest(F.lit(0.0), minutes)).alias("delay_minutes"),
        "batch_date", "run_id"
    )


def summarize(silver):
    operated = F.col("status") == "operated"
    observed = F.when(operated & F.col("is_valid_passenger_count"), F.col("passenger_count"))
    delay = F.when(operated & F.col("is_valid_delay"), F.col("delay_minutes"))
    daily = silver.groupBy("business_date", "route_id", "route_name", "service_area").agg(
        F.count(F.when(operated, 1)).alias("operated_journeys"),
        F.sum(observed).alias("total_passengers"),
        F.coalesce(F.sum(delay), F.lit(0.0)).alias("total_delay_minutes"),
        F.count(delay).alias("valid_delay_count"),
        F.avg(delay).alias("avg_delay_minutes")
    )
    return daily.withColumn("total_passengers",
        F.when(F.col("operated_journeys") == 0, 0).otherwise(F.col("total_passengers")))


def save_summary(df, path):
    # Only small reporting results are collected. Both datasets stay in Parquet.
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        writer.writerows(df.collect())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--landing", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--snapshots", nargs="+", required=True, help="YYYY-MM-DD/UUID paths")
    args = parser.parse_args()
    if len({s.split('/')[0] for s in args.snapshots}) != len(args.snapshots):
        parser.error("Select only one snapshot per business date.")
    spark = (SparkSession.builder.appName("Transit daily performance")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        def read(name):
            return read_files(spark, args.landing, args.snapshots, name)

        silver = clean_journeys(read("journeys.csv"), read("routes.json"), read("vehicles.csv"))
        for name in ("silver", "gold"):
            output = str(args.output / name)
            frame = silver if name == "silver" else summarize(silver)
            frame.write.mode("errorifexists").partitionBy("business_date").parquet(output)
            # Gold is calculated from the persisted Silver data.
            saved = spark.read.parquet(output)
            if name == "silver":
                silver = saved
            else:
                gold = saved
        counts = silver.groupBy("business_date").agg(
            F.count("*").alias("rows"), F.countDistinct("journey_id").alias("unique_ids")
        ).orderBy("business_date")
        save_summary(counts, args.output / "silver_counts.csv")
        save_summary(gold.orderBy("business_date", "route_id"), args.output / "gold_summary.csv")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
