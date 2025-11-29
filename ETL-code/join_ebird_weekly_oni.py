from pyspark.sql import SparkSession, functions as F
import argparse


def parse_args():
    p = argparse.ArgumentParser(
        description="join ebird weekly aggregation with monthly ONI (expanded to weekly)"
    )
    p.add_argument(
        "--input-ebird", required=True,
        help="path for ebird weekly aggregation parquet (species level, containing all countries)"
    )
    p.add_argument(
        "--input-oni", required=True,
        help="path for oni monthly csv"
    )
    p.add_argument(
        "--output", required=True,
        help="output path for final weekly csv file"
    )
    return p.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("join_ebird_weekly_oni")
        .getOrCreate()
    )

    # Read all weekly eBird parquet (all countries)
    input_path = f"{args.input_ebird.rstrip('/')}/*/*"
    ebird = spark.read.parquet(input_path)
    print(f"Number of input weekly ebird rows: {ebird.count()}")

    # Read monthly ONI and clean types
    oni_monthly = (
        spark.read
        .option("header", "true")
        .csv(args.input_oni)
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("month", F.col("month").cast("int"))
        .withColumn("oni", F.col("oni").cast("double"))
        .withColumn("enso_phase", F.trim(F.col("enso_phase")))
    )

    print(f"Number of input monthly ONI rows: {oni_monthly.count()}")

    # Expand monthly ONI → weekly ONI
    # (each month value is copied to all weeks in that month)
    # Create a synthetic date (1st day of month)
    oni_with_date = oni_monthly.withColumn(
        "date", F.to_date(
            F.concat_ws("-", F.col("year"), F.col("month"), F.lit("01"))
        )
    )

    # Generate a sequence of 6 weeks for each month (safe upper bound)
    oni_weekly = (
        oni_with_date
        .withColumn("week_offset", F.explode(F.sequence(F.lit(0), F.lit(5))))
        .withColumn("week_date", F.date_add(F.col("date"), F.col("week_offset") * 7))
        .withColumn("week", F.weekofyear(F.col("week_date")))
        .withColumn("week_year", F.year(F.col("week_date")))
        .select(
            F.col("week_year").alias("year"),
            "week",
            "oni",
            "enso_phase"
        )
        .dropDuplicates(["year", "week"])
    )

    print(f"Number of expanded weekly ONI rows: {oni_weekly.count()}")

    # Join weekly eBird with weekly ONI
    final = (
        ebird.join(oni_weekly, on=["year", "week"], how="left")
              .orderBy("year", "week", "country", "state", "county")
    )

    # Fill missing ONI safely
    final = final.fillna({
        "oni": 0.0,
        "enso_phase": "Unknown"
    })

    print(f"Number of output joined rows: {final.count()}")

    # Select final columns
    final = final.select(
        "year",
        "week",
        "country",
        "state",
        "county",
        "total_obs",
        "num_records",
        "num_days",
        "median_latitude",
        "median_longitude",
        "avg_daily_obs",
        "oni",
        "enso_phase"
    )

    # Write as single CSV (directory)
    (
        final.coalesce(1)
             .write
             .mode("overwrite")
             .option("header", "true")
             .csv(args.output)
    )

    spark.stop()


if __name__ == "__main__":
    main()
