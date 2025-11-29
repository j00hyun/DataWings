from pyspark.sql import SparkSession, functions as F
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="ebird weekly aggregation by county")
    p.add_argument("--input", required=True, help="path for ebird clean parquet")
    p.add_argument("--output", required=True, help="output path for ebird weekly aggregation")
    return p.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("ebird_weekly_aggregation")
        .getOrCreate()
    )

    df = spark.read.parquet(args.input)
    print(f"Number of input rows: {df.count()}")

    # If observation_count is "X", change it to 1.
    # Otherwise, convert the value to an integer.
    df = df.withColumn(
        "observation_count",
        F.when(F.col("observation_count") == "X", 1)
            .otherwise(F.col("observation_count").cast("int"))
    )

    weekly = (
        df.groupBy("year", "week", "country", "state", "county")
          .agg(
              # total observations in this week for this county
              F.sum("observation_count").alias("total_obs"),

              # total records in this week for this county
              F.count("*").alias("num_records"),

              # how many distinct days in this week have observations
              F.countDistinct("observation_date").alias("num_days"),

              # average latitude and longitude
              F.avg("latitude").alias("avg_latitude"),
              F.avg("longitude").alias("avg_longitude"),
              F.expr("percentile_approx(latitude, 0.5)").alias("median_latitude"),
              F.expr("percentile_approx(longitude, 0.5)").alias("median_longitude"),
        )
          # average daily observation within the week
          .withColumn(
              "avg_daily_obs",
              F.when(
                  F.col("num_days") > 0,
                  F.col("total_obs") / F.col("num_days")
              ).otherwise(F.lit(None))
          )
          .orderBy("year", "week", "country", "state", "county")
    )

    print(f"Number of output rows: {weekly.count()}")

    weekly.write.mode("overwrite").parquet(args.output)

    spark.stop()


if __name__ == "__main__":
    main()
