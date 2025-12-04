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
    
    df = df.withColumn(
    "observation_count",
    F.when(F.col("observation_count") == "X", F.lit(1))        # change X to 1
     .otherwise(F.expr("try_cast(observation_count AS INT)"))  # other values to numbers
     )

    weekly = (
        df.groupBy("year", "month","week", "country", "state", "county")
          .agg(
              # how many total observation in this week this county
              F.sum("observation_count").alias("total_obs"),

              # how many record are reported in this week this county
              F.count("*").alias("num_records"),

              # how many different day have records
              F.countDistinct("observation_date").alias("num_days"),

              # median latitude and longitude
              F.percentile_approx("latitude", 0.5).alias("median_latitude"),
              F.percentile_approx("longitude", 0.5).alias("median_longitude")
          )
          
          # average observation counts
          .withColumn(
              "avg_daily_obs",
              F.when(F.col("num_days") > 0,
                     F.col("total_obs") / F.col("num_days"))
               .otherwise(F.lit(None))
          )
          .orderBy("year", "month","week", "country", "state", "county")
    )
    print(f"Number of output rows: {weekly.count()}")

    weekly.write.mode("overwrite").parquet(args.output)

    spark.stop()


if __name__ == "__main__":
    main()
