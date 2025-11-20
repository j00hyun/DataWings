from pyspark.sql import SparkSession, functions as F
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="Ebird monthly aggregation")
    p.add_argument("--input", required=True, help="Path for ebird clean file")
    p.add_argument("--output", required=True, help="Output path for Ebird monthly aggregation")
    return p.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("Ebird_monthly_aggregation")
        .getOrCreate()
    )
    df = spark.read.parquet(args.input)
    df = df.withColumn(
        "OBSERVATION_COUNT",
        F.col("OBSERVATION_COUNT").cast("int")
    )
    
    # agregate on monthly and state basis
    monthly = (
        df.groupBy("YEAR", "MONTH", "COUNTRY", "STATE_PROVINCE")
          .agg(
              F.sum("OBSERVATION_COUNT").alias("total_obs"),
              F.count("*").alias("num_records")
          )
          .orderBy("YEAR", "MONTH", "COUNTRY", "STATE_PROVINCE")
    )
    
    # write output
    monthly.write.mode("overwrite").parquet(args.output)

    spark.stop()


if __name__ == "__main__":
    main()
