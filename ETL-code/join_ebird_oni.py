from pyspark.sql import SparkSession, functions as F
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="join ebird monthly aggregation with oni")
    p.add_argument("--input-ebird-ca", required=True, help="path for ebird monthly aggregation (CA)")
    p.add_argument("--input-ebird-us", required=True, help="path for ebird monthly aggregation (US)")
    p.add_argument("--input-oni", required=True, help="path for oni monthly csv")
    p.add_argument("--output", required=True, help="output path for final csv file")
    return p.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("join_ebird_oni")
        .getOrCreate()
    )
    

    ebird_ca = spark.read.parquet(args.input_ebird_ca)
    ebird_us = spark.read.parquet(args.input_ebird_us)

    ebird = ebird_ca.unionByName(ebird_us)

    oni = (
        spark.read
        .option("header", "true")
        .csv(args.input_oni)
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("month", F.col("month").cast("int"))
        .withColumn("oni", F.col("oni").cast("double"))
    )

    final = (
        ebird.join(oni, on=["year", "month"], how="left")
             .orderBy("year", "month", "country", "state", "county")
    )

    final = final.select(
        "year",
        "month",
        "country",
        "state",
        "county",
        "total_obs",
        "avg_daily_obs",
        "avg_latitude",
        "avg_longitude",
        "oni",
        "enso_phase"
    )
    
    (
        final.coalesce(1)       # small dataset -> one file
             .write
             .mode("overwrite")
             .option("header", "true")
             .csv(args.output)
    )

    spark.stop()


if __name__ == "__main__":
    main()
