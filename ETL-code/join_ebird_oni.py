from pyspark.sql import SparkSession, functions as F
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="join ebird monthly aggregation with oni")
    p.add_argument("--input-ebird", required=True, help="path for ebird monthly aggregation (species level, containing all countries)")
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
    

    # Read all subdirectories (countries) within the species folder
    # The input is expected to be the species root folder (e.g., .../species1)
    # We append "*" to ensure we read all child directories (US, CA, etc.)
    input_path = f"{args.input_ebird.rstrip('/')}/*"
    ebird = spark.read.parquet(input_path)
    print(f"Number of input ebird rows: {ebird.count()}")

    oni = (
        spark.read
        .option("header", "true")
        .csv(args.input_oni)
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("month", F.col("month").cast("int"))
        .withColumn("oni", F.col("oni").cast("double"))
    )
    print(f"Number of input oni rows: {oni.count()}")

    final = (
        ebird.join(oni, on=["year", "month"], how="left")
             .orderBy("year", "month", "country", "state", "county")
    )
    print(f"Number of output rows: {final.count()}")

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
