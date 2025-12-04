from pyspark.sql import SparkSession, functions as F
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="join ebird weekly aggregation with oni")
    p.add_argument("--input-ebird", required=True, help="path for ebird weekly aggregation (species level, containing all countries)")
    p.add_argument("--input-oni", required=True, help="path for oni monthly csv")
    p.add_argument("--output", required=True, help="output path for final csv file")
    return p.parse_args()

def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("join_weekly_ebird_oni")
        .getOrCreate()
    )
    
    # Read all child directories within the each specie folder
    input_path = f"{args.input_ebird.rstrip('/')}/*"
    ebird = spark.read.parquet(input_path)
    print(f"Number of input ebird rows: {ebird.count()}")

    #ensure types of oni
    oni = (
        spark.read
        .option("header", "true")
        .csv(args.input_oni)
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("month", F.col("month").cast("int"))
        .withColumn("oni", F.col("oni").cast("double"))
    )
    print(f"Number of input oni rows: {oni.count()}")

    # join with ebird
    final = (
        ebird.join(oni, on=["year", "month"], how="left")
             .orderBy("year", "month", "week","country", "state", "county")
    )
    print(f"Number of output rows: {final.count()}")

    # final dataset
    final = final.select(
        "year",
        "month",
        "week",
        "country",
        "state",
        "county",
        "total_obs",
        "avg_daily_obs",
        "median_latitude",
        "median_longitude",
        "oni",
        "enso_phase"
    )
    
    # weekly datasets are bigger than month
    # removed the constrints for one one final datasets for easier manipulation
    (
        final.write
             .mode("overwrite")
             .option("header", "true")
             .csv(args.output)
    )

    spark.stop()


if __name__ == "__main__":
    main()
