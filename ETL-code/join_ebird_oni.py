from pyspark.sql import SparkSession, functions as F, types as T
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="Ebird monthly aggregation")
    p.add_argument("--input_ebird_CA", required=True, help="Path for ebird monthly aggregation files")
    p.add_argument("--input_ebird_US", required=True, help="Path for ebird monthly aggregation files")
    p.add_argument("--input_oni", required=True, help="Path for oni clean csv file")
    p.add_argument("--output", required=True, help="Output path for final csv file")
    return p.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("Join_ebird_oni")
        .getOrCreate()
    )
    
    ebird_CA = spark.read.parquet(args.input_ebird_CA)
    ebird_US = spark.read.parquet(args.input_ebird_US)
    
    ebird = ebird_CA.unionByName(ebird_US)
    
    # read ONI csv file
    oni_schema = T.StructType([
        T.StructField("Year", T.IntegerType(), True),
        T.StructField("month", T.IntegerType(), True),
        T.StructField("month_name", T.StringType(), True),
        T.StructField("oni", T.DoubleType(), True),
        T.StructField("enso_phase", T.StringType(), True),
    ])
    
    oni = (
        spark.read
            .option("header", "true")
            .schema(oni_schema)
            .csv(args.input_oni)
            .withColumnRenamed("Year", "YEAR")
            .withColumnRenamed("month", "MONTH")
    )
    
    final = (
        ebird.join(oni, on=["YEAR", "MONTH"], how="left")
             .orderBy("YEAR", "MONTH", "COUNTRY", "STATE_PROVINCE")
    )
    
    final = final.select(
    "YEAR",
    "MONTH",
    "COUNTRY",
    "STATE_PROVINCE",
    "total_obs",
    "oni",
    "enso_phase"
    )
    
    (
        final.coalesce(1)  # only one CSV, the dataset is gonna be small
             .write
             .mode("overwrite")
             .option("header", "true")
             .csv(args.output)
    )

    spark.stop()


if __name__ == "__main__":
    main()
