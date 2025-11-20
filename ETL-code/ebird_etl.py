from pyspark.sql import SparkSession, functions as F
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="eBird ETL(Parquet,select columns)")
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    return p.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("EbirdETL_Parquet_SelectedColumns")
        .getOrCreate()
    )
    
    # Read raw data - txt file with tab
    df = (
        spark.read
        .option("header", "true")
        .option("delimiter", "\t")
        .option("quote", '"')
        .option("escape", '"')
        .csv(args.input)
    )
    
    # remove all space between column names
    for c in df.columns:
        new_c = c.strip().replace(" ", "_")
        if new_c != c:
            df = df.withColumnRenamed(c, new_c)

    # Change type for existing columns
    df = (
        df
        .withColumn("LATITUDE", F.col("LATITUDE").cast("double"))
        .withColumn("LONGITUDE", F.col("LONGITUDE").cast("double"))
        .withColumn("COUNTRY", F.trim(F.col("COUNTRY")))
        .withColumn("STATE_PROVINCE", F.trim(F.col("STATE")))
        .withColumn("COUNTY", F.trim(F.col("COUNTY")))
        .withColumn("OBSERVATION_DATE", F.to_date(F.col("OBSERVATION_DATE"), "yyyy-MM-dd"))
    )


    # Create new columns
    df = (
        df
        .withColumn("UID", F.expr("uuid()"))  
        .withColumn("YEAR", F.year(F.col("OBSERVATION_DATE")))
        .withColumn("MONTH", F.month(F.col("OBSERVATION_DATE")))
        .withColumn("WEEK", F.weekofyear(F.col("OBSERVATION_DATE")))
    )

    # Keep records only from 2020-2024
    df = df.filter((F.col("YEAR") >= 2020) & (F.col("YEAR") <= 2024))
    

    # Final column list
    keep_cols = [
        # Primary key
        "UID",

        # Species taxonomy
        "TAXON_CONCEPT_ID",
        "CATEGORY",
        "COMMON_NAME",
        "SCIENTIFIC_NAME",
        "SUBSPECIES_COMMON_NAME",
        "SUBSPECIES_SCIENTIFIC_NAME",

        # Observation info
        "OBSERVATION_COUNT",
        "OBSERVATION_DATE", 
        "YEAR",
        "MONTH",
        "WEEK",
        "SAMPLING_EVENT_IDENTIFIER",

        # Location
        "LATITUDE",
        "LONGITUDE",
        "COUNTRY",
        "STATE_PROVINCE",
        "COUNTY"
    ]

    # Handle missing columns
    existing_cols = [c for c in keep_cols if c in df.columns]
    df_out = df.select(*existing_cols)

    # Sample rows
    df_out.show(5, truncate=False)

    # Parquet and partitioned by (year,month)
    (df_out
        .repartition("YEAR", "MONTH") 
        .write
        .mode("overwrite")
        .parquet(args.output)
    )

    print(f"Finished writing Parquet to {args.output}")

    spark.stop()


if __name__ == "__main__":
    main()

