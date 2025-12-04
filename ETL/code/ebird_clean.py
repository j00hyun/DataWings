from pyspark.sql import SparkSession, functions as F
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="ebird etl (parquet, select columns)")
    p.add_argument("--input", required=True,
                   help="Input path (single txt file or wildcard)")
    p.add_argument("--output", required=True,
                   help="Output path (parquet folder)")
    p.add_argument("--start-year", type=int, default=2020,
                   help="Minimum year to keep (inclusive)")
    p.add_argument("--end-year", type=int, default=2024,
                   help="Maximum year to keep (inclusive)")
    return p.parse_args()


def create_spark():
    spark = (
        SparkSession.builder
        .appName("ebird_etl_parquet_selected_columns")
        .getOrCreate()
    )
    return spark


def read_raw_txt(spark, input_path):
    df = (
        spark.read
        .option("header", "true")
        .option("delimiter", "\t")
        .option("quote", '"')
        .option("escape", '"')
        .csv(input_path)
    )
    return df

# handle missing columns
def col_rename(df):
    for c in df.columns:
        new_c = c.strip().replace(" ", "_").lower()
        if new_c != c:
            df = df.withColumnRenamed(c, new_c)
    return df

# change types
def type_newCol(df):
    df = (
        df
        .withColumn("latitude", F.col("latitude").cast("double"))
        .withColumn("longitude", F.col("longitude").cast("double"))
        .withColumn("country", F.trim(F.col("country")))
        .withColumn("state", F.trim(F.col("state")))
        .withColumn("county", F.trim(F.col("county")))
        .withColumn(
            "observation_date",
            F.to_date(F.col("observation_date"), "yyyy-MM-dd")
        )
    )

    # create new columns needed
    df = (
        df
        .withColumn("uid", F.expr("uuid()"))
        .withColumn("year", F.year(F.col("observation_date")))
        .withColumn("month", F.month(F.col("observation_date")))
        .withColumn("week", F.weekofyear(F.col("observation_date")))
    )

    return df


def filter_by_year(df, start_year, end_year):
    df = df.filter((F.col("year") >= start_year) & (F.col("year") <= end_year))
    return df

# final  columns
def final_columns(df):
    keep_cols = [
        "uid",

        "taxon_concept_id",
        "category",
        "common_name",
        "scientific_name",
        "subspecies_common_name",
        "subspecies_scientific_name",

        "observation_count",
        "observation_date",
        "year",
        "month",
        "week",
        "sampling_event_identifier",

        "latitude",
        "longitude",
        "country",
        "state", 
        "county",
    ]

    existing_cols = [c for c in keep_cols if c in df.columns]
    df_out = df.select(*existing_cols)
    return df_out

# prquet
def write_parquet(df, output_path):
    (
        df
        .repartition("year")
        .write
        .mode("overwrite")
        .partitionBy("year") 
        .parquet(output_path)
    )


def main():
    args = parse_args()
    spark = create_spark()

    df_raw = read_raw_txt(spark, args.input)
    
    input_count = df_raw.count()
    print(f"Number of input rows: {input_count}")

    df_norm = col_rename(df_raw)

    df_typed = type_newCol(df_norm)

    df_filtered = filter_by_year(df_typed, args.start_year, args.end_year)
    filtered_count = df_filtered.count()
    print(f"Number of filtered rows: {filtered_count}")

    df_out = final_columns(df_filtered)
    output_count = df_out.count()
    print(f"Number of output rows: {output_count}")

    # print sample row
    df_out.show(5, truncate=False)

    write_parquet(df_out, args.output)

    print("Finished writing Parquet to", args.output)

    spark.stop()


if __name__ == "__main__":
    main()
