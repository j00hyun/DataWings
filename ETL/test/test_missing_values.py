from pyspark.sql import SparkSession, functions as F
import argparse
#to run: spark-submit test_missing_values.py --input sample-us-gwwar.parquet

def parse_args():
    p = argparse.ArgumentParser(description="Test missing data causes")
    p.add_argument("--input", required=True, help="path to ebird clean parquet")
    return p.parse_args()

def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("ebird_missing_data_test")
        .getOrCreate()
    )

    df = spark.read.parquet(args.input)

    print("Distinct raw observation_count values")
    df.select("observation_count").distinct().show(50, truncate=False)

    print("Count of rows where observation_count == 'X'")
    print(df.filter(F.col("observation_count") == "X").count())

    # Cast to int
    df_cast = df.withColumn(
        "obs_int",
        F.expr("try_cast(observation_count AS INT)")
    )

    print("Rows that become NULL after cast")
    print(df_cast.filter(F.col("obs_int").isNull()).count())

    # Aggregate like monthly script
    monthly = (
        df_cast.groupBy("year", "month", "country", "state", "county")
              .agg(
                  F.sum("obs_int").alias("total_obs"),
                  F.count("*").alias("num_records"),
                  F.countDistinct("observation_date").alias("num_days")
              )
              .withColumn(
                  "avg_daily_obs",
                  F.when(F.col("num_days") > 0,
                         F.col("total_obs") / F.col("num_days"))
                   .otherwise(F.lit(None))
              )
    )

    total_missing = monthly.filter(F.col("avg_daily_obs").isNull()).count()
    print(f"Total monthly groups with NULL avg_daily_obs: {total_missing} ===")

    missing_zero = monthly.filter(
        (F.col("avg_daily_obs").isNull()) &
        (F.col("total_obs") == 0)
    ).count()

    missing_null = monthly.filter(
        (F.col("avg_daily_obs").isNull()) &
        (F.col("total_obs").isNull())
    ).count()

    print(f"Missing because total_obs == 0 : {missing_zero}")
    print(f"Missing because total_obs == NULL (all X?): {missing_null}")
    print(f"Sum: {missing_zero + missing_null}")

    if total_missing == missing_zero + missing_null:
        print("All missing avg_daily_obs are caused ONLY by case 1 (0) and case 2 (X -> NULL).")
    else:
        print("There are additional causes.")

    spark.stop()

if __name__ == "__main__":
    main()
