from pyspark.sql import SparkSession, functions as F
import argparse

def parse_args():
    p = argparse.ArgumentParser(description="oni monthly etl")
    p.add_argument("--input", required=True, help="path to oni csv file")
    p.add_argument("--output", required=True, help="output path for monthly oni dataset")
    p.add_argument("--start-year", type=int, default=2020,
                   help="minimum year to keep (inclusive)")
    p.add_argument("--end-year", type=int, default=2024,
                   help="maximum year to keep (inclusive)")
    return p.parse_args()

def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("ONI_Monthly_ETL")
        .getOrCreate()
    )

    oni_raw = (
        spark.read
            .option("header", True)
            .csv(args.input)
    )
    print(f"Number of input rows: {oni_raw.count()}")

    # Convert year column & remove header repeats
    oni = (
        oni_raw
        .withColumn("year", F.col("Year").cast("int"))
        .filter(F.col("year").isNotNull())
        .filter(
            (F.col("year") >= args.start_year) &
            (F.col("year") <= args.end_year)
        )
    )
    print(f"Number of filtered rows: {oni.count()}")

    # Unpivot
    seasons = ["DJF","JFM","FMA","MAM","AMJ","MJJ","JJA","JAS","ASO","SON","OND","NDJ"]

    stack_expr = "stack(12, " + ", ".join([f"'{s}', {s}" for s in seasons]) + ") as (season, oni)"

    oni_long = (
        oni.select("year", F.expr(stack_expr))
            .withColumn("oni", F.col("oni").cast("double"))
    )

    # change season to the middle month
    oni_long = (
    oni_long
    .withColumn(
        "month",
        F.when(F.col("season") == "DJF", 1)   # Jan
         .when(F.col("season") == "JFM", 2)   # Feb
         .when(F.col("season") == "FMA", 3)   # Mar
         .when(F.col("season") == "MAM", 4)   # Apr
         .when(F.col("season") == "AMJ", 5)   # May
         .when(F.col("season") == "MJJ", 6)   # Jun
         .when(F.col("season") == "JJA", 7)   # Jul
         .when(F.col("season") == "JAS", 8)   # Aug
         .when(F.col("season") == "ASO", 9)   # Sep
         .when(F.col("season") == "SON", 10)  # Oct
         .when(F.col("season") == "OND", 11)  # Nov
         .when(F.col("season") == "NDJ", 12)  # Dec
    )
)


    # ENSO classification
    oni_long = (
        oni_long
        .withColumn(
            "enso_phase",
            F.when(F.col("oni") >= 0.5, "El Nino")
             .when(F.col("oni") <= -0.5, "La Nina")
             .otherwise("Neutral")
        )
    )

    # month name
    month_names = {
        1:"Jan",2:"Feb",3:"Mar",4:"Apr",5:"May",6:"Jun",
        7:"Jul",8:"Aug",9:"Sep",10:"Oct",11:"Nov",12:"Dec"
    }
    
    mapping_expr = F.create_map(*[F.lit(x) for kv in month_names.items() for x in kv])

    
    oni_final = (
        oni_long
        .withColumn("month_name", mapping_expr[F.col("month")])
        .select("year", "month", "month_name", "oni", "enso_phase")
        .orderBy("year", "month")
    )
    print(f"Number of output rows: {oni_final.count()}")

    # show sample rows
    oni_final.show(5, truncate=False)
    
    (
        oni_final
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(args.output)
    )


    spark.stop()


if __name__ == "__main__":
    main()
