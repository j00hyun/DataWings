from pyspark.sql import SparkSession, functions as F
# to run spark-submit test_unusual_dashboard.py
# check for any unusual data detected in the dashboard

spark = SparkSession.builder.appName("check_unusual").getOrCreate()

raw_path = "sample-gowwar_US.txt"

df = (
        spark.read
        .option("header", "true")
        .option("delimiter", "\t")
        .option("quote", '"')
        .option("escape", '"')
        .csv(raw_path)
    )

# month column
df = df.withColumn("month", F.month(F.to_date(F.col("`OBSERVATION DATE`"))))

# distinct state names
df.select("STATE").distinct().show(80, False)


print("Count Indiana July raw rows ")
print(
    df.filter(
        (F.col("STATE") == "Indiana") &
        (F.col("month") == 7)
    ).count()
)


print("Any indiana row")
print(
    df.filter(
        (F.col("STATE") == "Indiana")
    ).count()
)

print("Count Ohio July raw rows")
print(
    df.filter(
        (F.col("STATE") == "Ohio") &
        (F.col("month") == 7)
    ).count()
)

print("Any Ohio row")
print(
    df.filter(
        (F.col("STATE") == "Ohio")
    ).count()
)

print("Show sample records")
df.filter(
    ((F.col("STATE") == "Indiana") | (F.col("STATE") == "Ohio")) &
    (F.col("month") == 7)
).select(
    F.col("`OBSERVATION DATE`"),
    "STATE",
    "COUNTY",
    F.col("`OBSERVATION COUNT`")
).show(50, False)

spark.stop()
