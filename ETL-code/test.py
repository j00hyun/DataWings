# end-to-end test for the eBird + ONI pipeline on small test data files
# to run: python3 test.py
# csil:source ~/venvs/spark/bin/activate

import subprocess
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main():
    ebird_txt = "test-ebird.txt"
    oni_csv = "test-oni.csv" 

    out_base = Path("test_outputs")
    out_base.mkdir(exist_ok=True)

    oni_clean = out_base / "oni_clean_test"
    ebird_clean = out_base / "ebird_clean_test"
    ebird_monthly = out_base / "ebird_monthly_test"
    final_out = out_base / "final_test"

    # ONI cleaning
    print("\n=== Running ONI_clean.py ===")
    subprocess.run(
        f"spark-submit ONI_clean.py "
        f"--input {oni_csv} "
        f"--output {oni_clean} "
        f"--start-year 2015 --end-year 2024",
        shell=True,
        check=True
    )

    # eBird cleaning
    print("\n=== Running ebird_clean.py ===")
    subprocess.run(
        f"spark-submit ebird_clean.py "
        f"--input '{ebird_txt}' "
        f"--output {ebird_clean} "
        f"--start-year 2015 --end-year 2024",
        shell=True,
        check=True
    )

    # eBird monthly aggregation
    print("\n=== Running ebird_monthly_agg.py ===")
    subprocess.run(
        f"spark-submit ebird_monthly_agg.py "
        f"--input {ebird_clean} "
        f"--output {ebird_monthly}",
        shell=True,
        check=True
    )

    # Final join (eBird monthly + ONI)
    print("\n=== Running join_ebird_oni.py ===")
    subprocess.run(
        f"spark-submit join_ebird_oni.py "
        f"--input-ebird {ebird_monthly} "
        f"--input-oni {oni_clean} "
        f"--output {final_out}",
        shell=True,
        check=True
    )

    print("\n=== Spark jobs finished. Now running detailed test ===")
    spark = (
        SparkSession.builder
        .appName("ebird_pipeline_test")
        .getOrCreate()
    )

    # Test 1: check ONI_clean: correct monthly label and enso phase
    print("\n[Test 1] Checking ONI_clean")
    oni_df = spark.read.option("header", True).csv(str(oni_clean))

    # 2020-05 should be El Nino (0.6)
    may_2020 = (
        oni_df.filter((F.col("year") == "2020") & (F.col("month") == "5"))
              .select("oni", "enso_phase")
              .head()
    )
    assert may_2020 is not None
    assert abs(float(may_2020["oni"]) - 0.6) < 1e-6
    assert may_2020["enso_phase"] == "El Nino"

    # 2020-01 should be Neutral (0.0)
    jan_2020 = (
        oni_df.filter((F.col("year") == "2020") & (F.col("month") == "1"))
              .select("oni", "enso_phase")
              .head()
    )
    assert jan_2020 is not None
    assert abs(float(jan_2020["oni"]) - 0.0) < 1e-6
    assert jan_2020["enso_phase"] == "Neutral"

    print("[Test 1] Passed.")


    # Test 2: ebird_monthly_agg correctness
    print("\n[Test 2] Checking ebird_monthly_agg")

    monthly_df = spark.read.parquet(str(ebird_monthly))

    def get_row(df, country, state, county, year, month):
        return (
            df.filter(
                (F.col("country") == country) &
                (F.col("state") == state) &
                (F.col("county") == county) &
                (F.col("year") == year) &
                (F.col("month") == month)
            )
            .select(
                "total_obs", "num_days", "avg_daily_obs",
                "median_latitude", "median_longitude"
            )
            .head()
        )

    # Edmonton 2020-05 tes
    row = get_row(monthly_df, "Canada", "Alberta", "Edmonton", 2020, 5)
    assert row is not None
    assert int(row["total_obs"]) == 10
    assert int(row["num_days"]) == 10
    assert abs(float(row["avg_daily_obs"]) - 1.0) < 1e-6
    assert abs(float(row["median_latitude"]) - 53.5) < 1e-6
    assert abs(float(row["median_longitude"]) + 113.5) < 1e-6

    print("[Test 2] Passed.")


    # Test 3: final join validation
    print("\n[Test 3] Checking final joined output")

    final_df = spark.read.option("header", True).csv(str(final_out))

    # row count must match monthly
    monthly_count = monthly_df.count()
    final_count = final_df.count()
    assert final_count == monthly_count

    # ONI mapping for 2020-05
    may_final = final_df.filter((F.col("year") == 2020) & (F.col("month") == 5))
    assert may_final.filter((F.col("oni") != "0.6") & (F.col("oni") != 0.6)).count() == 0
    assert may_final.filter(F.col("enso_phase") != "El Nino").count() == 0

    # Print "Ohio", "Indiana" months
    print("\n[Info] 2020 IN/OH month distribution:")
    (
        final_df.filter((F.col("year") == 2020) & F.col("state").isin("Ohio", "Indiana"))
                .select("state", "county", "month")
                .distinct()
                .orderBy("state", "county", "month")
                .show(20, truncate=False)
    )

    print("\n[Test 3] Passed.")
    print("\n ALL TESTS PASSED!")

    spark.stop()


if __name__ == "__main__":
    main()
