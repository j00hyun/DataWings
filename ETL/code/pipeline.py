import json
import subprocess

# to run this file: python3 pipeline.py

def run(cmd):
    print(f"\n=== Running: {cmd} ===")
    subprocess.run(cmd, shell=True, check=True)

def main():
    # load config.json file
    with open("config.json") as f:
        cfg = json.load(f)

    species_list = cfg["species"]
    countries = cfg["countries"]
    year_start = cfg["years"]["start"]
    year_end = cfg["years"]["end"]

    # choose aggregation mode: "monthly" or "weekly"
    aggregation = cfg.get("aggregation", "monthly").lower()
    if aggregation not in ("monthly", "weekly"):
        raise ValueError(f"Unsupported aggregation mode: {aggregation}")

    print(f"\nAggregation mode: {aggregation.upper()}")

    paths = cfg["paths"]
    ebird_raw = paths["ebird_raw"]
    oni_raw = paths["oni_raw"]
    ebird_clean = paths["ebird_clean"]
    oni_clean = paths["oni_clean"]
    final_output_base = paths["final_output"]
    
    ebird_monthly = paths.get("ebird_monthly")
    ebird_weekly = paths.get("ebird_weekly")

    if aggregation == "monthly" and ebird_monthly is None:
        raise ValueError("paths.ebird_monthly must be set when aggregation='monthly'")
    if aggregation == "weekly" and ebird_weekly is None:
        raise ValueError("paths.ebird_weekly must be set when aggregation='weekly'")

    # step 1: clean ONI (same for weekly & monthly)
    print("\nStep 1/4: cleaning ONI")
    run(
        f"spark-submit ONI_clean.py "
        f"--input {oni_raw} "
        f"--output {oni_clean} "
        f"--start-year {year_start} --end-year {year_end}"
    )

    # step 2 & 3: clean eBird and aggregate (weekly OR monthly)
    for sp in species_list:
        for country in countries:
            print(f"\nStep 2/4: cleaning eBird ({sp.upper()} - {country.upper()})")
            raw_txt_path = f"{ebird_raw}/{sp}_{country}.txt"
            clean_out = f"{ebird_clean}/{sp}/{country}"

            run(
                f"spark-submit ebird_clean.py "
                f"--input '{raw_txt_path}' "
                f"--output {clean_out} "
                f"--start-year {year_start} "
                f"--end-year {year_end}"
            )

            # aggregation choice
            # monthly
            if aggregation == "monthly":
                agg_script = "ebird_monthly_agg.py"
                agg_out = f"{ebird_monthly}/{sp}/{country}"
            else:  # weekly
                agg_script = "ebird_weekly_agg.py"
                agg_out = f"{ebird_weekly}/{sp}/{country}"

            print(
                f"\nStep 3/4: {aggregation} aggregation "
                f"eBird ({sp.upper()} - {country.upper()})"
            )
            run(
                f"spark-submit {agg_script} "
                f"--input {clean_out} "
                f"--output {agg_out}"
            )

        # step 4: join eBird + ONI per species
        print("\nStep 4/4: join eBird and ONI")

        if aggregation == "monthly":
            species_agg_dir = f"{ebird_monthly}/{sp}"
            join_script = "join_monthly_ebird_oni.py"
        else:
            species_agg_dir = f"{ebird_weekly}/{sp}"
            join_script = "join_weekly_ebird_oni.py"

        # put monthly/weekly output under different subfolders
        final_out_species = f"{final_output_base}/{aggregation}/{sp}"

        run(
            f"spark-submit {join_script} "
            f"--input-ebird {species_agg_dir} "
            f"--input-oni {oni_clean} "
            f"--output {final_out_species}"
        )

    print("Pipeline finished")


if __name__ == "__main__":
    main()
