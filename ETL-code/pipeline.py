import json
import subprocess
from pathlib import Path

#to run this file: python3 pipeline.py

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

    paths = cfg["paths"]
    ebird_raw = paths["ebird_raw"]
    oni_raw = paths["oni_raw"]
    ebird_clean = paths["ebird_clean"]
    oni_clean = paths["oni_clean"]
    ebird_monthly = paths["ebird_monthly"]
    final_output = paths["final_output"]
    
    print("\n step 1/4: cleaning oni")
    run(
        f"spark-submit ONI_clean.py "
        f"--input {oni_raw} "
        f"--output {oni_clean} "
        f"--start-year {year_start} --end-year {year_end}"
    )
    
    print("\n step 2&3/4: cleaning bird")
    for sp in species_list:
        for country in countries:
            print(f"\n Cleaning eBird ({sp.upper()} - {country.upper()})")
            raw_txt_path = f"{ebird_raw}/{sp}_{country}.txt"
            clean_out = f"{ebird_clean}/{sp}/{country}"
            agg_out = f"{ebird_monthly}/{sp}/{country}"

            run(
                f"spark-submit ebird_clean.py "
                f"--input '{raw_txt_path}' "
                f"--output {clean_out} "
                f"--start-year {year_start} "
                f"--end-year {year_end}"
            )

            # aggregation
            print(f"\n aggregation eBird ({sp.upper()} - {country.upper()})")
            run(
                f"spark-submit ebird_monthly_agg.py "
                f"--input {clean_out} "
                f"--output {agg_out}"
            )

        # join ebird + ONI (per species, joining all countries)
        print("\n step 4/4: join ebird and oni")
        species_agg_dir = f"{ebird_monthly}/{sp}"
        final_out_species = f"{final_output}/{sp}"
        
        run(
            f"spark-submit join_ebird_oni.py "
            f"--input-ebird {species_agg_dir} "
            f"--input-oni {oni_clean} "
            f"--output {final_out_species}"
        )

    print("Pipeline finished")


if __name__ == "__main__":
    main()
