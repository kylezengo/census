"""Download data files from GCS before app startup."""

import os
from google.cloud import storage

BUCKET = os.environ["GCS_BUCKET"]
ACS_YEAR = 2024
DEV_MODE = os.environ.get("DEV_MODE") == "true"

FILES = [
    # ACS year-specific CSVs
    f"c_state_{ACS_YEAR}.csv",
    f"c_dma_{ACS_YEAR}.csv",
    f"c_county_state_{ACS_YEAR}.csv",
    f"c_zcta_dma_{ACS_YEAR}.csv",
    f"c_congressional_district_{ACS_YEAR}.csv",
    f"state_name_{ACS_YEAR}.csv",
    f"c_age_profile_{ACS_YEAR}.csv",
    # Timeseries (all years, no suffix)
    "c_timeseries_state.csv",
    "c_timeseries_county.csv",
    "c_timeseries_state_race.csv",
    "c_timeseries_county_race.csv",
    "c_timeseries_state_age.csv",
    "c_timeseries_county_age.csv",
    # NHGIS decennial censuses 1790-1990 (prepended to the timeseries at load)
    "c_nhgis_state.csv",
    "c_nhgis_county.csv",
    "c_nhgis_state_race.csv",
    "c_nhgis_county_race.csv",
    "c_nhgis_state_age.csv",
    "c_nhgis_county_age.csv",
    # Census 2000 long form (prepended to the timeseries at load)
    "c_census2000_state.csv",
    "c_census2000_county.csv",
    "c_census2000_state_race.csv",
    "c_census2000_county_race.csv",
    "c_census2000_state_age.csv",
    "c_census2000_county_age.csv",
    # NAEP state scores (merged into the state timeseries at load)
    "c_naep_state.csv",
    "c_naep_state_race.csv",
    # Housing tab: state trends and metros with the Wharton regulation index
    "c_housing_state.csv",
    "c_housing_metro.csv",
    "c_housing_payment.csv",
    # Elections tab: 2026 House and Senate forecasts (races and seat odds)
    "c_forecast_senate_2026.csv",
    "c_forecast_senate_seats_2026.csv",
    "c_forecast_house_2026.csv",
    "c_forecast_house_seats_2026.csv",
    # Elections tab backtest, 2010-2024
    "c_backtest_senate_races.csv",
    "c_backtest_senate_seats.csv",
    "c_backtest_house_races.csv",
    "c_backtest_house_seats.csv",
    "c_backtest_president_races.csv",
    "c_backtest_president_seats.csv",
    # Elections tab: 2026 results, scored against the forecast and markets
    "c_results_2026.csv",
    # Static mapping
    "zcta_to_dma.csv",
    # Shapefiles
    "state_geom.shp", "state_geom.shx", "state_geom.dbf", "state_geom.prj", "state_geom.cpg",
    "county_geom.shp", "county_geom.shx", "county_geom.dbf", "county_geom.prj", "county_geom.cpg",
    "zcta_geom.shp", "zcta_geom.shx", "zcta_geom.dbf", "zcta_geom.prj", "zcta_geom.cpg",
    "congressional_district_geom.shp", "congressional_district_geom.shx",
    "congressional_district_geom.dbf", "congressional_district_geom.prj", "congressional_district_geom.cpg",
]

if DEV_MODE:
    FILES += [
        f"c_tract_{ACS_YEAR}.csv",
        f"c_block_group_{ACS_YEAR}.csv",
        "tract_geom.shp", "tract_geom.shx", "tract_geom.dbf", "tract_geom.prj", "tract_geom.cpg",
        "block_group_geom.shp", "block_group_geom.shx", "block_group_geom.dbf",
        "block_group_geom.prj", "block_group_geom.cpg",
    ]

client = storage.Client()
bucket = client.bucket(BUCKET)

print(f"Downloading {len(FILES)} files from gs://{BUCKET}...")
for name in FILES:
    blob = bucket.blob(name)
    blob.download_to_filename(name)
    print(f"  {name}")

print("Done.")
