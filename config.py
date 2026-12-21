"""Static configuration for the Census Data Explorer.

Pure data only — no dataframe references, so this imports cleanly on its own.
Anything that binds a loaded dataframe (TIMESERIES_GEOS, CORR_GEOS, ...) stays
in app.py.
"""

# Display constants ###########################################################
ACS_YEAR = 2024
DEFAULT_VAR = "Pop"

# The national row lives inside the state-level frames (see download_timeseries).
US_LABEL = "United States"

MALE_COLOR = "Blues"
FEMALE_COLOR = "Reds"
MF_COLOR = "RdBu"
INCOME_COLOR = "Greens"


# Trends tab #################################################################
TIMESERIES_METRICS = [
    "Pop",
    "Median Household Income",
    "Median Home Value",
    "Median Gross Rent",
    "pct_male",
    "pct_white_nh",
    "pct_black",
    "pct_hispanic",
    "pct_asian",
    "pct_poverty",
    "pct_unemployed",
    "pct_bachelors_plus",
    "pct_owner_occupied",
    "pct_renter_occupied",
    "price_to_rent_ratio",
]


# Metrics the ACS iterates by race. Home value, gross rent and pct_male have no
# race-iterated table, so they're unavailable when segmenting by race.
TIMESERIES_RACE_METRICS = [
    "Pop",
    "Median Household Income",
    "pct_poverty",
    "pct_unemployed",
    "pct_bachelors_plus",
    "pct_owner_occupied",
    "pct_renter_occupied",
]


# NAEP average scale scores (download_naep.py). State level only — NAEP has no
# county results — and biennial, so these lines connect every other year.
NAEP_METRICS = [
    "naep_math_g4",
    "naep_math_g8",
    "naep_read_g4",
    "naep_read_g8",
]


# Householder age brackets (B19049). Ordered youngest to oldest so the legend
# reads naturally; the ACS offers no other metric broken out this way.
AGE_BRACKETS = ["Under 25", "25 to 44", "45 to 64", "65 and over"]

# B19037 crosses householder age with 16 income bins; these collapse it into
# readable shares. Thresholds are nominal dollars, so the rising share reflects
# inflation as well as real gains — noted in the UI.
TIMESERIES_AGE_METRICS = [
    "Median Household Income",
    "pct_income_under_25k",
    "pct_income_100k_plus",
    "pct_income_200k_plus",
]


RACE_GROUPS = [
    "White (non-Hispanic)",
    "Black",
    "Hispanic or Latino",
    "Asian",
    "American Indian / Alaska Native",
    "Native Hawaiian / Pacific Islander",
    "Two or more races",
    "Some other race",
    "White alone",
]


# Smaller groups are heavily suppressed at county level, so default to the four
# with reliable coverage; the rest stay selectable.
RACE_DEFAULTS = ["White (non-Hispanic)", "Black", "Hispanic or Latino", "Asian"]


TRENDS_VIEWS = {
    "level": "Level",
    "indexed": "Indexed to first year (=100)",
    "ratio": "Ratio to overall",
}


# NAEP scale scores are interval data — 0 isn't "no skill" — so ratios and
# indexes of them mean nothing. Gaps are reported in points instead.
NAEP_VIEWS = {
    "level": "Level",
    "diff": "Difference from overall (points)",
}


# Ratio-mode baseline: the geography's own all-races value isolates racial
# disparity from regional cost-of-living; the US value is a common yardstick
# when comparing several geographies.
RATIO_BASELINES = {"self": "Same geography", "us": US_LABEL}


# Length of px.colors.qualitative.Set2 — past this, line colours repeat.
_MAX_TREND_SERIES = 8


# Presets ####################################################################
SUGGESTED_TRENDS = [
    {
        # Same data as ratios: Black income is 0.65 of the national median in
        # 1979 and 0.68 in 2024 — 45 years, almost no relative movement (it
        # peaked at 0.70 in 1999). Asian pulls away: 1.23 (1989) -> 1.44.
        "label": "Income Gap",
        "geo_level": "State",
        "geo": [US_LABEL],
        "metric": "Median Household Income",
        "inflate": [],
        "segment": "race",
        "race": RACE_DEFAULTS + ["American Indian / Alaska Native"],
        "view": "ratio",
    },
    {
        # The clearest convergence in the data: Hispanic 0.46 -> 0.58 and
        # Black 0.63 -> 0.71 of the national bachelor's rate. Needs the
        # 2009-2011 backfill to show the full run.
        "label": "Education Gap",
        "geo_level": "State",
        "geo": [US_LABEL],
        "metric": "pct_bachelors_plus",
        "inflate": [],
        "segment": "race",
        "race": RACE_DEFAULTS,
        "view": "ratio",
    },
    {
        # The only preset on the 1790+ history: New York passes Pennsylvania
        # (1810), then is passed by California (1970), Texas (2000) and Florida
        # (2016). Census years, so each crossing happened in the decade before.
        # Replaced "Ownership Gap", which told Income Gap's story (Black stuck,
        # Hispanic and Asian rising) on another metric.
        "label": "Big State Shift",
        "geo_level": "State",
        "geo": ["New York", "Pennsylvania", "California", "Texas", "Florida"],
        "metric": "Pop",
        "inflate": [],
    },
    {
        # Real median income by householder age, 1989 -> 2024 (2024 $): 65+
        # rises 34% ($43.6k -> $58.4k) while every younger bracket gains 1-5%.
        # Was the $100k+ share, but over 34 years its nominal threshold made the
        # rise mostly inflation ($100k in 1989 is ~$255k today).
        "label": "Income by Age",
        "geo_level": "State",
        "geo": [US_LABEL],
        "metric": "Median Household Income",
        "inflate": ["inflate"],
        "segment": "age",
        "race": AGE_BRACKETS,
    },
    {
        # The biggest relative moves in NAEP: grade 4 reading vs the national
        # average, 1998 -> 2024. Mississippi -10 -> +4 and Louisiana -12 -> +2
        # cross Maine +12 -> -5; Massachusetts holds ~+11. Mississippi retains
        # third graders who fail a reading test, which flatters grade 4 — its
        # grade 8 reading is still -3.
        "label": "Southern Reading Surge",
        "geo_level": "State",
        "geo": ["Mississippi", "Louisiana", "Maine", "Massachusetts"],
        "metric": "naep_read_g4",
        "inflate": [],
        "view": "diff",
        "baseline": "us",
    },
]


SUGGESTED_ANIM_SCATTERS = [
    {
        # States converge, 1970 -> 2024: Mississippi's poverty rate falls from
        # 2.6x the national rate to 1.5x, and the state-to-state spread (SD,
        # excluding PR) from 6.1 to 2.6 points, mostly in the 1970s. Puerto
        # Rico (40%+) enters in 2000. Replaced "Poverty vs Income", two
        # measures of nearly the same thing.
        "label": "South Catches Up",
        "geo_level": "State",
        "x": "pct_black",
        "y": "pct_poverty",
        "color": "pct_bachelors_plus",
        "size": "Pop",
    },
    {
        "label": "Home Affordability",
        "geo_level": "State",
        "x": "Median Household Income",
        "y": "Median Home Value",
        "color": "pct_owner_occupied",
        "size": "Pop",
    },
    {
        "label": "Education vs Poverty",
        "geo_level": "State",
        "x": "pct_bachelors_plus",
        "y": "pct_poverty",
        "color": "pct_black",
        "size": "Pop",
    },
    {
        "label": "Rent vs Income",
        "geo_level": "County",
        "x": "Median Household Income",
        "y": "Median Gross Rent",
        "color": "pct_renter_occupied",
        "size": "Pop",
    },
    {
        "label": "Market Quality Over Time",
        "geo_level": "State",
        "x": "pct_bachelors_plus",
        "y": "Median Household Income",
        "color": "pct_poverty",
        "size": "Pop",
    },
]


CORR_METRIC_GROUPS = {
    "Demographics": [
        "pct_white_nh",
        "pct_black",
        "pct_hispanic",
        "pct_asian",
        "pct_aian",
        "pct_nhpi",
        "pct_other_race",
        "pct_two_or_more",
    ],
    "Economics": [
        "pct_poverty",
        "pct_unemployed",
        "pct_bachelors_plus",
        "Household Income 200+_ratio",
        "pct_male",
        "pct_male_20 to 29 years",
        "pct_male_30 to 39 years",
    ],
    "Housing": [
        "pct_owner_occupied",
        "pct_renter_occupied",
        "Household Income 200+_ratio",
        "pct_poverty",
        "pct_white_nh",
        "pct_black",
    ],
    "Advertiser": [
        "Median Household Income",
        "Household Income 200+_ratio",
        "pct_bachelors_plus",
        "pct_owner_occupied",
        "pct_renter_occupied",
        "pct_hispanic",
        "pct_asian",
        "pct_black",
        "pct_poverty",
        "pct_male_20 to 29 years",
        "pct_male_30 to 39 years",
    ],
}


# Suggested scatter presets
SUGGESTED_SCATTERS = [
    {
        "label": "Homeownership Gap",
        "geo": "County",
        "x": "pct_black",
        "y": "pct_owner_occupied",
        "color": "Median Home Value",
        "size": "Pop",
    },
    {
        "label": "Value vs Income",
        "geo": "ZCTA",
        "x": "Median Household Income",
        "y": "Median Home Value",
        "color": "pct_bachelors_plus",
        "size": "Pop",
    },
    {
        "label": "Rent vs Value",
        "geo": "ZCTA",
        "x": "Median Home Value",
        "y": "Median Gross Rent",
        "color": "pct_owner_occupied",
        "size": "Pop",
    },
    {
        # 2024 NAEP vs ACS poverty across the 50 states + DC: r = -0.63, the
        # strongest NAEP link (grade 4 reading is only -0.36). Replaced
        # "Gentrification Risk" (r = -0.29, a third ZCTA preset).
        "label": "Poverty vs Math",
        "geo": "State",
        "x": "pct_poverty",
        "y": "naep_math_g8",
        "color": "pct_bachelors_plus",
        "size": "Pop",
    },
    {
        "label": "Affluent DMAs",
        "geo": "DMA",
        "x": "pct_bachelors_plus",
        "y": "Household Income 200+_ratio",
        "color": "pct_owner_occupied",
        "size": "Pop",
    },
]


# Age Profile tab ############################################################
# Metrics from download_age_profile.py, ACS 2020-24, with age on the x-axis.
AGE_PROFILE_METRICS = [
    "pct_poverty",
    "pct_in_labor_force",
    "pct_unemployed",
    "pct_bachelors_plus",
    "pct_owner_occupied",
    "Median Household Income",
    "pct_of_population",
    "pct_male",
]

# Measured per householder (owner/renter, household income), so no sex split.
AGE_PROFILE_HOUSEHOLDER_METRICS = {"pct_owner_occupied", "Median Household Income"}

AGE_PROFILE_SEXES = {
    "Both": "Both sexes",
    "Male": "Male",
    "Female": "Female",
    "compare": "Male vs female",
}

SUGGESTED_AGE_PROFILES = [
    {
        # Identical for children, then women run ~5 points higher at 18-34 and
        # again at 75+ (13.9% vs 9.2%).
        "label": "Poverty Gender Gap",
        "geo_level": "State",
        "geo": [US_LABEL],
        "metric": "pct_poverty",
        "sex": "compare",
    },
    {
        # Householders 25-34: 55% own in West Virginia and Iowa, 28% in
        # California, 30% in New York.
        "label": "Starter Homes",
        "geo_level": "State",
        "geo": ["West Virginia", "Iowa", US_LABEL, "New York", "California"],
        "metric": "pct_owner_occupied",
        "sex": "Both",
    },
    {
        # Ages 65-69 in the labor force: 43% in Massachusetts and New Jersey,
        # 24% in West Virginia.
        "label": "Working Past 65",
        "geo_level": "State",
        "geo": ["Massachusetts", "New Jersey", US_LABEL, "Mississippi", "West Virginia"],
        "metric": "pct_in_labor_force",
        "sex": "Both",
    },
]


# Housing tab ################################################################
# Shortage indicators from download_housing.py. State/US series 2009-2024; the
# metro view plots 2020-24 values against the Wharton regulation index.
HOUSING_METRICS = [
    "pct_rental_vacancy",
    "pct_vacant",
    "units_per_household",
    "pct_headship_25_34",
    "pct_owner_25_34",
    "pct_rent_burdened",
    "pct_rent_severely_burdened",
    "price_to_income",
]

HOUSING_VIEWS = {
    "trends": "Trends by state",
    "metro": "Metros by land-use regulation",
    "payment": "Mortgage payment vs rates",
    "ratescatter": "Rates vs home prices",
}

# Y-axis choices for the rates-vs-prices view (columns of c_housing_payment.csv)
HOUSING_RATE_Y = {
    "real_home_value": "Median home value (2025 $)",
    "price_to_income": "Price-to-income ratio",
}

SUGGESTED_HOUSING = [
    {
        # Rental vacancy, ACS 2005-09 -> 2020-24: US 7.8% -> 5.5%. The Rust Belt
        # went from slack to tight: Ohio 9.8% -> 4.4%, Michigan 9.6% -> 5.1%.
        "label": "Rentals Tightening",
        "view": "trends",
        "metric": "pct_rental_vacancy",
        "geo": [US_LABEL, "Ohio", "Michigan", "Florida", "California"],
    },
    {
        # Median home value / median household income. Idaho 3.6 -> 5.4,
        # Montana 3.8 -> 5.2, Utah 3.7 -> 5.1; California fell 7.9 -> 7.4
        # (the 2005-09 window includes the bubble peak).
        "label": "Mountain West Prices",
        "view": "trends",
        "metric": "price_to_income",
        "geo": [US_LABEL, "Idaho", "Montana", "Utah", "California"],
    },
    {
        # Owner householders aged 25-34 per person aged 25-34: US 20.4% -> 17.7%
        # (low of 15.6% in 2016-19). California 12.4% -> 9.7%.
        "label": "Young Homeowners",
        "view": "trends",
        "metric": "pct_owner_25_34",
        "geo": [US_LABEL, "Florida", "Idaho", "California"],
    },
    {
        # Payment on the median home (20% down, 30-yr fixed) / median income,
        # ACS 1-year. US 16.2% (2021) -> 26.8% (2025), above 2006's 23.0%; ~80%
        # of the rise is the rate alone. Texas 14.3% -> 23.6%, Idaho 22.4% ->
        # 33.3%; California 30.7% -> 46.2%, still below its 2006 peak of 56.9%.
        "label": "Rates and Payments",
        "view": "payment",
        "metric": None,
        "geo": [US_LABEL, "Texas", "Idaho", "California"],
    },
    {
        # Every state-year, colored by year. US, real 2025 $: 2006 6.4% / $296k,
        # 2012 3.7% / $241k, 2021 3.0% / $334k, 2025 6.6% / $371k. Year-to-year
        # r = +0.58, which is why the view has no trendline.
        "label": "Rates vs Prices",
        "view": "ratescatter",
        "metric": None,
        "geo": [],
    },
    {
        # 99 metros with >= 5 surveyed jurisdictions: r = +0.62, pop-weighted
        # slope +1.8 years of income per index point holding income equal (t = 4.2).
        "label": "Regulation vs Prices",
        "view": "metro",
        "metric": "price_to_income",
        "geo": [],
    },
    {
        # r = -0.61; -6.5 points per index point holding income equal (t = -6.8).
        "label": "Regulation vs Young Owners",
        "view": "metro",
        "metric": "pct_owner_25_34",
        "geo": [],
    },
]

# Elections tab: 2026 forecasts from analysis/senate_model.py and house_model.py
ELECTION_VIEWS = {
    "senate_seats": "Senate: seat odds",
    "senate_races": "Senate: every race",
    "house_seats": "House: seat odds",
    "house_races": "House: competitive races (20–80%)",
}
# Seats for control. Vice President Vance breaks Senate ties, so Democrats need 51.
ELECTION_MAJORITY = {"senate": 51, "house": 218}
DEM_COLOR = "#2166ac"
REP_COLOR = "#b2182b"
MISS_COLOR = "#e08214"
# Backtest: each past election re-forecast with only what was known before it.
BACKTEST_YEARS = list(range(2010, 2026, 2))
# Backtest chambers: label, unit counted, and what Democrats win at the threshold
BACKTEST_CHAMBERS = {
    "senate": ("Senate", "seats", "control"),
    "house": ("House", "seats", "control"),
    "president": ("President", "electoral votes", "the presidency"),
}
BACKTEST_VIEWS = {
    "seats": "Seats: forecast vs actual",
    "races": "Races: forecast vs actual vote",
    "calibration": "Calibration",
    "map": "Map of misses",
}
# 2026 results: the final (Nov 2) forecast scored against the outcomes and the
# Nov 2 prediction-market prices (elections/score_2026.py writes c_results_2026.csv)
RESULTS_VIEWS = {
    "seats": "Seats: forecast vs actual",
    "markets": "Races: us vs prediction markets",
    "misses": "Wrong calls, ours and the markets'",
    "seat_type": "By seat type (incumbency)",
    "calibration": "Calibration",
}
# Democratic-caucus Senate seats not up in 2026 (includes King and Sanders)
SENATE_DEM_NOT_UP_2026 = 34


# CPI-U annual averages (BLS, all items) — used to express dollar metrics in 2022 dollars
# Inflation & labels #########################################################
CPI = {
    1979: 72.6,
    1989: 124.0,
    1999: 166.6,
    2000: 172.2,
    2009: 214.537,
    2010: 218.056,
    2011: 224.939,
    2012: 229.594,
    2013: 232.957,
    2014: 236.736,
    2015: 237.017,
    2016: 240.007,
    2017: 245.120,
    2018: 251.107,
    2019: 255.657,
    2020: 258.811,
    2021: 270.970,
    2022: 292.655,
    2023: 304.702,
    2024: 314.175,
}


CPI_COLS = ["Median Household Income", "Median Home Value", "Median Gross Rent"]


# Before 2009 the Trends series is decennial censuses: 2000 from the long form
# (download_census2000.py), 1790-1990 from NHGIS (download_nhgis.py). Each census
# asked about the prior year's income, so census income is in that year's dollars;
# ACS figures are all in the survey year's.
CENSUS_2000_YEAR = 2000
INCOME_YEAR = {1980: 1979, 1990: 1989, CENSUS_2000_YEAR: 1999}


METRIC_LABELS = {
    "pct_income_under_25k": "% Households Under $25k",
    "pct_income_100k_plus": "% Households $100k+",
    "pct_income_200k_plus": "% Households $200k+",
    "pct_male": "% Male",
    "pct_white_alone": "% White (Alone)",
    "pct_white_nh": "% White Non-Hispanic",
    "pct_black": "% Black or African American",
    "pct_hispanic": "% Hispanic or Latino",
    "pct_asian": "% Asian",
    "pct_aian": "% American Indian / Alaska Native",
    "pct_nhpi": "% Native Hawaiian / Pacific Islander",
    "pct_other_race": "% Some Other Race",
    "pct_two_or_more": "% Two or More Races",
    "pct_poverty": "% Below Poverty Line",
    "pct_unemployed": "% Unemployed (of Labor Force)",
    "pct_bachelors_plus": "% Bachelor's Degree or Higher",
    "pct_owner_occupied": "% Owner-Occupied Housing",
    "pct_renter_occupied": "% Renter-Occupied Housing",
    "pct_of_population": "% of Population",
    "pct_in_labor_force": "% in Labor Force",
    "Household Income 200+_ratio": "% Households Income $200k+",
    "price_to_rent_ratio": "Price-to-Rent Ratio",
    "naep_math_g4": "NAEP Math, Grade 4 (avg score)",
    "naep_math_g8": "NAEP Math, Grade 8 (avg score)",
    "naep_read_g4": "NAEP Reading, Grade 4 (avg score)",
    "naep_read_g8": "NAEP Reading, Grade 8 (avg score)",
    "pct_rental_vacancy": "% Rental Vacancy",
    "pct_vacant": "% Housing Units Vacant",
    "units_per_household": "Housing Units per Household",
    "pct_headship_25_34": "% Ages 25-34 Heading a Household",
    "pct_owner_25_34": "% Ages 25-34 Owning a Home",
    "pct_rent_burdened": "% Renters Paying 30%+ of Income",
    "pct_rent_severely_burdened": "% Renters Paying 50%+ of Income",
    "price_to_income": "Price-to-Income Ratio",
    "wrluri": "Land-Use Regulation Index (Wharton 2018)",
    "pct_payment_to_income": "Mortgage Payment as % of Income",
    "mortgage_rate": "30-Year Mortgage Rate",
}


_PCT_METRICS = {"Household Income 200+_ratio"}

# Small ratios whose default ",.0f" would round away the signal.
_DECIMAL_FMT = {"price_to_income": ".1f", "units_per_household": ".3f", "wrluri": ".2f"}
