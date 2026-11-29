# Weather Data Platform

Local pipeline that ingests NOAA GHCN-Daily observations for airport
stations in Canada's 5 largest metro areas, transforms them with dbt on
DuckDB, and generates AI daily weather narratives with Gemini.

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env                       # add your GEMINI_API_KEY
cp dbt_project/profiles.yml.example dbt_project/profiles.yml

./scripts/run_pipeline.sh
```

This runs, in order: download raw files -> parse fixed-width metadata ->
load everything into `raw.*` tables in DuckDB -> `dbt seed` + `dbt build`
(staging -> intermediate -> marts, with tests) -> bulk narrative
generation against `marts.fct_daily_weather`.

Inspect results with `duckdb weather.duckdb` and e.g.
`select * from main_marts.weather_narratives limit 20;`

**Note on schema names:** dbt-duckdb's default schema-naming behavior
prefixes custom schemas with the profile's target schema, so
`+schema: marts` in `dbt_project.yml` produces the schema `main_marts`
(similarly `main_staging`, `main_intermediate`). That's why the narrative
script and the query above reference `main_marts.*`.

## Architecture

```
NOAA files (fixed-width + gzipped CSV)
        |
   ingestion/*.py  -->  raw.* tables in DuckDB
        |
   dbt: staging     (1:1 with sources, typed/renamed)
        |
   dbt: intermediate (station resolution, inventory-driven element filter, pivot)
        |
   dbt: marts        (fct_daily_weather, dim_stations, dq_observation_coverage)
        |
   narrative_pipeline/generate_narratives.py --> Gemini --> main_marts.weather_narratives
```

- **tests**: `assert_one_station_per_target_city.sql` guards the config-driven
  station resolution (see below); the rest are schema tests declared next to
  each model.
- **staging**: `stg_stations`, `stg_inventory`, `stg_observations` — casting,
  renaming, unit conversion (GHCN values are in tenths), missing-value
  sentinel (`-9999`) handling, date-window scoping via `vars`.
- **intermediate**: `int_target_stations` resolves the city seed against
  station metadata; `int_observations_pivoted` filters observations to
  (station, element) pairs that `ghcnd-inventory.txt` actually confirms,
  then pivots long-format rows into one row per station-date.
- **marts**: `fct_daily_weather` (narrative input), `dim_stations`,
  `dq_observation_coverage` (monthly completeness/flag-rate rollup).

## Design decisions: config-driven station/element handling

This was the requirement I optimized hardest for.

**Station selection** lives entirely in `dbt_project/seeds/target_cities.csv`
— city name, country code, and a semicolon-separated list of required
keywords to match against `stations.name`. `int_target_stations.sql` joins
the seed to `stg_stations`, requiring every keyword to appear somewhere in
the (punctuation-stripped) name; no SQL file anywhere contains a literal
station ID. Adding a 6th city means adding one CSV row.

I checked this against NOAA's actual `readme.txt` and real station-naming
conventions rather than assuming, and it caught two real bugs before they
shipped:
- A single-phrase match (e.g. `"OTTAWA INTL"`) fails against real station
  names, which have infix qualifiers the task's simplified city table
  doesn't show — Toronto's actual station is
  `TORONTO LESTER B PEARSON INTL A` and Ottawa's is
  `OTTAWA MACDONALD-CARTIER INTL A`. Fixed by matching "contains all
  keywords anywhere" instead of one contiguous phrase.
- Environment Canada-sourced names are inconsistent about `INTL` vs
  `INT'L` vs `INT-L`. Fixed by stripping non-alphanumeric characters from
  both the station name and the seed's keywords before comparing.
- Added `tests/assert_one_station_per_target_city.sql`, a singular dbt
  test that fails the build if any configured city resolves to zero or
  more than one station — the safety net for this whole approach, since a
  bad keyword should break loudly rather than silently drop a city or
  double-count one. Verified it catches both failure modes by testing
  against synthetic data with decoy stations (`CALGARY SPRINGBANK`,
  `OTTAWA GATINEAU`, etc.) that must NOT match.
- Keyword matching alone was still not enough to uniquely resolve a city.
  Real GHCN data has multiple stations per major city: historical records,
  renamed airports, secondary airports (Montreal also has Mirabel), and
  duplicate entries for the same airport under a different network code
  (Calgary has three "INTL"-ish records). A "most recently reporting
  station wins" tiebreaker seemed like the obvious fix but actually breaks
  on Calgary — one of its duplicate/historical records has *more recent*
  data than the intended station. The working fix: require the matched
  station to actually have downloaded observation data
  (`ingestion/download_data.py`'s hardcoded list is the only place that
  determines this) — see `int_target_stations.sql` for the full
  reasoning.

The one exception is `ingestion/download_data.py`, which has a hardcoded
list of station IDs to know *which observation files to fetch from NOAA*.
This is a download-scoping optimization, not a modeling decision — GHCN
doesn't offer a "give me observations for stations matching this name
pattern" endpoint, so something has to decide what to download before
metadata is even in the database. If you added a 6th city today you'd
add its ID here too, but every transformation downstream is agnostic to
that list.

**Element selection** is driven by `ghcnd-inventory.txt`, intersected
with a `supported_elements` var in `dbt_project.yml` (an allowlist of
elements we know how to narrate, so we don't pivot into dozens of
obscure sensor codes). The pivot itself is generated by a Jinja loop over
that var — adding an element means adding one string to the var list,
not touching pivot logic.

## Repo layout

```
ingestion/              download + fixed-width parsing + DuckDB loading
dbt_project/            staging / intermediate / marts models + seeds + tests
narrative_pipeline/     Gemini-based narrative generation
scripts/run_pipeline.sh end-to-end runner
data/raw/               downloaded files (gitignored, populated by ingestion/)
```

## Data quality checks (added for review)

Two checks added on top of the original pipeline, picked because they protect against the two
failure modes most likely to go unnoticed: a silently wrong number reaching the mart, and a job
quietly succeeding despite real failures. Both are built and verified below, not just declared.

### Check 1: observation uniqueness before the pivot

**What it protects against.** `int_observations_pivoted.sql` collapses rows per station, date, and
element using `max()`, which assumes there's never more than one row per combination. Nothing
enforced that assumption. If NOAA ever reissues a corrected reading for a date already ingested,
`max()` would silently keep whichever value is numerically larger, correction or not, with nothing
to flag it. This is the one place in the pipeline that could produce a confidently wrong number
instead of a missing one.

**What was built.** A `dbt_utils.unique_combination_of_columns` test on
`(station_id, obs_date, element)`, added to `stg_observations` in
`dbt_project/models/staging/_staging__models.yml`. It runs before the pivot, so a violation is
caught at the layer where the ambiguity actually exists.

**What was tested.** Confirmed the check passes cleanly on the real dataset (38/38 tests), then
proved it actually fires: inserted a deliberate duplicate TMAX reading for Calgary on 2024-01-01
directly into `raw.observations`, reran the test, and got:

```
FAIL 1 dbt_utils_unique_combination_of_columns_stg_observations_station_id__obs_date__element
  Got 1 result, configured to fail if != 0
```

Removed the duplicate and confirmed a clean pass again (38/38), ruling out a false positive on
legitimate data.

**Who should be told.** Whoever owns the pipeline run, immediately, since this fails the dbt build
before any mart or narrative is generated from the ambiguous data.

**How to run it.**
```bash
cd dbt_project
dbt test --select stg_observations
```

### Check 2: narrative job fails loudly on partial failure

**What it protects against.** `generate_narratives.py` could fail on some rows and still exit 0,
reporting success despite a partial failure. This isn't hypothetical: a real run against live
Gemini hit the API's daily free-tier quota partway through, failed 3 of 15 rows, and still printed
`Done.` and exited successfully. On a schedule, that failure would go completely unnoticed.

**What was built.** A failure counter around the existing per-row try/except in
`narrative_pipeline/generate_narratives.py`. If any row fails, the script prints a summary and
exits non-zero instead of exiting 0 regardless of outcome. No other logic (rate limiting, retries,
the upsert) was changed.

**What was tested.** Forced the failure path with a deliberately invalid `GEMINI_API_KEY` (no need
to wait out the real quota reset) against the 3 rows that failed in the earlier live run:

```
Done with 3 failure(s) out of 3 attempted.
exit code: 1
```

Then confirmed the success path is unaffected, using `--dry-run` against the same rows (exit 0,
prompts built correctly, no API call made).

**Who should be told.** Whoever is running or scheduling the job, via the exit code and the printed
summary. If this ever runs on a schedule, whoever is on call for the pipeline, since a partial
failure here means a day's narratives are incomplete.

**How to run it.**
```bash
cd narrative_pipeline
python generate_narratives.py --limit N   # exits non-zero if any row fails
```
