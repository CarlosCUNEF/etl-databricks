# US flight delays 2015 · ETL group project

**Group:** Carlos Rodrigo, Alejandro Alcázar, Jose Miguel Serrano, Javier González.

**Repository:** https://github.com/CarlosCUNEF/etl-databricks

**Scope.** Part 1 built the Bronze and Silver layers, the quality checks and a repeatable run for the 2015 US domestic flights. Part 2 adds the Gold layer: a star model with one fact table and three dimensions, one report table for each business question (BQ1 by airline and month, BQ2 by origin airport, month and departure hour), a validation notebook, a rerun check and a Databricks Job. The third question planned for Part 2, the delay a flight inherits from the previous flight of the same aircraft, is out of scope. The final report lists it as future work. Part 2 also applies the corrections to Part 1 that the lecturer suggested; the change log lists them.

Sections 1 to 5 follow the README checklist of the brief. They are followed by the change log since Part 1 and the contribution record.

## Source manifest

| File | Source | Accessed | Terms of use | Format | Records | Size (bytes) | Columns | One row per |
|---|---|---|---|---|---|---|---|---|
| `flights.csv` | Kaggle, [2015 Flight Delays and Cancellations](https://www.kaggle.com/datasets/usdot/flight-delays), published by `usdot`. Original data: U.S. Department of Transportation, Bureau of Transportation Statistics (BTS) | 24 Nov 2026, checked again on 2 Dec 2026 | CC0: Public Domain | CSV, header, comma | 5,819,079 | 592,406,591 | 31 | scheduled flight |
| `airports.csv` | Same dataset | 24 Nov 2026 | CC0: Public Domain | CSV, header, comma | 322 | 23,867 | 7 | airport |
| `airlines.csv` | Same dataset | 24 Nov 2026 | CC0: Public Domain | CSV, header, comma | 14 | 359 | 2 | airline |
| `T_MASTER_CORD.csv` | BTS TranStats, Aviation Support Tables, [Master Coordinate](https://transtats.bts.gov/tables.asp?qo_vq=IMI) | 3 Dec 2026 | U.S. Government work, public domain | CSV, header, comma, quoted text | 20,303 | 4,048,134 | 28 | airport ID and validity period |

Record counts exclude the header. On every run, `01` and `01b` count the records of each file in the volume and compare them with the rows saved in Bronze and with this manifest. The size of each loaded file and a checksum of its content are saved in Bronze and in `bronze_load_log`. The checksum is the sum of an `xxhash64` of every record, the same method as `content_hash` in `11`: it changes when a value changes, not when the records only change order.

**Keys and relationships.**

- `IATA_CODE` identifies one airline in `airlines.csv` and one airport in `airports.csv`.
- `flights.csv` has no ID column. The key has 8 columns: `YEAR`, `MONTH`, `DAY`, `AIRLINE`, `FLIGHT_NUMBER`, `ORIGIN_AIRPORT`, `DESTINATION_AIRPORT`, `SCHEDULED_DEPARTURE`. The 7-column key of the proposal had one repeated group: two flights with different destinations. `02_silver_profiling` shows it, so `DESTINATION_AIRPORT` was added.
- `flights.AIRLINE` points to `airlines.IATA_CODE`. `flights.ORIGIN_AIRPORT` and `flights.DESTINATION_AIRPORT` point to `airports.IATA_CODE`. All three relationships are many to one.

**Why the BTS file is needed.** In October 2015 the flights use 5-digit BTS airport IDs instead of IATA codes (486,165 flights). `T_MASTER_CORD.csv` links each ID with its IATA code. The project uses it only for that translation.

## 1. Where to find the input data

The four files of the source manifest are in the project volume:

`/Volumes/workspace/etl_flights/raw/`

To prepare a new workspace:

1. Create the schema and the volume if they do not exist:
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.etl_flights;
   CREATE VOLUME IF NOT EXISTS workspace.etl_flights.raw;
   ```
2. Upload the four CSV files to the volume. Keep the original file names.
3. Clone this repository as a Git folder (Workspace → Create → Git folder).

The volume holds the original files. The notebooks never write to it, so the files stay available for traceability and reprocessing.

## 2. Libraries and access permissions

The project runs on Databricks Free Edition. The notebooks use PySpark and `dbutils`, which come with the runtime. No extra library is installed.

The user who runs the notebooks needs:

| Object | Permission |
|---|---|
| Catalog `workspace` | `USE CATALOG` |
| Schema `etl_flights` | `USE SCHEMA`, `CREATE TABLE` |
| Volume `raw` | `READ VOLUME` |
| Job `etl_flights_pipeline` | `CAN MANAGE RUN`, only to launch the Job |

The owner of the schema and of the Job has all of them.

## 3. Paths and table names to configure

`00_setup` holds every path and table name. Three widgets set the location:

| Widget | Default |
|---|---|
| `catalog` | `workspace` |
| `schema` | `etl_flights` |
| `raw_path` | `/Volumes/workspace/etl_flights/raw` |

To run the project in another catalog or schema, change the widgets or pass them as Job parameters. Table names are built from these values with `table_name` (for example `BRONZE_FLIGHTS`, `SILVER_FLIGHTS_AUX` or `FACT_FLIGHTS`), so no notebook writes a path or a table name by hand.

`00_setup` also holds the values that the Gold notebooks share, so that `09`, `10` and the validations use the same definitions:

| Constant | Use |
|---|---|
| `DELAY_THRESHOLD_MIN` | 15 minutes, the DOT threshold for a delayed flight. Arrival delay in BQ1, departure delay in BQ2 |
| `MIN_FLIGHTS_CELL` | Minimum flights of an airport × month × hour cell to enter the BQ2 rankings |
| `FLIGHT_KEY` | The 8 columns that identify one flight |

Every notebook starts with `%run ./00_setup`. The setup stops the run if the schema or one of the four raw files is missing.

## 4. Order of execution

| Step | Notebook | Reads | Writes |
|---|---|---|---|
| 0 | `00_setup` | Widgets | Nothing: variables and helper functions. Every notebook runs it with `%run` |
| 1 | `01_bronze_ingestion` | `flights.csv`, `airports.csv`, `airlines.csv` | `bronze_flights`, `bronze_airports`, `bronze_airlines`, and one row per file in `bronze_load_log` (append) |
| 2 | `01b_bronze_airport_lookup` | `T_MASTER_CORD.csv`, `bronze_flights`, `bronze_airports` | `bronze_airport_id_lookup`, and one row in `bronze_load_log` (append) |
| 3 | `02_silver_profiling` | `bronze_flights` | Nothing: profiling only |
| 4 | `03_silver_flights` | `bronze_flights`, `bronze_airport_id_lookup` | `silver_flights_aux` |
| 5 | `04_silver_dimensions` | `bronze_airlines`, `bronze_airports` | `silver_airlines`, `silver_airports` |
| 6 | `05_silver_quality` | `silver_flights_aux`, `silver_airlines`, `silver_airports` | `silver_flights`, `silver_flights_quarantine`, `dq_results` |
| 7 | `06_gold_dimensions` | `silver_airlines`, `silver_airports`, `silver_flights` | `dim_airline`, `dim_airport`, `dim_date` |
| 8 | `07_gold_fact_flights` | `silver_flights` | `fact_flights` |
| 9 | `08_gold_validate` | `fact_flights`, the three dimensions, `silver_flights` | Nothing. Raises an error if a check fails |
| 10 | `09_gold_airline_month` | `fact_flights`, `dim_airline`, `dim_date` | `gold_airline_month` |
| 11 | `10_gold_airport_month_hour` | `fact_flights`, `dim_airport`, `dim_date` | `gold_airport_month_hour` |
| 12 | `11_gold_rerun_check` | The Gold tables | `gold_run_checks` (append) |
| 13 | `12_gold_data_dictionary` | The six Gold tables | Nothing: shows the Gold data dictionary, annex of the report |

`04` only needs Bronze, so it can run at any point after `01`. `05` needs `03` and `04`. `02` writes nothing: it records the profiling behind the decisions of `03`. `06` and `07` compute the dimension keys with the same expressions (`xxhash64` of the IATA code, and the date as a `yyyyMMdd` integer), so neither waits for the other. `08` needs both. `09` and `10` run only after `08` passes. `12` only reads the Gold tables and runs last.

**Run with the Job.** The Job `etl_flights_pipeline` runs the same notebooks from the Git folder on serverless compute, one task per notebook. `02` is left out because it writes nothing. The task dependencies follow the table above:

- `01` → `01b` → `03`, and `04` after `01`
- `05` after `03` and `04`
- `06` and `07` after `05`
- `08` after `06` and `07`
- `09` and `10` after `08`
- `11` after `09` and `10`
- `12` after `11`

The Job parameters are `catalog`, `schema` and `raw_path`, the three widgets of `00_setup`. To launch it: Workflows → Jobs → `etl_flights_pipeline` → Run now. If `08` fails, the tasks after it do not run.

Job runs used for the report: the two runs of 20/12/2026, before the Part 1 corrections (screenshots in `docs/`). After the corrections, the notebooks were run by hand on 23/12/2026. For the six Gold tables, `11_gold_rerun_check` saved the same row count, measure total and content hash as in the second Job run, so the corrections did not change Gold.

The notebooks in this repository were run by hand from `00` to `12` and exported with their outputs. A Job run keeps its outputs on the run page and not in the notebook.

**Tables after a complete run.** All are Delta tables in `workspace.etl_flights`.

| Layer | Table | One row per | Content |
|---|---|---|---|
| Bronze | `bronze_flights`, `bronze_airports`, `bronze_airlines`, `bronze_airport_id_lookup` | source record | Every source column as text, plus `_corrupt_record` and the load fields `_source_file`, `_source_path`, `_source_file_size`, `_ingested_at`, `_run_id` and `_source_checksum` (checksum of the content of the file) |
| Bronze | `bronze_load_log` | raw file and run | Run ID, file, size, checksum, records counted in the file, rows saved in Bronze and whether they match. Written with `append` by `01` and `01b` |
| Silver | `silver_flights_aux` | scheduled flight | Every flight, typed and cleaned. `airport_code_mapped` is true when its origin or destination code (or both) was translated from a BTS ID. Input of the quality checks |
| Silver | `silver_flights` | scheduled flight | Flights that pass every blocking check. Input of Gold |
| Silver | `silver_airlines` | airline | Clean airline dimension |
| Silver | `silver_airports` | airport | Clean airport dimension, with `MISSING_COORDINATES` |
| Quality | `silver_flights_quarantine` | rejected flight | Flights that fail a blocking check, with the checks they fail |
| Quality | `dq_results` | quality check | Records checked, failures, failure rate and action taken |
| Gold | `dim_airline` | airline | Surrogate key `airline_key`, code and name |
| Gold | `dim_airport` | airport | Surrogate key `airport_key`, code, name, city, state, coordinates and `missing_coordinates`. Used twice, for origin and destination |
| Gold | `dim_date` | day of 2015 | `date_key`, date, quarter, month, day of week and weekend flag. Every day of the year, also days without flights |
| Gold | `fact_flights` | scheduled flight | Flight key, the four dimension keys, delays, the five delay causes, cancellation, diversion, distance and scheduled departure hour |
| Gold | `gold_airline_month` | airline × month | BQ1: cancellation rate, on-time rate, mean arrival delay and the share of each delay cause |
| Gold | `gold_airport_month_hour` | origin airport × month × scheduled departure hour | BQ2: cancellation rate, departure delay rate, mean departure delay and `meets_min_flights` |
| Gold | `gold_run_checks` | Gold table and run | Row count and totals of the main measures of each Gold table, with `RUN_ID` |

## 5. How to repeat the run safely

Every table except `bronze_load_log` and `gold_run_checks` is written with `mode("overwrite")`. The data is a closed year that does not change, so each run is a full load: rerunning a notebook replaces its tables from the full input, without appending duplicate copies.

`bronze_load_log` is written with `append` because it is the record of the Bronze loads: each run of `01` and `01b` adds one row per file, while the Bronze tables only keep the last load. A second run adds rows with a new `run_id` and does not change the data of any other table.

`gold_run_checks` is written with `append` because it keeps the history of runs. `11` compares the last two runs and stops with an error if any Gold table changed its row count or its totals. Two runs of the Job in a row show that repeating the run gives the same Gold tables.

No notebook overwrites a table it reads. `03` writes `silver_flights_aux` and `05` reads it to write `silver_flights`. If `05` read and wrote the same table, a second run would start from records already filtered and give a different result.

`08` stops the run before `09` and `10` if `fact_flights` does not hold exactly the flights of `silver_flights`, if a key has no row in its dimension or if a measure total changed.

The original CSV files remain unchanged.

Between two runs only the run fields change: `_ingested_at` and `_run_id` in Bronze, `_silver_run_ts` in Silver, `_gold_run_ts` in Gold and `run_id` in `dq_results`. `11` leaves these columns out of its comparison.

**Limitation.** Every run reads the complete files again. If new months arrived, the plan is to load one month at a time with `MERGE` on `FLIGHT_KEY`, which updates the flights already loaded and inserts the new ones. `append` would duplicate every flight of a month loaded twice. The incremental load is not implemented.

## Change log since Part 1

The first five rows apply the lecturer's comments on Part 1. They add load fields to Bronze and change where and how two checks are written. They do not change the rows or the values of the Silver and Gold tables. The report V1 is delivered unchanged next to the final report.

| Change | Why | Where |
|---|---|---|
| Each Bronze table gets `_run_id`, `_source_file_size` and `_source_checksum` (sum of an `xxhash64` per record), and each load adds one row per file to the new table `bronze_load_log`, written with `append` | Lecturer's comment: keep a record of each Bronze load. The Bronze tables are overwritten, so only an `append` table keeps the earlier loads | `00_setup`, `01`, `01b` |
| `01` and `01b` count the records of each CSV with a separate read and compare them with the rows saved in Bronze. The counts of the manifest (`EXPECTED_ROWS`) are now a second check | Lecturer's comment: the Bronze check compared the saved rows with numbers typed in `00_setup`, not with the file that was loaded | `00_setup`, `01`, `01b` |
| `airport_code_mapped` is true when the origin or the destination code (or both) was translated. The code used to look only at the origin. The code, the column comments, the Gold dictionary and the report use this definition | Lecturer's comment: the meaning of the flag was not clear. The 486,165 October flights have both codes translated, so no value changes | `03`, `07`, `12`, report |
| The relationship checks run only in `05_silver_quality` (R-01 to R-03, against `silver_airlines` and `silver_airports`). `03` no longer checks the codes against the Bronze tables | Lecturer's comment: the same foreign keys were checked in two notebooks | `03`, `05` |
| ETL flow diagram redrawn on a full landscape page, with the Gold layer | Lecturer's comment: the steps were hard to read in the PDF | Report |
| Table names of the Gold layer and of `gold_run_checks` | Gold notebooks do not write table names by hand, as in Part 1 | `00_setup` |
| `DELAY_THRESHOLD_MIN` and `MIN_FLIGHTS_CELL` | `09`, `10` and the cross validation use the same definitions | `00_setup` |
| `FLIGHT_KEY` with the 8 key columns | `08` and `11` compare flights with the key that `02_silver_profiling` found unique | `00_setup` |
| `add_gold_metadata`, which adds `_gold_run_ts` | Same run field as `_silver_run_ts` in Silver | `00_setup` |
| The aircraft question and its table `gold_delay_propagation` dropped | Not enough time, and the brief asks for two questions. It stays in the report as future work | `00_setup`, report |

## Contribution record

**Part 1**

| Member | Notebooks and tasks | Reviewed and merged |
|---|---|---|
| Carlos Rodrigo | `00_setup`, `05_silver_quality`, README. Integration: `03` writes `silver_flights_aux`, BTS file added to `00_setup`. Complete run and export of the notebooks | `03_silver_flights`, `04_silver_dimensions` |
| Jose Miguel Serrano | `01b_bronze_airport_lookup` (October fix), `02_silver_profiling`, `03_silver_flights` (types, timestamps, key, column comments) | `00_setup`, `01_bronze_ingestion` |
| Javier González | `01_bronze_ingestion`, technical report V1 | `01b_bronze_airport_lookup`, `02_silver_profiling`, `05_silver_quality` |
| Alejandro Alcázar | Source manifest, `04_silver_dimensions`, data dictionary | README |

**Part 2**

| Member | Notebooks and tasks | Reviewed and merged |
|---|---|---|
| Carlos Rodrigo | `00_setup` (Gold names, business rules, `add_gold_metadata`), `08_gold_validate`, README. Corrections of Part 1 in `00_setup`, `01`, `01b`, `03` and `05`. Report: context and changes, ETL flow diagram, load strategy, ETL versus ELT, OLTP versus OLAP, conclusions and final assembly. Complete run and export of the notebooks | `07_gold_fact_flights`, `11_gold_rerun_check` |
| Jose Miguel Serrano | `07_gold_fact_flights`, `11_gold_rerun_check`, Job `etl_flights_pipeline` and its two runs. Report: integration, bottleneck, lineage and risks | `00_setup`, `08_gold_validate` |
| Javier González | `06_gold_dimensions`, `10_gold_airport_month_hour`, value of `MIN_FLIGHTS_CELL`, independent validation of BQ1 in `09`. Report: Gold model and BQ2 results | `09_gold_airline_month` |
| Alejandro Alcázar | `09_gold_airline_month`, independent validation of BQ2 in `10`, Gold data dictionary. Report: BQ1 results | `06_gold_dimensions`, `10_gold_airport_month_hour` |

The commit history of the repository shows the work of each member: https://github.com/CarlosCUNEF/etl-databricks/commits/main

**References:** [Kaggle source and licence](https://www.kaggle.com/datasets/usdot/flight-delays) · [BTS TranStats](https://www.transtats.bts.gov/) · [Delta Lake tables](https://docs.databricks.com/aws/en/delta/) · [Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/) · [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/) · [Delta MERGE](https://docs.databricks.com/aws/en/delta/merge)
