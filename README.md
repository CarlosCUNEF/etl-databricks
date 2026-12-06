# US flight delays 2015 · ETL group project

**Group:** Carlos Rodrigo, Alejandro Alcázar, Jose Miguel Serrano, Javier González.

**Repository:** https://github.com/CarlosCUNEF/etl-databricks

**Scope of Part 1:** Bronze and Silver layers, quality checks and a repeatable run for the 2015 US domestic flights. Gold is built in Part 2.

Sections 1 to 5 follow the README checklist of the brief. The last section is the contribution record.

## Source manifest

| File | Source | Accessed | Terms of use | Format | Records | Size (bytes) | Columns | One row per |
|---|---|---|---|---|---|---|---|---|
| `flights.csv` | Kaggle, [2015 Flight Delays and Cancellations](https://www.kaggle.com/datasets/usdot/flight-delays), published by `usdot`. Original data: U.S. Department of Transportation, Bureau of Transportation Statistics (BTS) | 24 Nov 2026, checked again on 2 Dec 2026 | CC0: Public Domain | CSV, header, comma | 5,819,079 | 592,406,591 | 31 | scheduled flight |
| `airports.csv` | Same dataset | 24 Nov 2026 | CC0: Public Domain | CSV, header, comma | 322 | 23,867 | 7 | airport |
| `airlines.csv` | Same dataset | 24 Nov 2026 | CC0: Public Domain | CSV, header, comma | 14 | 359 | 2 | airline |
| `T_MASTER_CORD.csv` | BTS TranStats, Aviation Support Tables, Master Coordinate. TODO: exact download URL | 3 Dec 2026 | U.S. Government work, public domain | CSV, header, comma, quoted text | 20,303 | 4,048,134  | 28 | airport ID and validity period |

Record counts exclude the header. They were checked in Databricks against the files in the volume, and the Bronze tables have the same counts.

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

The owner of the schema has all of them.

## 3. Paths and table names to configure

`00_setup` holds every path and table name. Three widgets set the location:

| Widget | Default |
|---|---|
| `catalog` | `workspace` |
| `schema` | `etl_flights` |
| `raw_path` | `/Volumes/workspace/etl_flights/raw` |

To run the project in another catalog or schema, change the widgets or pass them as Job parameters. Table names are built from these values with `table_name` (for example `BRONZE_FLIGHTS` or `SILVER_FLIGHTS_AUX`), so no notebook writes a path or a table name by hand.

Every notebook starts with `%run ./00_setup`. The setup stops the run if the schema or one of the four raw files is missing.

## 4. Order of execution

| Step | Notebook | Reads | Writes |
|---|---|---|---|
| 0 | `00_setup` | Widgets | Nothing: variables and helper functions. Every notebook runs it with `%run` |
| 1 | `01_bronze_ingestion` | `flights.csv`, `airports.csv`, `airlines.csv` | `bronze_flights`, `bronze_airports`, `bronze_airlines` |
| 2 | `01b_bronze_airport_lookup` | `T_MASTER_CORD.csv`, `bronze_flights`, `bronze_airports` | `bronze_airport_id_lookup` |
| 3 | `02_silver_profiling` | `bronze_flights` | Nothing: profiling only |
| 4 | `03_silver_flights` | `bronze_flights`, `bronze_airport_id_lookup`, `bronze_airports`, `bronze_airlines` | `silver_flights_aux` |
| 5 | `04_silver_dimensions` | `bronze_airlines`, `bronze_airports` | `silver_airlines`, `silver_airports` |
| 6 | `05_silver_quality` | `silver_flights_aux`, `silver_airlines`, `silver_airports` | `silver_flights`, `silver_flights_quarantine`, `dq_results` |

`04` only needs Bronze, so it can run at any point after `01`. `05` needs `03` and `04`. `02` writes nothing: it records the profiling behind the decisions of `03`.

**Tables after a complete run.** All are Delta tables in `workspace.etl_flights`.

| Layer | Table | One row per | Content |
|---|---|---|---|
| Bronze | `bronze_flights`, `bronze_airports`, `bronze_airlines`, `bronze_airport_id_lookup` | source record | Every source column as text, plus `_corrupt_record` and the source fields `_source_file`, `_source_path`, `_ingested_at` |
| Silver | `silver_flights_aux` | scheduled flight | Every flight, typed and cleaned. Input of the quality checks |
| Silver | `silver_flights` | scheduled flight | Flights that pass every blocking check. Input of Gold |
| Silver | `silver_airlines` | airline | Clean airline dimension |
| Silver | `silver_airports` | airport | Clean airport dimension, with `MISSING_COORDINATES` |
| Quality | `silver_flights_quarantine` | rejected flight | Flights that fail a blocking check, with the checks they fail |
| Quality | `dq_results` | quality check | Records checked, failures, failure rate and action taken |

## 5. How to repeat the run safely

Every table is written with `mode("overwrite")`. This is an initial full-load replacement: rerunning a notebook replaces its tables from the full input, without appending duplicate copies.

No notebook overwrites a table it reads. `03` writes `silver_flights_aux` and `05` reads it to write `silver_flights`. If `05` read and wrote the same table, a second run would start from records already filtered and give a different result.

The original CSV files remain unchanged.

Between two runs only the run fields change: `_ingested_at` in Bronze, `_silver_run_ts` in Silver and `run_id` in `dq_results`.

**Limitation.** Every run reads the complete files again. An incremental load by month will need a different write policy. It is planned for Part 2.

## Contribution record

| Member | Notebooks and tasks | Reviewed and merged |
|---|---|---|
| Carlos Rodrigo | `00_setup`, `05_silver_quality`, README. Integration: `03` writes `silver_flights_aux`, BTS file added to `00_setup`. Complete run and export of the notebooks | `03_silver_flights`, `04_silver_dimensions` |
| Jose Miguel Serrano | `01b_bronze_airport_lookup` (October fix), `02_silver_profiling`, `03_silver_flights` (types, timestamps, key, column comments) | `00_setup`, `01_bronze_ingestion` |
| Javier González | `01_bronze_ingestion`, technical report V1 | `01b_bronze_airport_lookup`, `02_silver_profiling`, `05_silver_quality` |
| Alejandro Alcázar | Source manifest, `04_silver_dimensions`, data dictionary | README |

The commit history of this repository shows the work of each member.

**References:** [Kaggle source and licence](https://www.kaggle.com/datasets/usdot/flight-delays) · [BTS TranStats](https://www.transtats.bts.gov/) · [Delta Lake tables](https://docs.databricks.com/aws/en/delta/) · [Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/)
