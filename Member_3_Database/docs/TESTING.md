# Testing

## What was executed (sandbox without SQL Server)

`pytest` -> **55 passed, 19 skipped** (the 19 are the database integration tests, which need a live SQL Server and `RUN_DB_TESTS=1`). `RUN_DB_TESTS=1 pytest tests/test_sql_integration.py -k test_20` -> 1 passed (the CLI test does not touch the database). All 33 embedded T-SQL statements and the three SQL scripts were parsed with `sqlglot` (tsql dialect) - this proves syntax only, **not** that SQL Server accepts or correctly executes them.

## How to run the database tests (do this before sending)

1. Create a scratch database: copy `sql/01_create_database.sql`, replace `WeatherDataWarehouse` with `WeatherDataWarehouse_Test`, run it and `02_seed_cities.sql` (also edit its `USE`).
2. `set DB_NAME=WeatherDataWarehouse_Test` (or put it in `.env`), then:
   `RUN_DB_TESTS=1 pytest tests/test_sql_integration.py -v`
3. Every test runs in a transaction that is rolled back. Only `test_17_19` commits, and only on a `*_Test` database; it removes its own rows afterwards.
4. Running against the real database is possible with `RUN_DB_TESTS_ON_PRIMARY=1` (still rolled back, but it takes short table locks).

## Required-test matrix

Status key: **PASS** = executed here and passed. **NOT TESTED** = test is written but needs SQL Server; not executed.

| # | Test | Purpose | Expected | Actual | Status | Evidence / where |
|---|---|---|---|---|---|---|
| 1 | Database connection | server reachable, correct DB | row with server/db/login | not run | NOT TESTED | `test_01_database_connection` |
| 2 | Table existence | 4 in-scope tables exist | all present | not run | NOT TESTED | `test_02_tables_exist` |
| 3 | PK / FK validation | keys & unique constraints exist | present | schema script checked statically only | NOT TESTED (live) / PASS (script text) | `test_03_*`; `test_sql_static.py::test_required_constraints_present_in_schema_script` |
| 4 | CSV schema validation | missing/extra columns, types | reject / normalise | as expected | PASS | `tests/test_load_validation.py` |
| 5 | Missing-value validation | NaN rejected | `WeatherCsvValidationError` | as expected | PASS | same file |
| 6 | Duplicate detection | duplicate city/timestamp | rejected (CSV); rejected (staging) | CSV level as expected; staging level not run | PASS (CSV) / NOT TESTED (DB) | same file; `test_18_*` |
| 7 | Unknown city detection | city not in `cities` | rejected | as expected | PASS | same file |
| 8 | Staging insertion | CSV -> staging, repeat refused, replace works | 6 rows; 2nd load refused | not run | NOT TESTED | `test_08_*` |
| 9 | Incremental loading | staging -> clean | counts reported | not run | NOT TESTED | `test_09_10_*` |
| 10 | New record insertion | exactly once | inserted=3 then 0 | not run | NOT TESTED | `test_09_10_*` |
| 11 | Existing record update | newer source updates in place | updated=1, same `weather_id` | not run | NOT TESTED | `test_11_*` |
| 12 | Older source rejection | stale never overwrites | stale=1, value kept | not run | NOT TESTED | `test_12_*` |
| 13 | Unchanged record handling | no rewrite | unchanged=N, updated=0 (also NULL-safe, newer-timestamp-same-values) | not run | NOT TESTED | `test_13_*`, `13b`, `13c`; static SQL check PASS |
| 14 | Same-timestamp conflict | explicit policy | skip keeps target; error aborts | not run | NOT TESTED | `test_14_*` |
| 15 | Daily summary calculation | avg/min/max/sum, UTC days | exact values | not run | NOT TESTED | `test_15_*`, `15b` |
| 16 | Daily summary idempotency | re-run writes nothing | inserted=0, updated=0 | not run | NOT TESTED | `test_16_*`, `16b` |
| 17 | Pipeline execution | stages in order, JSON result | order validate>load>validate>summary>validate | stage order verified with database layer stubbed | PASS (orchestration) / NOT TESTED (real DB) | `test_pipeline_interface.py`, `test_17_19_*` |
| 18 | Failure handling | failed stage blocks dependents; exit codes | no later stage runs; codes 1/2/3 | as expected (stubbed) | PASS (orchestration) / NOT TESTED (DB) | `test_pipeline_interface.py`, `test_18_*` |
| 19 | Repeated pipeline execution | 2nd run changes nothing | inserted=updated=0 | stubbed: independent runs; real DB not run | NOT TESTED (DB) | `test_17_19_*` |
| 20 | Airflow integration interface | CLI contract, DAG file valid | `--help` ok; failure -> JSON + non-zero | passed; DAG file compiles; **no Airflow run** | PASS (CLI) / NOT TESTED (Airflow) | `test_20_*`, `py_compile airflow/...` |

Additional offline checks (PASS): connection URL for Windows/SQL auth, password hidden in repr, named-instance port handling, engine not created on import, setup scripts contain no `DROP/TRUNCATE/DELETE` or drive paths, every `CREATE` is guarded, `ALTER DATABASE` only in the create branch.

## Known untested risks (verify first on SQL Server)

* `sp_getapplock` with `@LockOwner='Transaction'` through pyodbc's implicit-transaction mode.
* `NOT EXISTS (SELECT ... EXCEPT SELECT ...)` correlated form, `UPDLOCK, HOLDLOCK` on a `LEFT JOIN` inside `UPDATE ... FROM`.
* `#temp` table lifetime across several `execute()` calls on one pooled connection.
* `DataFrame.to_sql` into `datetimeoffset` columns inside a caller-owned transaction (worked in the original notebook with an `engine.begin()` transaction).
