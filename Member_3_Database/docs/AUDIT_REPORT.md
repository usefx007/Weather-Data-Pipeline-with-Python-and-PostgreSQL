# Engineering Audit - Member 3 (Database Engineering)

Scope: `cities`, `staging_weather`, `weather_clean`, `daily_summary`, the `src/` modules, SQL scripts, orchestration, Airflow readiness, security, documentation. Raw-data ingestion is out of scope and not assessed.

Evidence labels: **Verified** = executed here. **Inferred** = from reading code/scripts. **Untested** = needs a live SQL Server or Airflow. The audit environment had no SQL Server, so **no SQL was executed against a database** and the historical counts (3,600 / 3,600 / 150 ...) were not re-verified.

## A. Executive summary

The submitted archive could not run: `src/incremental_load.py` was a pasted notebook cell (self-import, no functions), so `run_pipeline.py` failed with `ImportError`. The only real implementation survived in a stale `.pyc` and was the old MERGE that rewrote every matched row; the "newer fix" was not in the archive. Daily summary had the same rewrite-everything pattern, validation hard-coded `5` cities and ran after data was committed, there was no `.gitignore`/`.env.example`/tests/ERD, Windows Authentication was hard-coded, and the setup script silently changed settings of an existing database.

All of these were fixed in code (below). The fixes are **statically checked and unit-tested, but the database-facing behaviour is Untested** until `tests/test_sql_integration.py` is run on SQL Server (instructions in `docs/TESTING.md`).

## B. Database design review (Inferred from scripts)

| Table | Assessment |
|---|---|
| cities | Good: PK, unique `city_key`, lat/long CHECKs. Latitude/longitude never seeded (nullable, unused by the pipeline). |
| staging_weather | Weak by design: no unique key, no CHECKs, no FK. Duplicates/bad values are caught by Python and by the validation gate, not by the database. Optional hardening script provided (`sql/optional_03_staging_hardening.sql`, not auto-run). |
| weather_clean | Good: `UQ_weather_city_time` supports idempotent loading and seeks; FK; CHECKs on humidity, precipitation, wind, weather code. No load-audit columns; `extracted_at` (whole seconds) is the only version signal. |
| daily_summary | Good: `UQ_daily_city_date`, FK. No `reading_count`, so partial days are only detectable by recomputing (a warning check does this). No CHECKs (min <= avg <= max is checked by validation). |

Schema was **not modified**; the setup script is now re-runnable, guarded and path-free. Note: the brief says 120 readings per city - the data (3,600 rows / 5 cities / 30 days) means **720 hourly readings per city**; 150 summary rows is consistent.

## C. Python code review

| Module | Findings | Status |
|---|---|---|
| database.py | Hard-coded Windows auth; import-time engine; hard-coded certificate trust; no SQL-auth path | Fixed: env-driven `DB_AUTH`, lazy cached engine (`engine` import still works), `pool_recycle`, encrypt/trust flags, transaction helper, application lock |
| load_weather.py | naive timestamps silently treated as UTC; no range checks; check-then-act race on staging; fractional `weather_code` accepted | Fixed: naive timestamps rejected (opt-in `assume_utc`), range checks, one locked transaction, integer check, whole-second flooring |
| incremental_load.py | **Broken file**; old logic rewrote unchanged rows, no stale protection, no conflict handling, validation outside the transaction | Rebuilt (see D) |
| daily_summary.py | Unconditional UPDATE of every day; returns only a count | Fixed: changed-only writes; returns inserted/updated/unchanged/total |
| data_validation.py | hard-coded 5 cities; required non-empty staging always; no reconciliation/range checks; ran after commit | Fixed: staged scopes, severities, reconciliation, range, staging-vs-clean, warnings, `expected_cities` parameter |
| run_pipeline.py | prints only; DataFrame in return value; no failure contract | Fixed: logging to stderr, JSON-safe results, per-stage tasks, CLI with exit codes |

## D. SQL correctness

* **Incremental load** (Inferred + static tests): rows are classified into insert / unchanged / update / stale / conflict using a NULL-safe `EXCEPT` comparison and `extracted_at` ordering; only `update` and `insert` rows are written; the written row counts are checked against the classification and mismatches roll back. `MERGE` was dropped (known concurrency edge cases and no per-action counts). Target rows are read with `UPDLOCK, HOLDLOCK` under a transaction-scoped application lock; the unique constraint is the backstop.
* **Policy decision (confirm with the team):** identical values with a newer `extracted_at` count as *unchanged* and are not rewritten, so `weather_clean.extracted_at` records when the *values* last changed, not the last extraction.
* **Daily summary:** UTC day via `SWITCHOFFSET(...,'+00:00')`; AVG/MIN/MAX/SUM computed into a temp table typed like the target (same rounding as before); classified and written only when new/changed. Optional `since_date` limits recomputation to a sargable range on `IX_weather_recorded_at`.
* **Performance:** full recompute each run is fine at 3,600 rows; `since_date` exists for growth.

## E. Testing results

See `docs/TESTING.md` for the 20-row matrix. Summary: **55 offline tests PASS; 19 database tests written but NOT TESTED** (no SQL Server available); Airflow NOT TESTED.

## F. Critical issues found

| ID | Issue | Priority | Status |
|---|---|---|---|
| C1 | `incremental_load.py` not valid code -> pipeline `ImportError` | P0 | Fixed (Verified: modules import; stubs-based pipeline tests pass) |
| C2 | Old MERGE rewrote all 3,600 unchanged rows; "newer fix" absent | P0 | Fixed (Untested on SQL Server) |
| C3 | No stale-data protection / same-timestamp handling | P0 | Fixed (Untested on SQL Server) |
| C4 | Source validation outside the load transaction; no concurrency control | P1 | Fixed (Untested) |
| C5 | Validation ran after summary commit; hard-coded city count | P1 | Fixed (gates before each dependent stage) |
| C6 | Setup script altered settings of an existing database; not re-runnable | P1 | Fixed (Verified statically) |

## G. Performance

Removed full-table rewrites in both stages; uses existing unique indexes for matching; one round trip per stage statement; staging insert unchanged (`to_sql`, chunk 500; `fast_executemany` left off deliberately - enable and test if loads grow large).

## H. Security

* Fixed: `.gitignore` (excludes `.env`, data, bytecode, checkpoints), `.env.example`, no hard-coded user paths (old notebooks contained `C:\Users\Usef\...`), SQL-auth support so credentials can live in a secret store, password never rendered (test), only static SQL (Verified by reading), no raw SQL from data.
* Remaining: `DB_TRUST_SERVER_CERTIFICATE` defaults to `yes` (local dev); real deployments need a trusted certificate. Use a least-privilege SQL login (grants listed in `docs/AIRFLOW_HANDOFF.md`). If a real `.env` was ever committed to GitHub, rotate the password and purge history - this archive did not contain one.

## I. Airflow readiness

Interface, exit codes and idempotency are defined and unit-tested at the CLI level; an example DAG exists. **No Airflow run has occurred.** Blockers to know: Windows Authentication cannot be used from Linux/Docker (use `DB_AUTH=sql`); the worker needs ODBC Driver 18; SQLAlchemy 2.x vs Airflow 2.x pins - run via BashOperator/virtualenv. Details: `docs/AIRFLOW_HANDOFF.md`.

## J. Deliverables checklist

| Deliverable | Status |
|---|---|
| SQL create script / seed script | Present, re-runnable |
| Python modules | Present |
| Notebook | Replaced by a thin driver (no hard-coded paths) |
| requirements.txt / .env.example / .gitignore | Present |
| README, ERD, testing, Airflow handoff | Present (`docs/`) |
| Passing database tests | **Missing - run `tests/test_sql_integration.py` on a `_Test` database and record the result** |
| Real Airflow execution | **Missing (Member 5)** |
| Re-verification of 3,600 / 150 counts | **Missing - run the pipeline against the real database** |

## K. Scores (provisional - database-facing items assume the integration tests pass)

| Area | Before | Now |
|---|---:|---:|
| Database design | 6.5 | 7.0 |
| SQL implementation | 3.0 | 8.0 |
| Python code quality | 4.0 | 8.5 |
| Incremental loading | 2.0 | 8.0 |
| Daily aggregation | 6.0 | 8.0 |
| Data quality | 5.0 | 8.5 |
| Security | 4.0 | 7.5 |
| Testing | 1.0 | 6.5 |
| Performance | 4.0 | 7.5 |
| Airflow readiness | 2.0 | 6.5 |
| Documentation | 4.0 | 8.5 |
| **Overall** | **3.8** | **7.7** |

Testing and Airflow stay below 8 until the database tests and an Airflow run have actually been executed.

## L. Action plan

* **P0 - done:** C1-C3 (code). **Before sending:** run the 19 database tests; run `python -m src.run_pipeline` on the real database twice and confirm the second run reports 0 inserted / 0 updated in both stages.
* **P1 - before integration:** confirm the "unchanged ignores newer `extracted_at`" policy with the team; Member 5 validates the DAG and the SQL-auth/Docker connection.
* **P2:** run `sql/optional_03_staging_hardening.sql` after review; add `reading_count` / load-audit columns if wanted; trusted certificate and least-privilege login.
* **P3:** enable `fast_executemany` after testing; add `since_date` scheduling for large histories; CI that runs `pytest` on every push.
