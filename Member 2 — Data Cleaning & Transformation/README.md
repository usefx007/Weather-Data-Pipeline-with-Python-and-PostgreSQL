# Member 2 — Data Cleaning & Transformation (Seif Moataz)

Consumes Member 1's raw JSON snapshots (`Member 1 — Data Extraction/raw_data/*/*.json`) per `data_contract.md` v1.0.1 and produces a clean, deduplicated, lineage-preserving hourly dataset for Member 3 (PostgreSQL ingestion).

**`raw_data/` is read-only for this stage.** Files are only opened in `rb` mode; a test hashes the whole tree before/after a full run.

## Run

```bash
pip install -r "Member 2 — Data Cleaning & Transformation/requirements.txt"
python "Member 2 — Data Cleaning & Transformation/pipeline.py"            # defaults
python "Member 2 — Data Cleaning & Transformation/pipeline.py" --no-impute  # flag nulls only
```

Tests (offline, synthetic fixtures): `cd "Member 2 — Data Cleaning & Transformation" && pytest -v` (also works with `python -m unittest discover -s tests`).

## Pipeline

`loader.py` → `dedup.py` → `cleaner.py` → `pipeline.py` (writes outputs)

1. **Load** — metadata (`city` → `city_name`, `city_key`, `extracted_at_utc`) + `original_api_response.hourly` → DataFrame; `time` via `pd.to_datetime(..., utc=True)`. Adds `source_file` and `row_in_file`. `.tmp_*` files are ignored. A file that breaks the contract (bad JSON, missing/misaligned arrays, invalid `extracted_at_utc`) is reported in `quality_report.json` and skipped; other files continue. Rows with null/unparseable `time` (contract: never null) are quarantined to `quarantined_rows.csv`, not silently dropped.
2. **Deduplicate on `(city_key, time)`** — snapshots are never concatenated blindly.
   - Every duplicated key is compared across snapshots (NaN-aware) *before* a winner is chosen.
   - Winner = latest `extracted_at_utc` (ties → `source_file`, then `row_in_file`); **not** file name order.
   - The winner is kept as a whole record (no cell-by-cell mixing of snapshots).
   - Value changes between snapshots are written to `dedup_conflicts.csv` (`differing_columns`, `null_vs_value_columns`, `all_sources`). If the winner is null where an older snapshot had a value, it is reported, not filled.
3. **Clean (after dedup)**
   - Rows are never dropped because of a null sensor value.
   - `is_missing_<col>`: value was null in the raw data.
   - `is_invalid_<col>`: value outside contract range (temp −10..60, humidity 0..100, precip ≥ 0, wind ≥ 0, weather_code integer 0..99) → set to null, flagged.
   - Linear interpolation only for temperature, humidity, wind speed; only for interior gaps of ≤ `--max-gap-hours` (default 3) consecutive hours, per city; longer gaps stay fully null. Hours absent as rows count as gaps and are never invented. Flagged by `is_imputed_<col>`.
   - `precipitation` is never imputed (null ≠ 0 mm). `weather_code` is never imputed (categorical, nullable `Int64`).

## Data lineage

Every output row carries: `source_file` (winning snapshot), `extracted_at_utc`, `snapshot_count`, `superseded_sources` (`;`-separated older files for that key), `has_snapshot_conflict`, plus the null/invalid/imputed flags.

## Outputs (`output/`)

| File | Content |
|---|---|
| `weather_clean.csv` | Full cleaned dataset with lineage + flags |
| `weather_staging.csv` | Same rows mapped to the contract's `staging_raw_weather` columns |
| `dedup_conflicts.csv` | Keys whose snapshots disagree |
| `quarantined_rows.csv` | Only if rows had null `time` |
| `quality_report.json` | File counts/failures, dedup summary, per-column missing/invalid/imputed counts, rows per city |

## Assumptions to confirm with the team

- "Cleaning rules" were not specified beyond the contract, so the gap limit (3 h), the valid ranges and the latest-snapshot-wins policy are my defaults and are configurable/documented.
- Tests use synthetic payloads; run the pipeline once on the real `raw_data/` and review `quality_report.json` before sign-off.
