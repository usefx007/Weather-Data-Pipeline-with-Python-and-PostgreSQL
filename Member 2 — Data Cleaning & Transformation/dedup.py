"""Snapshot deduplication on (city_key, time) with full lineage.

Policy (documented in README):
  * Snapshots are NOT merged blindly. Every duplicated (city_key, time) group
    is inspected first; value differences are recorded in a conflict report.
  * Winner = row from the snapshot with the latest `extracted_at_utc`
    (ties broken by source_file, then row_in_file, so the result is deterministic).
  * The winner is kept as a whole record (no cell-by-cell mixing of snapshots).
    If the winner is null where an older snapshot had a value, that is reported
    as `null_vs_value`, never silently filled.
  * Lineage columns on every output row: source_file, extracted_at_utc,
    snapshot_count, superseded_sources.
"""
from __future__ import annotations

import pandas as pd

from loader import HOURLY_VARIABLES

KEY = ["city_key", "time"]
CONFLICT_COLUMNS = [
    "city_key", "time", "n_snapshots", "winner_source", "winner_extracted_at_utc",
    "differing_columns", "null_vs_value_columns", "all_sources",
]


def deduplicate(df: pd.DataFrame):
    """Return (deduplicated_df, conflicts_df, summary_dict)."""
    if df.empty:
        out = df.copy()
        for c in ("snapshot_count", "superseded_sources", "has_snapshot_conflict"):
            out[c] = pd.Series(dtype="object")
        return out, pd.DataFrame(columns=CONFLICT_COLUMNS), {
            "rows_before": 0, "rows_after": 0, "duplicated_keys": 0,
            "identical_duplicate_keys": 0, "conflicting_keys": 0, "null_vs_value_keys": 0,
        }

    ordered = df.sort_values(
        [*KEY, "extracted_at_utc", "source_file", "row_in_file"], kind="stable"
    ).reset_index(drop=True)
    by_key = [ordered["city_key"], ordered["time"]]

    sources = ordered.groupby(KEY, sort=False)["source_file"].agg(list)
    n_snap = sources.map(len)

    nunique = ordered.groupby(KEY, sort=False)[HOURLY_VARIABLES].nunique(dropna=False)
    differs = nunique > 1
    has_null = ordered[HOURLY_VARIABLES].isna().groupby(by_key, sort=False).any()
    has_val = ordered[HOURLY_VARIABLES].notna().groupby(by_key, sort=False).any()
    has_null.index.names, has_val.index.names = KEY, KEY
    mixed = has_null & has_val

    winners = ordered.drop_duplicates(KEY, keep="last").set_index(KEY)
    idx = winners.index
    winners["snapshot_count"] = n_snap.reindex(idx).to_numpy()
    winners["superseded_sources"] = sources.reindex(idx).map(lambda L: ";".join(L[:-1])).to_numpy()
    d = differs.reindex(idx)
    m = mixed.reindex(idx)
    winners["has_snapshot_conflict"] = d.any(axis=1).to_numpy()

    dup_mask = winners["snapshot_count"] > 1
    conflict_mask = winners["has_snapshot_conflict"]
    conflicts = pd.DataFrame(columns=CONFLICT_COLUMNS)
    if conflict_mask.any():
        sel = winners[conflict_mask]
        conflicts = pd.DataFrame({
            "city_key": sel.index.get_level_values("city_key"),
            "time": sel.index.get_level_values("time"),
            "n_snapshots": sel["snapshot_count"].to_numpy(),
            "winner_source": sel["source_file"].to_numpy(),
            "winner_extracted_at_utc": sel["extracted_at_utc"].to_numpy(),
            "differing_columns": d[conflict_mask].apply(lambda r: ",".join(r.index[r]), axis=1).to_numpy(),
            "null_vs_value_columns": m[conflict_mask].apply(lambda r: ",".join(r.index[r]), axis=1).to_numpy(),
            "all_sources": sources.reindex(sel.index).map(";".join).to_numpy(),
        })

    out = winners.reset_index().sort_values(KEY).reset_index(drop=True)
    summary = {
        "rows_before": int(len(df)),
        "rows_after": int(len(out)),
        "duplicated_keys": int(dup_mask.sum()),
        "identical_duplicate_keys": int((dup_mask & ~conflict_mask).sum()),
        "conflicting_keys": int(conflict_mask.sum()),
        "null_vs_value_keys": int(m.any(axis=1).sum()),
    }
    return out, conflicts, summary
