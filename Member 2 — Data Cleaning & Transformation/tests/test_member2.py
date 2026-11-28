import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cleaner import clean_weather  # noqa: E402
from dedup import deduplicate  # noqa: E402
from loader import load_all, load_snapshot, discover_snapshot_files  # noqa: E402
from pipeline import run  # noqa: E402

VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m", "weather_code"]


def make_payload(city_key="cairo", extracted="2026-11-24T21:47:36Z", hours=48, overrides=None, times=None):
    start = pd.Timestamp("2026-10-21T00:00")
    t = times or [(start + pd.Timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(hours)]
    n = len(t)
    hourly = {
        "time": t,
        "temperature_2m": [20.0 + i * 0.1 for i in range(n)],
        "relative_humidity_2m": [60.0] * n,
        "precipitation": [0.0] * n,
        "wind_speed_10m": [10.0] * n,
        "weather_code": [0] * n,
    }
    for col, changes in (overrides or {}).items():
        for i, v in changes.items():
            hourly[col][i] = v
    return {
        "metadata": {"city": city_key.title(), "city_key": city_key, "extracted_at_utc": extracted},
        "original_api_response": {"hourly": hourly},
    }


def write(raw, city, name, payload):
    d = Path(raw) / city
    d.mkdir(parents=True, exist_ok=True)
    p = d / name
    p.write_text(json.dumps(payload), encoding="utf-8")
    return p


def tree_hash(root):
    h = hashlib.sha256()
    for p in sorted(Path(root).rglob("*")):
        if p.is_file():
            h.update(p.relative_to(root).as_posix().encode())
            h.update(p.read_bytes())
    return h.hexdigest()


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.raw = Path(self._tmp.name) / "raw_data"
        self.out = Path(self._tmp.name) / "out"
        self.raw.mkdir()

    def tearDown(self):
        self._tmp.cleanup()

    def pipeline_frames(self, **kw):
        df, rep = load_all(self.raw)
        dd, conflicts, summary = deduplicate(df)
        return dd, conflicts, summary, rep


class TestLoader(Base):
    def test_metadata_and_utc_time(self):
        p = write(self.raw, "cairo", "a.json", make_payload(hours=3))
        df, warns, _ = load_snapshot(p, self.raw)
        self.assertEqual(df["city_name"].iloc[0], "Cairo")
        self.assertEqual(df["city_key"].iloc[0], "cairo")
        self.assertEqual(str(df["time"].dt.tz), "UTC")
        self.assertEqual(str(df["extracted_at_utc"].dt.tz), "UTC")
        self.assertEqual(df["source_file"].iloc[0], "cairo/a.json")
        self.assertEqual(warns, [])

    def test_tmp_files_ignored_and_bad_file_isolated(self):
        write(self.raw, "cairo", "good.json", make_payload(hours=3))
        write(self.raw, "cairo", ".tmp_partial.json", {"junk": 1})
        (self.raw / "cairo" / "broken.json").write_text("{not json", encoding="utf-8")
        write(self.raw, "aswan", "short.json", {**make_payload("aswan", hours=3)})
        bad = make_payload("aswan", hours=3)
        bad["original_api_response"]["hourly"]["precipitation"].pop()
        write(self.raw, "aswan", "misaligned.json", bad)
        names = [p.name for p in discover_snapshot_files(self.raw)]
        self.assertNotIn(".tmp_partial.json", names)
        df, rep = load_all(self.raw)
        self.assertEqual(rep.files_loaded, 2)  # good + short(valid)
        self.assertEqual({f["file"] for f in rep.failed_files}, {"cairo/broken.json", "aswan/misaligned.json"})
        self.assertEqual(len(df), 6)

    def test_null_time_is_quarantined_not_lost(self):
        pl = make_payload(hours=4)
        pl["original_api_response"]["hourly"]["time"][2] = None
        write(self.raw, "cairo", "a.json", pl)
        df, rep = load_all(self.raw)
        self.assertEqual(len(df), 3)
        self.assertEqual(len(rep.quarantined), 1)


class TestDedup(Base):
    def test_identical_snapshots_collapse_with_lineage(self):
        write(self.raw, "cairo", "old.json", make_payload(extracted="2026-11-24T10:00:00Z"))
        write(self.raw, "cairo", "new.json", make_payload(extracted="2026-11-24T20:00:00Z"))
        dd, conflicts, summary, _ = self.pipeline_frames()
        self.assertEqual(len(dd), 48)
        self.assertEqual(summary["duplicated_keys"], 48)
        self.assertEqual(summary["identical_duplicate_keys"], 48)
        self.assertEqual(summary["conflicting_keys"], 0)
        self.assertTrue(conflicts.empty)
        self.assertTrue((dd["source_file"] == "cairo/new.json").all())
        self.assertTrue((dd["superseded_sources"] == "cairo/old.json").all())
        self.assertTrue((dd["snapshot_count"] == 2).all())

    def test_latest_extracted_at_wins_not_filename_order(self):
        # filename of the OLDER extraction sorts last alphabetically
        write(self.raw, "cairo", "z_older.json",
              make_payload(extracted="2026-11-24T10:00:00Z", overrides={"temperature_2m": {5: 99.0}}))
        write(self.raw, "cairo", "a_newer.json",
              make_payload(extracted="2026-11-24T20:00:00Z", overrides={"temperature_2m": {5: 25.5}}))
        dd, conflicts, summary, _ = self.pipeline_frames()
        row = dd.iloc[5]
        self.assertEqual(row["temperature_2m"], 25.5)
        self.assertEqual(row["source_file"], "cairo/a_newer.json")
        self.assertEqual(summary["conflicting_keys"], 1)
        self.assertEqual(len(conflicts), 1)
        self.assertEqual(conflicts.iloc[0]["differing_columns"], "temperature_2m")
        self.assertEqual(conflicts.iloc[0]["null_vs_value_columns"], "")
        self.assertTrue(row["has_snapshot_conflict"])

    def test_latest_null_is_reported_not_silently_filled(self):
        write(self.raw, "cairo", "old.json", make_payload(extracted="2026-11-24T10:00:00Z"))
        write(self.raw, "cairo", "new.json",
              make_payload(extracted="2026-11-24T20:00:00Z", overrides={"precipitation": {3: None}}))
        dd, conflicts, summary, _ = self.pipeline_frames()
        self.assertTrue(pd.isna(dd.iloc[3]["precipitation"]))
        self.assertEqual(summary["null_vs_value_keys"], 1)
        self.assertEqual(conflicts.iloc[0]["null_vs_value_columns"], "precipitation")

    def test_cities_do_not_collide_and_partial_overlap(self):
        write(self.raw, "cairo", "a.json", make_payload("cairo", hours=24))
        write(self.raw, "aswan", "a.json", make_payload("aswan", hours=24))
        later = [(pd.Timestamp("2026-10-21T12:00") + pd.Timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(24)]
        write(self.raw, "cairo", "b.json", make_payload("cairo", extracted="2026-11-25T00:00:00Z", times=later))
        dd, _, summary, _ = self.pipeline_frames()
        self.assertEqual(len(dd[dd.city_key == "aswan"]), 24)
        self.assertEqual(len(dd[dd.city_key == "cairo"]), 36)  # 24 + 24 - 12 overlap
        self.assertEqual(summary["duplicated_keys"], 12)

    def test_duplicate_hour_inside_one_file(self):
        t = ["2026-10-21T00:00", "2026-10-21T01:00", "2026-10-21T01:00"]
        write(self.raw, "cairo", "a.json", make_payload(times=t, overrides={"temperature_2m": {2: 31.0}}))
        dd, _, summary, _ = self.pipeline_frames()
        self.assertEqual(len(dd), 2)
        self.assertEqual(dd.iloc[1]["temperature_2m"], 31.0)  # later row in same file wins


class TestCleaning(Base):
    def clean(self, payload, **kw):
        write(self.raw, "cairo", "a.json", payload)
        dd, *_ = self.pipeline_frames()
        return clean_weather(dd, **kw)

    def test_nulls_preserved_rows_kept_and_flagged(self):
        pl = make_payload(hours=10, overrides={"precipitation": {4: None}, "weather_code": {4: None}})
        df, rep = self.clean(pl)
        self.assertEqual(len(df), 10)
        self.assertTrue(df.loc[4, "is_missing_precipitation"])
        self.assertTrue(pd.isna(df.loc[4, "precipitation"]))  # NOT turned into 0
        self.assertTrue(pd.isna(df.loc[4, "weather_code"]))   # categorical: never imputed
        self.assertEqual(str(df["weather_code"].dtype), "Int64")
        self.assertFalse(df["is_missing_temperature_2m"].any())

    def test_short_gap_interpolated_and_flagged(self):
        pl = make_payload(hours=10, overrides={"temperature_2m": {3: None, 4: None}})
        df, _ = self.clean(pl)
        self.assertEqual(df.loc[3, "temperature_2m"], 20.3)
        self.assertEqual(df.loc[4, "temperature_2m"], 20.4)
        self.assertTrue(df.loc[3:4, "is_imputed_temperature_2m"].all())
        self.assertTrue(df.loc[3:4, "is_missing_temperature_2m"].all())

    def test_long_gap_left_null_entirely(self):
        pl = make_payload(hours=12, overrides={"temperature_2m": {i: None for i in range(3, 8)}})  # 5 > 3
        df, _ = self.clean(pl)
        self.assertTrue(df.loc[3:7, "temperature_2m"].isna().all())
        self.assertFalse(df["is_imputed_temperature_2m"].any())

    def test_edges_not_extrapolated(self):
        pl = make_payload(hours=6, overrides={"temperature_2m": {0: None, 5: None}})
        df, _ = self.clean(pl)
        self.assertTrue(pd.isna(df.loc[0, "temperature_2m"]))
        self.assertTrue(pd.isna(df.loc[5, "temperature_2m"]))

    def test_absent_hours_are_not_bridged(self):
        # hours 3 and 4 are missing as ROWS, and hour 5 is null: no row invented,
        # and the null cannot borrow across a 3-hour hole of absent timestamps.
        t = [f"2026-10-21T{h:02d}:00" for h in (0, 1, 2, 5, 6, 7)]
        pl = make_payload(times=t, overrides={"temperature_2m": {3: None}})
        df, _ = self.clean(pl, max_gap_hours=2)
        self.assertEqual(len(df), 6)
        self.assertTrue(pd.isna(df.loc[3, "temperature_2m"]))

    def test_no_impute_mode(self):
        pl = make_payload(hours=10, overrides={"temperature_2m": {3: None}})
        df, rep = self.clean(pl, impute=False)
        self.assertTrue(pd.isna(df.loc[3, "temperature_2m"]))
        self.assertEqual(rep["per_column"]["temperature_2m"]["imputed"], 0)

    def test_out_of_range_becomes_null_and_flagged(self):
        pl = make_payload(hours=10, overrides={
            "relative_humidity_2m": {2: 130.0}, "precipitation": {3: -1.0}, "weather_code": {4: 150}})
        df, rep = self.clean(pl, impute=False)
        for col, i in (("relative_humidity_2m", 2), ("precipitation", 3), ("weather_code", 4)):
            self.assertTrue(df.loc[i, f"is_invalid_{col}"], col)
            self.assertTrue(pd.isna(df.loc[i, col]), col)
            self.assertFalse(df.loc[i, f"is_missing_{col}"], col)
        self.assertEqual(rep["per_column"]["weather_code"]["invalid_set_to_null"], 1)


class TestEndToEnd(Base):
    def test_raw_data_untouched_and_outputs_written(self):
        write(self.raw, "cairo", "old.json", make_payload(extracted="2026-11-24T10:00:00Z"))
        write(self.raw, "cairo", "new.json",
              make_payload(extracted="2026-11-24T20:00:00Z", overrides={"temperature_2m": {1: None, 2: None}}))
        write(self.raw, "aswan", "a.json", make_payload("aswan"))
        (self.raw / "aswan" / "broken.json").write_text("oops", encoding="utf-8")
        before = tree_hash(self.raw)
        rep = run(self.raw, self.out)
        self.assertEqual(before, tree_hash(self.raw))
        self.assertEqual(rep["rows_per_city"], {"aswan": 48, "cairo": 48})
        self.assertEqual(rep["files"]["failed"][0]["file"], "aswan/broken.json")
        for name in ("weather_clean.csv", "weather_staging.csv", "dedup_conflicts.csv", "quality_report.json"):
            self.assertTrue((self.out / name).exists(), name)
        clean = pd.read_csv(self.out / "weather_clean.csv")
        self.assertFalse(clean.duplicated(["city_key", "time"]).any())
        for col in ("source_file", "extracted_at_utc", "snapshot_count", "superseded_sources"):
            self.assertIn(col, clean.columns)
        staging = pd.read_csv(self.out / "weather_staging.csv")
        self.assertEqual(list(staging.columns), [
            "city", "city_key", "recorded_at", "temperature_celsius", "relative_humidity_pct",
            "precipitation_mm", "wind_speed_kmh", "weather_code", "extracted_at"])


if __name__ == "__main__":
    unittest.main()
