
# ==============================================================================
# QA & TESTING ENGINEER
# PIC: Irsyad Fadhil
# NIM: 2510514034
# Project: Weather Data Pipeline Multi-Kota Jabodetabek
# ==============================================================================

import sys
import sqlite3
import unittest
import tempfile
from pathlib import Path
from contextlib import closing

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent

sys.path.insert(0, str(PROJECT_ROOT))

from src.transform import transform_weather_data
from src.load import load_weather_data

RAW_PATH = PROJECT_ROOT / "data/raw/weather_raw.csv"

CLEAN_PATH = (
    PROJECT_ROOT / "data/processed/weather_clean.csv"
)

DB_PATH = PROJECT_ROOT / "data/weather.db"

EXPECTED_CITIES = {
    "Jakarta",
    "Bogor",
    "Depok",
    "Tangerang",
    "Bekasi"
}

REQUIRED_COLUMNS = [
    "kota",
    "time",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "kategori_cuaca",
    "avg_temp_daily",
    "total_precipitation_daily"
]

NUMERIC_COLUMNS = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "avg_temp_daily",
    "total_precipitation_daily"
]


class TestWeatherPipeline(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.raw_df = pd.read_csv(RAW_PATH)
        cls.clean_df = pd.read_csv(CLEAN_PATH)

    # ==========================================================
    # TEST 01 - Keberadaan file output
    # ==========================================================

    def test_01_file_exists(self):

        self.assertTrue(RAW_PATH.exists())
        self.assertTrue(CLEAN_PATH.exists())

        print("\n[PASS] File raw dan processed tersedia.")

    # ==========================================================
    # TEST 02 - Validasi dataset tidak kosong
    # ==========================================================

    def test_02_dataset_not_empty(self):

        self.assertFalse(self.raw_df.empty)
        self.assertFalse(self.clean_df.empty)

        print("\n[PASS] Dataset tidak kosong.")
        print("Raw rows      :", len(self.raw_df))
        print("Processed rows:", len(self.clean_df))

    # ==========================================================
    # TEST 03 - Validasi struktur kolom
    # ==========================================================

    def test_03_required_columns(self):

        self.assertEqual(
            list(self.clean_df.columns),
            REQUIRED_COLUMNS
        )

        print("\n[PASS] Seluruh kolom output sesuai.")

    # ==========================================================
    # TEST 04 - Validasi cakupan lima kota
    # ==========================================================

    def test_04_city_coverage(self):

        actual_cities = set(
            self.clean_df["kota"].unique()
        )

        self.assertEqual(
            actual_cities,
            EXPECTED_CITIES
        )

        print("\n[PASS] Seluruh kota Jabodetabek tersedia.")

    # ==========================================================
    # TEST 05 - Validasi missing values
    # ==========================================================

    def test_05_missing_values(self):

        total_missing = (
            self.clean_df.isna().sum().sum()
        )

        self.assertEqual(total_missing, 0)

        print("\n[PASS] Tidak terdapat missing values.")

    # ==========================================================
    # TEST 06 - Validasi duplikasi data
    # ==========================================================

    def test_06_duplicate_records(self):

        duplicates = self.clean_df.duplicated(
            subset=["kota", "time"]
        ).sum()

        self.assertEqual(duplicates, 0)

        print("\n[PASS] Tidak terdapat duplikasi kota dan time.")

    # ==========================================================
    # TEST 07 - Validasi timestamp
    # ==========================================================

    def test_07_timestamp(self):

        timestamps = pd.to_datetime(
            self.clean_df["time"],
            errors="coerce"
        )

        self.assertFalse(timestamps.isna().any())

        print("\n[PASS] Seluruh timestamp valid.")

    # ==========================================================
    # TEST 08 - Validasi tipe data numerik
    # ==========================================================

    def test_08_numeric_data(self):

        for column in NUMERIC_COLUMNS:

            values = pd.to_numeric(
                self.clean_df[column],
                errors="coerce"
            )

            self.assertTrue(
                np.isfinite(values).all(),
                msg=f"Nilai numerik tidak valid: {column}"
            )

        print("\n[PASS] Seluruh kolom numerik valid.")

    # ==========================================================
    # TEST 09 - Validasi rentang nilai cuaca
    # ==========================================================

    def test_09_weather_value_ranges(self):

        humidity = self.clean_df[
            "relative_humidity_2m"
        ]

        self.assertTrue(
            humidity.between(0, 100).all()
        )

        self.assertTrue(
            (self.clean_df["precipitation"] >= 0).all()
        )

        self.assertTrue(
            (self.clean_df["wind_speed_10m"] >= 0).all()
        )

        print("\n[PASS] Rentang nilai cuaca valid.")

    # ==========================================================
    # TEST 10 - Validasi klasifikasi cuaca
    # ==========================================================

    def test_10_weather_classification(self):

        precipitation = self.clean_df["precipitation"]

        humidity = self.clean_df[
            "relative_humidity_2m"
        ]

        expected = np.select(
            [
                precipitation >= 5,
                precipitation > 0,
                humidity >= 75
            ],
            [
                "Hujan Lebat",
                "Hujan Ringan",
                "Berawan"
            ],
            default="Cerah"
        )

        np.testing.assert_array_equal(
            self.clean_df["kategori_cuaca"].to_numpy(),
            expected
        )

        print("\n[PASS] Klasifikasi cuaca sesuai aturan.")

    # ==========================================================
    # TEST 11 - Validasi agregasi harian
    # ==========================================================

    def test_11_daily_aggregation(self):

        df = self.clean_df.copy()

        df["tanggal"] = pd.to_datetime(
            df["time"]
        ).dt.date

        expected_temp = df.groupby(
            ["kota", "tanggal"]
        )["temperature_2m"].transform("mean").round(2)

        expected_rain = df.groupby(
            ["kota", "tanggal"]
        )["precipitation"].transform("sum").round(2)

        np.testing.assert_allclose(
            df["avg_temp_daily"],
            expected_temp,
            atol=0.01
        )

        np.testing.assert_allclose(
            df["total_precipitation_daily"],
            expected_rain,
            atol=0.01
        )

        print("\n[PASS] Agregasi harian sesuai.")

    # ==========================================================
    # TEST 12 - Integrasi Transform dan Load
    # Menggunakan raw CSV yang sudah tersedia
    # ==========================================================

    def test_12_transform_load_integration(self):

        from prefect import flow

        @flow(name="qa-transform-load-test")
        def integration_test(raw_df, clean_path, db_path):

            clean_df = transform_weather_data(
                raw_df,
                output_path=str(clean_path)
            )

            load_weather_data(
                clean_df,
                db_path=str(db_path)
            )

            return len(clean_df)

        with tempfile.TemporaryDirectory() as temp_dir:

            temp_path = Path(temp_dir)

            temp_csv = temp_path / "weather_clean.csv"
            temp_db = temp_path / "weather_test.db"

            expected_rows = integration_test(
                self.raw_df,
                temp_csv,
                temp_db
            )

            self.assertTrue(temp_csv.exists())
            self.assertTrue(temp_db.exists())

            output_df = pd.read_csv(temp_csv)

            with closing(sqlite3.connect(temp_db)) as conn:

                db_df = pd.read_sql_query(
                    "SELECT * FROM weather_jabodetabek",
                    conn
                )   

            self.assertEqual(
                len(output_df),
                expected_rows
            )

            self.assertEqual(
                len(db_df),
                expected_rows
            )

            pd.testing.assert_frame_equal(
                output_df,
                db_df,
                check_dtype=False
            )

            print(
                "\n[PASS] Integrasi Transform dan Load berhasil."
            )

    # ==========================================================
    # TEST 13 - Validasi database SQLite utama
    # ==========================================================

    def test_13_database_integrity(self):

        self.assertTrue(
            DB_PATH.exists(),
            msg="Database belum tersedia. Jalankan flow ETL."
        )

        with closing(sqlite3.connect(DB_PATH)) as conn:

            integrity = conn.execute(
                "PRAGMA integrity_check"
            ).fetchone()[0]

            self.assertEqual(integrity, "ok")

            database_df = pd.read_sql_query(
                "SELECT * FROM weather_jabodetabek",
                conn
            )

        self.assertEqual(
            len(database_df),
            len(self.clean_df)
        )

        self.assertEqual(
            set(database_df["kota"].unique()),
            EXPECTED_CITIES
        )

        self.assertEqual(
            database_df.duplicated(
                subset=["kota", "time"]
            ).sum(),
            0
        )

        csv_sorted = self.clean_df.sort_values(
            ["kota", "time"]
        ).reset_index(drop=True)

        db_sorted = database_df.sort_values(
            ["kota", "time"]
        ).reset_index(drop=True)

        pd.testing.assert_frame_equal(
            csv_sorted,
            db_sorted,
            check_dtype=False
        )

        print("\n[PASS] Integritas database SQLite valid.")
        print("Jumlah baris SQLite:", len(database_df))


if __name__ == "__main__":

    print("=" * 70)
    print("QA & TESTING - WEATHER DATA PIPELINE")
    print("PIC: Irsyad Fadhil - 2510514034")
    print("=" * 70)

    unittest.main(verbosity=2)
