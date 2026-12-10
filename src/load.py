"""Task Load: memuat dataset cuaca bersih ke database SQLite.

TODO: Diisi oleh Load & Database Engineer.
"""
"""Task Load: memuat dataset cuaca bersih ke database SQLite."""

import re
import sqlite3
from pathlib import Path

import pandas as pd
from prefect import get_run_logger, task


def _validate_table_name(table_name: str) -> str:
    """Pastikan nama tabel hanya berisi huruf, angka, dan underscore."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", table_name):
        raise ValueError(f"Nama tabel SQLite tidak valid: {table_name!r}")
    return table_name


@task(name="load-weather-data")
def load_weather_data(
    clean_df: pd.DataFrame,
    db_path: str = "data/weather.db",
    table_name: str = "weather_jabodetabek",
) -> None:
    """Memuat clean_df ke tabel SQLite dan memverifikasi jumlah baris tersimpan."""
    logger = get_run_logger()

    if clean_df is None or clean_df.empty:
        raise ValueError("DataFrame input (clean_df) kosong atau None.")

    safe_table = _validate_table_name(table_name)
    expected_rows = len(clean_df)

    db_file = Path(db_path)
    db_file.parent.mkdir(parents=True, exist_ok=True)

    logger.info(
        "Memuat %d baris data bersih ke SQLite (%s -> tabel '%s')...",
        expected_rows,
        db_file,
        safe_table,
    )

    conn = sqlite3.connect(db_file)
    try:
        clean_df.to_sql(
            name=safe_table,
            con=conn,
            if_exists="replace",
            index=False,
        )

        # Verifikasi total baris yang tersimpan di tabel SQLite
        cursor = conn.execute(f'SELECT COUNT(*) FROM "{safe_table}"')
        saved_rows = int(cursor.fetchone()[0])

        if saved_rows != expected_rows:
            raise RuntimeError(
                f"Verifikasi gagal: diharapkan {expected_rows} baris, "
                f"tetapi tersimpan {saved_rows} baris di tabel '{safe_table}'."
            )

        logger.info(
            "Verifikasi berhasil: %d baris tersimpan di tabel '%s' (%s).",
            saved_rows,
            safe_table,
            db_file,
        )

        # Catat ringkasan jumlah baris dan rata-rata suhu per kota
        if {"kota", "avg_temp_daily"}.issubset(clean_df.columns):
            summary_query = (
                f'SELECT kota, COUNT(*) AS total_baris, '
                f'ROUND(AVG(avg_temp_daily), 2) AS rata_suhu '
                f'FROM "{safe_table}" GROUP BY kota ORDER BY kota'
            )
            summary_rows = conn.execute(summary_query).fetchall()
            for kota, total_baris, rata_suhu in summary_rows:
                logger.info(
                    "Ringkasan SQLite | %s: %d baris, rata-rata suhu harian %.2f °C",
                    kota,
                    total_baris,
                    rata_suhu,
                )
    except sqlite3.Error as exc:
        logger.error("Gagal memuat data ke SQLite: %s", exc)
        raise
    finally:
        conn.close()