"""Task Transform: pembersihan, validasi, klasifikasi cuaca, dan agregasi harian.

TODO: Diisi oleh Transform Engineer.
"""
"""Task Transform: pembersihan, validasi, klasifikasi cuaca, dan agregasi harian."""

from pathlib import Path

import pandas as pd
from prefect import get_run_logger, task

COLUMN_RENAME_MAP: dict[str, str] = {
    "temperature_2m (°C)": "temperature_2m",
    "relative_humidity_2m (%)": "relative_humidity_2m",
    "precipitation (mm)": "precipitation",
    "wind_speed_10m (km/h)": "wind_speed_10m",
}

REQUIRED_COLUMNS: list[str] = [
    "kota",
    "time",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]

NUMERIC_COLUMNS: list[str] = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]

OUTPUT_COLUMNS: list[str] = [
    "kota",
    "time",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "kategori_cuaca",
    "avg_temp_daily",
    "total_precipitation_daily",
]


def _classify_weather(row: pd.Series) -> str:
    """Klasifikasikan kondisi cuaca per jam berdasarkan curah hujan dan kelembapan."""
    precipitation = row["precipitation"]
    humidity = row["relative_humidity_2m"]

    if precipitation >= 5.0:
        return "Hujan Lebat"
    elif precipitation > 0.0:
        return "Hujan Ringan"
    elif humidity >= 75.0:
        return "Berawan"
    else:
        return "Cerah"


@task(name="transform-weather-data")
def transform_weather_data(
    raw_df: pd.DataFrame,
    output_path: str = "data/processed/weather_clean.csv",
) -> pd.DataFrame:
    """Validasi, bersihkan, klasifikasikan, dan agregasi data cuaca harian."""
    logger = get_run_logger()

    if raw_df is None or raw_df.empty:
        raise ValueError("DataFrame input (raw_df) kosong atau None.")

    df = raw_df.copy()
    initial_rows = len(df)
    logger.info("Memulai tahap Transform untuk %d baris data mentah.", initial_rows)

    # 1. Normalisasi nama kolom (hapus satuan dari output Open-Meteo CSV jika ada)
    df = df.rename(columns=COLUMN_RENAME_MAP)

    # 2. Validasi kolom wajib
    missing_cols = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing_cols:
        raise ValueError(f"Kolom wajib tidak ditemukan: {missing_cols}")

    df = df[REQUIRED_COLUMNS].copy()

    # 3. Konversi tipe data (datetime & numerik)
    df["kota"] = df["kota"].astype(str).str.strip()
    df["time"] = pd.to_datetime(df["time"], errors="coerce")
    for col in NUMERIC_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Hapus baris yang tidak memiliki identitas kota atau timestamp valid
    before_valid_key = len(df)
    df = df.dropna(subset=["kota", "time"])
    df = df[df["kota"] != ""]
    dropped_invalid_keys = before_valid_key - len(df)
    if dropped_invalid_keys > 0:
        logger.warning("Menghapus %d baris dengan kota/time tidak valid.", dropped_invalid_keys)

    # 4. Urutkan kronologis per kota & hapus duplikat berdasarkan ["kota", "time"]
    df = df.sort_values(by=["kota", "time"]).reset_index(drop=True)
    before_dedup = len(df)
    df = df.drop_duplicates(subset=["kota", "time"], keep="first").reset_index(drop=True)
    duplicates_removed = before_dedup - len(df)
    logger.info("Duplikat dihapus berdasarkan ['kota', 'time']: %d baris.", duplicates_removed)

    # 5. Penanganan missing values
    missing_before = int(df[NUMERIC_COLUMNS].isna().sum().sum())
    df["precipitation"] = df["precipitation"].fillna(0.0)
    for col in ["temperature_2m", "relative_humidity_2m", "wind_speed_10m"]:
        df[col] = df.groupby("kota")[col].transform(lambda s: s.ffill().bfill())
        df[col] = df[col].fillna(0.0)
    logger.info("Missing values numerik yang ditangani: %d sel.", missing_before)

    # 6. Klasifikasi kategori cuaca
    df["kategori_cuaca"] = df.apply(_classify_weather, axis=1)

    # 7. Agregasi harian per kota (rata-rata suhu & total curah hujan harian)
    tanggal = df["time"].dt.date
    df["avg_temp_daily"] = (
        df.groupby(["kota", tanggal])["temperature_2m"].transform("mean").round(2)
    )
    df["total_precipitation_daily"] = (
        df.groupby(["kota", tanggal])["precipitation"].transform("sum").round(2)
    )

    # Format ulang urutan kolom & timestamp rapi
    df = df[OUTPUT_COLUMNS].copy()
    df["time"] = df["time"].dt.strftime("%Y-%m-%d %H:%M:%S")

    # 8. Simpan dataset bersih ke CSV
    output_file = Path(output_path)
    output_file.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_file, index=False)

    distribusi = df["kategori_cuaca"].value_counts().to_dict()
    logger.info("Distribusi kategori_cuaca: %s", distribusi)
    logger.info("Data bersih (%d baris) disimpan ke %s.", len(df), output_file)

    return df