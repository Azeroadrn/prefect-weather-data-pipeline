"""Task Extract: mengambil data cuaca per jam dari Open-Meteo API."""

import io
import time
from pathlib import Path

import pandas as pd
import requests
from prefect import get_run_logger, task
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
DEFAULT_CITIES: dict[str, tuple[float, float]] = {
    "Jakarta": (-6.20, 106.85),
    "Bogor": (-6.60, 106.80),
    "Depok": (-6.40, 106.82),
    "Tangerang": (-6.18, 106.63),
    "Bekasi": (-6.24, 106.99),
}


def _create_retry_session() -> requests.Session:
    """Buat requests.Session dengan connection pooling dan retry otomatis."""
    retry_strategy = Retry(
        total=5,
        connect=5,
        read=5,
        other=5,
        status=5,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
    session.mount("https://", adapter)
    session.headers.update({"User-Agent": "prefect-weather-data-pipeline/1.0"})
    return session


@task(name="extract-weather-data", retries=2, retry_delay_seconds=5)
def extract_weather_data(
    cities: dict[str, tuple[float, float]] | None = None,
    past_days: int = 30,
    forecast_days: int = 7,
    output_path: str = "data/raw/weather_raw.csv",
) -> pd.DataFrame:
    """Ambil data cuaca per jam dari Open-Meteo API dan simpan ke CSV mentah."""
    logger = get_run_logger()
    target_cities = cities or DEFAULT_CITIES
    frames: list[pd.DataFrame] = []

    with _create_retry_session() as session:
        for index, (kota, (lat, lon)) in enumerate(target_cities.items()):
            if index > 0:
                time.sleep(0.5)

            params = {
                "latitude": lat,
                "longitude": lon,
                "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
                "timezone": "Asia/Jakarta",
                "past_days": past_days,
                "forecast_days": forecast_days,
                "format": "csv",
            }
            logger.info("Mengambil data cuaca untuk %s (%s, %s)...", kota, lat, lon)
            try:
                response = session.get(OPEN_METEO_URL, params=params, timeout=30)
                response.raise_for_status()
            except requests.RequestException as exc:
                logger.error("Gagal mengambil data Open-Meteo untuk %s: %s", kota, exc)
                raise

            df_city = pd.read_csv(io.StringIO(response.text), skiprows=2)
            if df_city.empty:
                raise ValueError(f"Data CSV dari Open-Meteo untuk {kota} kosong.")

            df_city["kota"] = kota
            frames.append(df_city)
            logger.info("Berhasil menarik %d baris untuk %s.", len(df_city), kota)

    raw_df = pd.concat(frames, ignore_index=True)

    raw_file = Path(output_path)
    raw_file.parent.mkdir(parents=True, exist_ok=True)
    raw_df.to_csv(raw_file, index=False)
    logger.info("Data mentah (%d baris) disimpan ke %s.", len(raw_df), raw_file)

    return raw_df