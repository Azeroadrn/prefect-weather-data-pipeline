"""Task Extract: mengambil data cuaca per jam dari Open-Meteo API."""

import io

import pandas as pd
import requests
from prefect import get_run_logger, task

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
DEFAULT_CITIES: dict[str, tuple[float, float]] = {
    "Jakarta": (-6.20, 106.85),
    "Bogor": (-6.60, 106.80),
    "Depok": (-6.40, 106.82),
    "Tangerang": (-6.18, 106.63),
    "Bekasi": (-6.24, 106.99),
}


@task(name="extract-weather-data", retries=2, retry_delay_seconds=5)
def extract_weather_data(
    cities: dict[str, tuple[float, float]] | None = None,
    past_days: int = 30,
    forecast_days: int = 7,
) -> pd.DataFrame:
    """Ambil data cuaca per jam dari Open-Meteo API untuk 5 kota Jabodetabek."""
    logger = get_run_logger()
    target_cities = cities or DEFAULT_CITIES
    frames: list[pd.DataFrame] = []

    for kota, (lat, lon) in target_cities.items():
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
        response = requests.get(OPEN_METEO_URL, params=params, timeout=30)
        response.raise_for_status()

        df_city = pd.read_csv(io.StringIO(response.text), skiprows=2)
        df_city["kota"] = kota
        frames.append(df_city)

    return pd.concat(frames, ignore_index=True)
