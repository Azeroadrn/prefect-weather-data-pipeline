"""Flow utama Prefect untuk mengorkestrasi pipeline cuaca Jabodetabek."""

import sys
from pathlib import Path

from prefect import flow, get_run_logger

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.extract import DEFAULT_CITIES, extract_weather_data


@flow(name="jabodetabek-weather-pipeline", log_prints=True)
def weather_pipeline(
    cities: dict[str, tuple[float, float]] | None = None,
    past_days: int = 30,
    forecast_days: int = 7,
) -> None:
    """Orkestrasi pipeline cuaca Jabodetabek (saat ini baru tahap Extract)."""
    logger = get_run_logger()
    selected_cities = cities or DEFAULT_CITIES
    logger.info(
        "Memulai tahap Extract untuk %d kota (past_days=%d, forecast_days=%d).",
        len(selected_cities),
        past_days,
        forecast_days,
    )

    try:
        raw_df = extract_weather_data(
            cities=selected_cities,
            past_days=past_days,
            forecast_days=forecast_days,
        )
        if raw_df is None or raw_df.empty:
            raise ValueError("Hasil extract_weather_data kosong atau None.")

        # TODO: Sambungkan ke transform_weather_data(raw_df) dan load_weather_data(clean_df)
        logger.info("Tahap Extract selesai (%d baris). Menunggu implementasi Transform & Load.", len(raw_df))
    except Exception as exc:
        logger.error("Pipeline gagal: %s", exc, exc_info=True)
        raise


if __name__ == "__main__":
    weather_pipeline()
