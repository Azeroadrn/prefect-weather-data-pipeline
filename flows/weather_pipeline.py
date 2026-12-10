"""Flow utama Prefect untuk mengorkestrasi pipeline cuaca Jabodetabek."""

import sys
from pathlib import Path

from prefect import flow, get_run_logger

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.extract import DEFAULT_CITIES, extract_weather_data
from src.load import load_weather_data
from src.transform import transform_weather_data


@flow(name="jabodetabek-weather-pipeline", log_prints=True)
def weather_pipeline(
    cities: dict[str, tuple[float, float]] | None = None,
    past_days: int = 30,
    forecast_days: int = 7,
    raw_output_path: str = "data/raw/weather_raw.csv",
    processed_output_path: str = "data/processed/weather_clean.csv",
    db_path: str = "data/weather.db",
    table_name: str = "weather_jabodetabek",
) -> None:
    """Orkestrasi pipeline ETL cuaca Jabodetabek."""
    logger = get_run_logger()
    selected_cities = DEFAULT_CITIES if cities is None else cities
    stage = "inisialisasi"

    try:
        if past_days < 0:
            raise ValueError("past_days tidak boleh negatif.")
        if forecast_days < 0:
            raise ValueError("forecast_days tidak boleh negatif.")
        if not selected_cities:
            raise ValueError("Parameter cities tidak boleh kosong.")

        logger.info(
            "Memulai pipeline ETL untuk %d kota "
            "(past_days=%d, forecast_days=%d).",
            len(selected_cities),
            past_days,
            forecast_days,
        )

        stage = "Extract"
        logger.info("Memulai tahap Extract...")
        raw_df = extract_weather_data(
            cities=selected_cities,
            past_days=past_days,
            forecast_days=forecast_days,
            output_path=raw_output_path,
        )
        if raw_df is None or raw_df.empty:
            raise ValueError("Hasil extract_weather_data kosong atau None.")

        logger.info("Tahap Extract selesai (%d baris).", len(raw_df))

        stage = "Transform"
        logger.info("Memulai tahap Transform...")
        clean_df = transform_weather_data(
            raw_df=raw_df,
            output_path=processed_output_path,
        )
        if clean_df is None or clean_df.empty:
            raise ValueError("Hasil transform_weather_data kosong atau None.")

        logger.info("Tahap Transform selesai (%d baris).", len(clean_df))

        stage = "Load"
        logger.info("Memulai tahap Load...")
        load_weather_data(
            clean_df=clean_df,
            db_path=db_path,
            table_name=table_name,
        )

        logger.info(
            "Pipeline ETL selesai: %d baris mentah -> %d baris bersih.",
            len(raw_df),
            len(clean_df),
        )
    except Exception as exc:
        logger.error(
            "Pipeline gagal pada tahap %s: %s",
            stage,
            exc,
            exc_info=True,
        )
        raise


if __name__ == "__main__":
    weather_pipeline()
