"""Skrip deployment dan penjadwalan otomatis Prefect."""

from pathlib import Path

from prefect import flow
from prefect.schedules import Cron

PROJECT_ROOT = Path(__file__).resolve().parent


def deploy() -> None:
    """Mendaftarkan deployment dan jadwal harian Prefect untuk pipeline Jabodetabek."""
    weather_flow = flow.from_source(
        source=str(PROJECT_ROOT),
        entrypoint="flows/weather_pipeline.py:weather_pipeline",
    )

    weather_flow.deploy(
        name="jabodetabek-weather-daily",
        work_pool_name="default-pool",
        schedule=Cron("0 6 * * *", timezone="Asia/Jakarta"),
        parameters={
            "past_days": 30,
            "forecast_days": 7,
        },
        description="Pipeline ETL cuaca harian wilayah Jabodetabek pukul 06:00 WIB.",
        tags=["weather", "jabodetabek", "etl"],
    )


if __name__ == "__main__":
    deploy()