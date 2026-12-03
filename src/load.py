"""Task Load: memuat dataset cuaca bersih ke database SQLite.

TODO: Diisi oleh Load & Database Engineer.
"""

import pandas as pd
from prefect import task


@task(name="load-weather-data")
def load_weather_data(
    clean_df: pd.DataFrame,
    db_path: str = "data/weather.db",
    table_name: str = "weather_jabodetabek",
) -> None:
    """Placeholder task Load untuk menyimpan clean_df ke SQLite."""
    raise NotImplementedError("Tahap Load belum diimplementasikan.")
