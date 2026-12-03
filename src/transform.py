"""Task Transform: pembersihan, validasi, klasifikasi cuaca, dan agregasi harian.

TODO: Diisi oleh Transform Engineer.
"""

import pandas as pd
from prefect import task


@task(name="transform-weather-data")
def transform_weather_data(
    raw_df: pd.DataFrame,
    output_path: str = "data/processed/weather_clean.csv",
) -> pd.DataFrame:
    """Placeholder task Transform untuk mengolah raw_df menjadi dataset bersih."""
    raise NotImplementedError("Tahap Transform belum diimplementasikan.")
