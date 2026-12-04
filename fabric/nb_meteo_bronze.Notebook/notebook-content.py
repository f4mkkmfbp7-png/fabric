# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "52d0c87c-da15-4f07-8b9d-bf35a9e9d615",
# META       "default_lakehouse_name": "Bronze",
# META       "default_lakehouse_workspace_id": "1e027db7-9dce-48b4-b0de-12a1303b70d6",
# META       "known_lakehouses": [
# META         {
# META           "id": "52d0c87c-da15-4f07-8b9d-bf35a9e9d615"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import json
from datetime import date, timedelta
from pathlib import Path

import requests

SOURCE_NAME = "meteo"
LATITUDE = "47.9990"
LONGITUDE = "7.8421"
DAILY_VARS = "temperature_2m_max,temperature_2m_min,precipitation_sum"
LAG_DAYS = 6
BASE_DIR = Path("/lakehouse/default/Files/meteo")
WATERMARK_TABLE = "etl_watermark"

#acgf
def get_watermark(source: str):
    row = spark.sql(
        f"SELECT last_loaded_date FROM {WATERMARK_TABLE} WHERE source = '{source}'"
    ).first()
    if row is None:
        raise ValueError(f"No watermark row for source '{source}'")
    return row["last_loaded_date"]


def update_watermark(source: str, last_loaded_date: date | str):
    date_str = (
        last_loaded_date.isoformat()
        if isinstance(last_loaded_date, date)
        else str(last_loaded_date)
    )
    spark.sql(f"""
        UPDATE {WATERMARK_TABLE}
        SET last_loaded_date = DATE '{date_str}'
        WHERE source = '{source}'
    """)


def fetch_meteo_data(url: str, timeout: int = 30) -> dict:
    response = requests.get(url, timeout=timeout)
    response.raise_for_status()
    payload = response.json()
    if not payload.get("daily"):
        raise ValueError("Open-Meteo response missing 'daily' data")
    return payload


def save_meteo_raw_json(payload: dict, target_file: str) -> None:
    path = Path(target_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)


_ = get_watermark(SOURCE_NAME)
target_date = date.today() - timedelta(days=LAG_DAYS)

url = (
    "https://archive-api.open-meteo.com/v1/archive"
    f"?latitude={LATITUDE}&longitude={LONGITUDE}"
    f"&start_date={target_date.isoformat()}&end_date={target_date.isoformat()}"
    f"&daily={DAILY_VARS}"
)

payload = fetch_meteo_data(url)
target_file = BASE_DIR / f"meteo_{target_date.isoformat()}.json"
save_meteo_raw_json(payload, str(target_file))
update_watermark(SOURCE_NAME, target_date)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
