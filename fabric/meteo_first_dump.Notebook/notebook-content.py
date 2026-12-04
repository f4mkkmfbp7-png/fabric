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


LATITUDE = "47.9990"
LONGITUDE = "7.8421"
START_DATE = "2024-01-01"
END_DATE = "2026-12-03"
DAILY_VARS = "temperature_2m_max,temperature_2m_min,precipitation_sum"

TARGET_FILE = f"/lakehouse/default/Files/meteo/meteo_{START_DATE}_{END_DATE}.json"

URL = (
    "https://archive-api.open-meteo.com/v1/archive"
    f"?latitude={LATITUDE}&longitude={LONGITUDE}"
    f"&start_date={START_DATE}&end_date={END_DATE}"
    f"&daily={DAILY_VARS}"
)


def fetch_meteo_data(url: str, timeout: int = 30) -> dict:
    response = requests.get(url, timeout=timeout)
    response.raise_for_status()
    return response.json()


def save_meteo_raw_json(payload: dict, target_file: str) -> None:
    path = Path(target_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)


meteo_payload = fetch_meteo_data(URL)
save_meteo_raw_json(meteo_payload, TARGET_FILE)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
