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

VAULT_URL = "https://nasa.vault.azure.net/"
SECRET_NAME = "nasa-api-key"  # replace with your exact secret name
APOD_URL = "https://api.nasa.gov/planetary/apod"
OUT_DIR = Path("/lakehouse/default/Files/nasa_apod")

api_key = notebookutils.credentials.getSecret(VAULT_URL, SECRET_NAME)

response = requests.get(
    APOD_URL,
    params={"api_key": api_key, "date": date.today().isoformat()},
    timeout=30,
)
response.raise_for_status()
payload = response.json()

OUT_DIR.mkdir(parents=True, exist_ok=True)
out_file = OUT_DIR / f"apod_{payload.get('date', date.today().isoformat())}.json"
with out_file.open("w", encoding="utf-8") as f:
    json.dump(payload, f, indent=2)

print("Saved:", out_file, "| Title:", payload.get("title"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
