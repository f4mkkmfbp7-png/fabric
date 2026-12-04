# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "27bbdb3c-20b6-4233-86ae-057e06678860",
# META       "default_lakehouse_name": "Silver",
# META       "default_lakehouse_workspace_id": "1e027db7-9dce-48b4-b0de-12a1303b70d6",
# META       "known_lakehouses": [
# META         {
# META           "id": "27bbdb3c-20b6-4233-86ae-057e06678860"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import notebookutils
from delta.tables import DeltaTable
from pyspark.sql import functions as F

BRONZE_LAKEHOUSE_NAME = "bronze"
BRONZE_SUBPATH = "Files/meteo/*.json"

SILVER_TABLE = "silver_freiburg_meteo"
QUARANTINE_TABLE = "silver_freiburg_meteo_quarantine"
WATERMARK_TABLE = "silver_watermark"
SOURCE_NAME = "meteo"
LOOKBACK_DAYS = 6  # overlap window to catch late revisions from rolling pulls

# 0. Resolve current workspace and Bronze lakehouse dynamically
ctx = notebookutils.runtime.context
workspace_id = ctx["currentWorkspaceId"]
workspace_name = ctx.get("currentWorkspaceName", workspace_id)

bronze_lh = notebookutils.lakehouse.get(
    name=BRONZE_LAKEHOUSE_NAME,
    workspaceId=workspace_id,
)
bronze_lh_id = bronze_lh.id

BRONZE_METEO_PATH = (
    f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/"
    f"{bronze_lh_id}/{BRONZE_SUBPATH}"
)
print(
    f"Running in workspace '{workspace_name}' ({workspace_id}) | "
    f"Reading Bronze from '{bronze_lh.displayName}' ({bronze_lh_id})"
)

# 1. Read current watermark from silver_watermark
wm_row = (
    spark.table(WATERMARK_TABLE)
    .filter(F.col("source") == SOURCE_NAME)
    .select("last_loaded_date")
    .first()
)
last_loaded_date = wm_row["last_loaded_date"] if wm_row else None

# 2. Read raw Bronze JSON and explode daily arrays
raw_df = spark.read.option("multiLine", "true").json(BRONZE_METEO_PATH)

paired_df = raw_df.select(
    F.arrays_zip(
        F.col("daily.time").alias("ts"),
        F.col("daily.temperature_2m_max").alias("t_max"),
        F.col("daily.temperature_2m_min").alias("t_min"),
    ).alias("items")
)

exploded_df = paired_df.select(F.explode("items").alias("item")).select(
    F.col("item.ts").cast("string").alias("raw_date"),
    F.round(
        (
            F.col("item.t_max").cast("double")
            + F.col("item.t_min").cast("double")
        )
        / 2.0,
        2,
    ).alias("raw_temp_double"),
)

# 3. Cast strictly to target types: DATE and DECIMAL(5,2)
typed_df = exploded_df.select(
    F.col("raw_date"),
    F.col("raw_temp_double"),
    F.to_date(F.col("raw_date")).alias("date"),
    F.col("raw_temp_double").cast("decimal(5,2)").alias("temp"),
)

# Filter to incremental window (or all rows if watermark is still NULL)
if last_loaded_date is not None:
    window_start = F.date_sub(F.lit(last_loaded_date), LOOKBACK_DAYS)
    windowed_df = typed_df.filter(
        F.col("date").isNull() | (F.col("date") >= window_start)
    )
else:
    windowed_df = typed_df

# 4. Split valid rows vs. quarantined rows (strictly date as DATE and temp as DECIMAL)
valid_condition = (
    F.col("date").isNotNull()
    & F.col("temp").isNotNull()
    & (F.col("raw_date").rlike(r"^\d{4}-\d{2}-\d{2}$"))
)

quarantine_df = (
    windowed_df.filter(~valid_condition)
    .select(
        F.col("raw_date"),
        F.col("raw_temp_double").cast("string").alias("raw_temp"),
        F.current_timestamp().alias("quarantined_at"),
        F.when(F.col("date").isNull(), "invalid_date")
        .when(F.col("temp").isNull(), "invalid_decimal_temp")
        .otherwise("schema_or_format_mismatch")
        .alias("quarantine_reason"),
    )
)

valid_df = (
    windowed_df.filter(valid_condition)
    .select("date", "temp")
    .dropDuplicates(["date"])
)

# 5. Write quarantined rows (if any) to quarantine Delta table
quarantine_count = quarantine_df.count()
if quarantine_count > 0:
    (
        quarantine_df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(QUARANTINE_TABLE)
    )
    print(f"Quarantined {quarantine_count} invalid row(s) into {QUARANTINE_TABLE}.")
else:
    print("No invalid rows to quarantine.")

# 6. Merge valid rows into silver_freiburg_meteo on `date`
valid_count = valid_df.count()
if valid_count > 0:
    target_delta = DeltaTable.forName(spark, SILVER_TABLE)
    (
        target_delta.alias("target")
        .merge(
            source=valid_df.alias("source"),
            condition="target.date = source.date",
        )
        .whenMatchedUpdate(
            condition="target.temp <> source.temp OR target.temp IS NULL",
            set={"temp": "source.temp"},
        )
        .whenNotMatchedInsert(
            values={
                "date": "source.date",
                "temp": "source.temp",
            }
        )
        .execute()
    )

    # 7. Advance silver_watermark after successful MERGE
    new_max_date = valid_df.agg(F.max("date").alias("max_d")).first()["max_d"]
    if new_max_date is not None and (
        last_loaded_date is None or new_max_date > last_loaded_date
    ):
        spark.sql(f"""
            MERGE INTO {WATERMARK_TABLE} AS target
            USING (
                SELECT
                    '{SOURCE_NAME}' AS source,
                    DATE '{new_max_date}' AS last_loaded_date
            ) AS src
            ON target.source = src.source
            WHEN MATCHED THEN
                UPDATE SET target.last_loaded_date = src.last_loaded_date
            WHEN NOT MATCHED THEN
                INSERT (source, last_loaded_date)
                VALUES (src.source, src.last_loaded_date)
        """)
        print(f"Merged {valid_count} rows and updated watermark to {new_max_date}.")
    else:
        print(f"Merged {valid_count} rows; watermark stays at {last_loaded_date}.")
else:
    print("No valid rows in incremental window to merge.")

display(spark.table(SILVER_TABLE).orderBy(F.desc("date")).limit(10))
display(spark.table(WATERMARK_TABLE))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
