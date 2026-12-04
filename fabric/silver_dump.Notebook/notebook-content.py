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

from pyspark.sql import functions as F

# Replace with your Bronze Lakehouse ABFSS path to /Files/meteo/*.json
BRONZE_METEO_PATH = (
    "abfss://1e027db7-9dce-48b4-b0de-12a1303b70d6@onelake.dfs.fabric.microsoft.com/"
    "52d0c87c-da15-4f07-8b9d-bf35a9e9d615/Files/meteo/*.json"
)

SILVER_TABLE = "silver_freiburg_meteo"
WATERMARK_TABLE = "silver_watermark"
SOURCE_NAME = "meteo"

raw_df = spark.read.option("multiLine", "true").json(BRONZE_METEO_PATH)

paired_df = raw_df.select(
    F.arrays_zip(
        F.col("daily.time").alias("ts"),
        F.col("daily.temperature_2m_max").alias("t_max"),
        F.col("daily.temperature_2m_min").alias("t_min"),
    ).alias("items")
)

silver_df = (
    paired_df.select(F.explode("items").alias("item"))
    .select(
        F.to_date("item.ts").alias("date"),
        F.round(
            (
                F.col("item.t_max").cast("double")
                + F.col("item.t_min").cast("double")
            )
            / 2.0,
            2,
        ).alias("temp"),
    )
    .filter(F.col("date").isNotNull() & F.col("temp").isNotNull())
    .dropDuplicates(["date"])
    .orderBy("date")
)

# 1. Write the initial one-time Silver table
(
    silver_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_TABLE)
)

# 2. Update silver_watermark after the table write completes
max_date = (
    spark.table(SILVER_TABLE)
    .agg(F.max("date").alias("max_d"))
    .first()["max_d"]
)

if max_date is not None:
    spark.sql(f"""
        MERGE INTO {WATERMARK_TABLE} AS target
        USING (
            SELECT
                '{SOURCE_NAME}' AS source,
                DATE '{max_date}' AS last_loaded_date
        ) AS src
        ON target.source = src.source
        WHEN MATCHED THEN
            UPDATE SET target.last_loaded_date = src.last_loaded_date
        WHEN NOT MATCHED THEN
            INSERT (source, last_loaded_date)
            VALUES (src.source, src.last_loaded_date)
    """)

print(f"Saved {SILVER_TABLE} and updated watermark to {max_date}.")
display(spark.table(SILVER_TABLE).orderBy(F.desc("date")).limit(10))
display(spark.table(WATERMARK_TABLE))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
