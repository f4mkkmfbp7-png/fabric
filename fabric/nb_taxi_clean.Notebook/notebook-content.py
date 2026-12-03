# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

from pyspark.sql import functions as F


def clean_taxi_trips(df):
  return df.filter(
      (F.col("fare_amount") > 0)
      & (F.col("trip_distance") > 0)
      & (F.col("dropoff_datetime") > F.col("pickup_datetime"))
  ).withColumn(
      "trip_minutes",
      F.round(
          (
              F.unix_timestamp("dropoff_datetime")
              - F.unix_timestamp("pickup_datetime")
          )
          / 60.0,
          2,
      ),
  )


# Example run against a source DataFrame / Bronze table:
# raw_df = spark.read.table("Bronze.dbo.taxi_trips")
# cleaned_df = clean_taxi_trips(raw_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
