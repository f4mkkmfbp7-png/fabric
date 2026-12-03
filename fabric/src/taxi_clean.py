from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_taxi_trips(df: DataFrame) -> DataFrame:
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