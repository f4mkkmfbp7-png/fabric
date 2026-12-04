from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from src.taxi_clean import clean_taxi_trips


@pytest.fixture(scope="session")
def spark():
  session = (
      SparkSession.builder.master("local[1]")
      .appName("taxi-ci-tests")
      .getOrCreate()
  )
  yield session
  session.stop()


def test_clean_taxi_trips_keeps_valid_rows_and_calculates_minutes(spark):
  rows = [
      # Valid 15-minute trip
      (datetime(2026, 11, 1, 8, 0), datetime(2026, 11, 1, 8, 15), 18.5, 3.4),
      # Invalid: negative fare
      (datetime(2026, 11, 1, 9, 0), datetime(2026, 11, 1, 9, 10), -4.0, 2.0),
      # Invalid: dropoff before pickup
      (datetime(2026, 11, 1, 10, 20), datetime(2026, 11, 1, 10, 0), 12.0, 1.8),
  ]
  df = spark.createDataFrame(
      rows, ["pickup_datetime", "dropoff_datetime", "fare_amount", "trip_distance"]
  )

  result_df = clean_taxi_trips(df)
  result_rows = result_df.collect()

  assert len(result_rows) == 1
  assert result_rows[0]["trip_minutes"] == 15.0
