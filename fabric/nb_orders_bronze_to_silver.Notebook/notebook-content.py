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


def transform_orders_to_silver(df):
  # Broken on purpose: keeps negative/zero totals instead of positive ones
  return df.filter(F.col("order_total") < 0).withColumn(
      "order_date", F.to_date("order_timestamp")
  )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
