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
  return df.filter(F.col("order_total") > 0).withColumn(
      "order_date", F.to_date("order_timestamp")
  )


bronze_df = spark.read.table("Bronze.dbo.raw_orders")
silver_df = transform_orders_to_silver(bronze_df)
silver_df.write.mode("overwrite").saveAsTable("Silver.dbo.clean_orders")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
