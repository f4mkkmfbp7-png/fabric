# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "46568e16-91a1-4ab0-b00e-a14270319d2d",
# META       "default_lakehouse_name": "Bronze",
# META       "default_lakehouse_workspace_id": "8879d383-1cde-4c1b-a7e7-a4a8742459cc",
# META       "known_lakehouses": [
# META         {
# META           "id": "52d0c87c-da15-4f07-8b9d-bf35a9e9d615"
# META         },
# META         {
# META           "id": "46568e16-91a1-4ab0-b00e-a14270319d2d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

spark.table("Bronze.dbo.bronze_yellow_trips").count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
