import dlt
from pyspark.sql.functions import *
# CREATE STREAMING TABLE ON SOURCE
@dlt.table(
    name = "scd1_stg"
)
def scd1_stg():
    df = spark.readStream.table("udemydatabricks.bronze.source")
    return df


#CREATE AN EMPTY STREAMING TABLE
dlt.create_streaming_table(
    name = "scd1_table"
)

dlt.create_auto_cdc_flow(
    source = 'scd1_stg',
    target = 'scd1_table',
    keys = ["product_id"],
    sequence_by = col("processDate"),
    stored_as_scd_type =1
   )



