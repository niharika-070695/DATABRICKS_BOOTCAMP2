import dlt
from pyspark.sql.functions import *
# CREATE STREAMING TABLE ON SOURCE
@dlt.table(
    name = "scd2new_stg"
)
def scd2new_stg():
    df = spark.readStream.table("udemydatabricks.bronze.source")
    return df


#CREATE AN EMPTY STREAMING TABLE
dlt.create_streaming_table(
    name = "scd2new_table"
)

dlt.create_auto_cdc_flow(
    source = 'scd2new_stg',
    target = 'scd2new_table',
    keys = ["product_id"],
    sequence_by = col("processDate"),
    stored_as_scd_type =2,
    except_column_list = ['processDate']
   )



