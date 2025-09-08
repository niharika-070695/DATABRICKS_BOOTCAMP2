import dlt
from pyspark.sql.functions import *
#CREATE A STREAMING TABLE --raw
@dlt.table(
    name = 'sales_stg'
)
def sales_stg():
    df = spark.readStream.option("skipChangeCommits",True)\
         .table("udemydatabricks.silver.sales_enr")
    return df

# CREATE A MAT VIEW on top of sales_stg  ---curated
@dlt.table(
    name = 'sales_enr'
)
def sales_enr():
    df = spark.read.table("sales_stg")
    df = df.withColumn("priceAfterDiscount",col("total_amount")-col("discount"))
    return df

#CREATE A MAT VIEW ON TOP OF sales_enr ---gold
@dlt.table(
    name = 'sales_cur'
)
def sales_cur():
    df = spark.read.table("sales_enr")
    return df



