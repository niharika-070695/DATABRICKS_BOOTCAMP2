import dlt

expectations = {
    "rule1": "product_id IS NOT NULL",
    "rule2": "category IS NOT NULL"
}
@dlt.table(
    name = "expect_table"
)
@dlt.expect_all_or_drop(expectations)
def expect_table():
    df = spark.read.table("udemydatabricks.silver.products_enr")
    return df
