from pyspark.sql.functions import *
from pyspark.sql.types import *
import dlt

#EXPECTATIONS

rules = {
    "rule1" : 'product_id is NOT NULL',
    "rule2" : 'product_name is NOT NULL'
}

#CREATING STREAMING TABLES

@dlt.table()
@dlt.expect_all_or_drop(rules)
def source_DimProducts():
    df = spark.readStream.table("retail_cata.silver.products")
    return df

#CREATING STREAMING VIEWS

@dlt.view

def view_DimProducts():
    df = spark.readStream.table("LIVE.source_DimProducts")
    return df

dlt.create_streaming_table("DimProducts")

dlt.apply_changes(
    target = "DimProducts",
    source = "LIVE.view_DimProducts",
    keys = ["product_id"],
    sequence_by = col("product_id"),
    stored_as_scd_type = 2
)
