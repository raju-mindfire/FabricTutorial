# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b0d1d262-0b15-4742-a29e-e87aa27315af",
# META       "default_lakehouse_name": "LH_Products",
# META       "default_lakehouse_workspace_id": "15790a47-a7bc-4d52-b7e1-8c63e7b9e447"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

source_table = "ProductOrders"
watermark_column = "LastUpdate"
watermark_value = ""

# CELL ********************

# Step 1: Read source table
from pyspark.sql.functions import col, lower, coalesce, lit
from delta.tables import DeltaTable

df = spark.read.table(f"LH_Products.{source_table}")

# CELL ********************

# Step 2: Keep only new data
# An empty watermark means the first (full) load, so we read everything
if watermark_value != "":
    df = df.filter(col(watermark_column) > lit(watermark_value).cast("timestamp"))

print("Rows after watermark filter:", df.count())

# CELL ********************

# Step 3: Clean data
# coalesce keeps rows where OrderName is null (they don't contain "test")
clean_df = df.filter(~lower(coalesce(col("OrderName"), lit(""))).contains("test"))
clean_df = clean_df.filter(col("CreatedBy").isNotNull())

# Bronze is append-only, so keep one row per OrderGuid before merging
clean_df = clean_df.orderBy(col("LastUpdate").desc()).dropDuplicates(["OrderGuid"])

print("Rows after cleaning:", clean_df.count())

# CELL ********************

# Step 4: Write to silver (upsert on OrderGuid)
# LH_Products has no schemas, so "silver_" prefix marks the silver layer
target_table = f"LH_Products.silver_{source_table}"

if not spark.catalog.tableExists(target_table):
    clean_df.write.format("delta").saveAsTable(target_table)
else:
    silver = DeltaTable.forName(spark, target_table)
    (silver.alias("t")
        .merge(clean_df.alias("s"), "t.OrderGuid = s.OrderGuid")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

# CELL ********************

# Step 5: Return the row count to the pipeline
notebookutils.notebook.exit(str(clean_df.count()))
