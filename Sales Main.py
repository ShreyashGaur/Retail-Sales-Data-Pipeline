# Databricks notebook source
# MAGIC %md
# MAGIC ### Configuration:

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Use Catalog & Schema:

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG retail_sales_pipeline;
# MAGIC USE SCHEMA default;

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Display Catalog & Schema:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT current_catalog(), current_schema();

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Verify Volume & Dataset:

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/retail_sales_pipeline/default/retail_sales_volume';

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Reading Dataset:

# COMMAND ----------

df = spark.read.option("header", "true").option("inferSchema", "true").csv("/Volumes/retail_sales_pipeline/default/retail_sales_volume/retail sales data.csv")

display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bronze Layer:

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Data Ingestion:

# COMMAND ----------

bronze_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("/Volumes/retail_sales_pipeline/default/retail_sales_volume/retail sales data.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Adding Timestamp Metadata:

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

bronze_df = bronze_df.withColumn(
    "bronze_ingestion_timestamp", current_timestamp()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Adding Source Information:

# COMMAND ----------

from pyspark.sql.functions import lit

bronze_df = bronze_df.withColumn(
    "bronze_source", lit("/Volumes/retail_sales_pipeline/default/retail_sales_volume/retail sales data.csv")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Column Name Space Handling:

# COMMAND ----------

from pyspark.sql.functions import col

bronze_df = bronze_df.select([col(c).alias(c.replace(" ", "_")) for c in bronze_df.columns])

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Dataset Schema Validation:

# COMMAND ----------

bronze_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Detaset Count Validation:

# COMMAND ----------

bronze_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Writing to Bronze Delta Table:

# COMMAND ----------


bronze_df.write.format("delta").mode("overwrite").saveAsTable("retail_sales_pipeline.default.bronze_table")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver Layer:

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Reading Bronze Data:

# COMMAND ----------

silver_df = spark.read.table("retail_sales_pipeline.default.bronze_table")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Handling Missing Values:

# COMMAND ----------

silver_df = silver_df.fillna({
    "Sales": 0,
    "Quantity": 0,
    "Discount": 0,
    "Profit": 0
})

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Dropping Duplicate Values:

# COMMAND ----------

silver_df = silver_df.dropDuplicates(["Order_ID"])

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Filtering Invalid Records:

# COMMAND ----------

from pyspark.sql.functions import col

silver_df = silver_df.filter(
    (col("Sales") > 0) &
    (col("Quantity") > 0) &
    (col("Discount") > 0) &
    (col("Profit") > 0)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Standardize Data Types:

# COMMAND ----------

from pyspark.sql.functions import col

silver_df = silver_df.withColumn("Sales", col("Sales").cast("double")) \
    .withColumn("Quantity", col("Quantity").cast("integer")) \
    .withColumn("Discount", col("Discount").cast("double")) \
    .withColumn("Profit", col("Profit").cast("double"))

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Standardize Text:

# COMMAND ----------

from pyspark.sql.functions import trim, col, upper

silver_df = silver_df.withColumn("Product_Name", trim(col("Product_Name"))).withColumn("Product_Name", upper(col("Product_Name"))).withColumn("Product_Name", trim(col("Product_Name"))).withColumn("Product_Name", upper(col("Product_Name")))

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Create Derived Columns:

# COMMAND ----------

from pyspark.sql.functions import col

silver_df = silver_df.withColumn(
    "Unit_Price", col("Sales").cast("double") / col("Quantity").cast("double")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Writing to Silver Detla Table:

# COMMAND ----------

silver_df.write.format("delta").mode("overwrite").saveAsTable("retail_sales_pipeline.default.silver_table")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold Layer:

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Reading Silver Data:
# MAGIC

# COMMAND ----------

gold_df = spark.read.table("retail_sales_pipeline.default.silver_table")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Sales by Region:

# COMMAND ----------

gold_region_sales = (
    silver_df.groupBy("Region").sum("Sales")
)

display(gold_region_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Sales by Category of Goods:

# COMMAND ----------

gold_category_sales = (
    silver_df.groupBy("Category_of_Goods").sum("Sales")
)

display(gold_category_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Sales by Segment:

# COMMAND ----------

gold_segment_sales = (
    silver_df.groupBy("Segment").sum("Sales")
)

display(gold_segment_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Sales by Country:

# COMMAND ----------

gold_country_sales = (
    silver_df.groupBy("Country").sum("Sales")
)

display(gold_country_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Monthly Sales Trend:

# COMMAND ----------

from pyspark.sql.functions import month

gold_monthly_sales = (
    silver_df.groupBy(month("Order_Date").alias("Month")).sum("Sales")
)

display(gold_monthly_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Top 10 Products by Sales:

# COMMAND ----------

gold_top_products = (
    silver_df.groupBy("Product_Name").sum("Sales").orderBy("sum(Sales)",ascending=False).limit(10)
)

display(gold_top_products)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Profit by Region:

# COMMAND ----------

gold_profit_region = (
    silver_df.groupBy("Region").sum("Profit")
)

display(gold_profit_region)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Ranking Products by Sales:

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, desc

window_spec = Window.orderBy(desc("Sales"))
gold_df = gold_df.withColumn(
    "sales_rank", row_number().over(window_spec)
)