# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver Layer

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Access Using App

# COMMAND ----------

# keep it safe


# COMMAND ----------

# MAGIC %md
# MAGIC # Data Loading
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reading Data

# COMMAND ----------

df_cal = spark.read.format('csv')\
            .option("header",True)\
            .option("inferSchema",True)\
            .load('abfss://bronze@awstoragelakep.dfs.core.windows.net/AdventureWorks_Calendar')



# COMMAND ----------

df_cal.display()

# COMMAND ----------

df_cus = spark.read.format('csv')\
            .option("header", True)\
            .option("inferSchema", True)\
            .load('abfss://bronze@awstoragelakep.dfs.core.windows.net/AdventureWorks_Customers')

df_procat = spark.read.format('csv')\
            .option("header", True)\
            .option("inferSchema", True)\
            .load('abfss://bronze@awstoragelakep.dfs.core.windows.net/AdventureWorks_Product_Categories')

df_pro = spark.read.format('csv')\
            .option("header", True)\
            .option("inferSchema", True)\
            .load('abfss://bronze@awstoragelakep.dfs.core.windows.net/AdventureWorks_Products')

df_ret = spark.read.format('csv')\
            .option("header", True)\
            .option("inferSchema", True)\
            .load('abfss://bronze@awstoragelakep.dfs.core.windows.net/AdventureWorks_Returns')

df_sales = spark.read.format('csv')\
            .option("header", True)\
            .option("inferSchema", True)\
            .load('abfss://bronze@awstoragelakep.dfs.core.windows.net/AdventureWorks_Sales*')

# COMMAND ----------

df_ter = spark.read.format('csv')\
            .option("header", True)\
            .option("inferSchema", True)\
            .load('abfss://bronze@awstoragelakep.dfs.core.windows.net/AdventureWorks_Territories')

df_subcat = spark.read.format('csv')\
            .option("header", True)\
            .option("inferSchema", True)\
            .load('abfss://bronze@awstoragelakep.dfs.core.windows.net/Product_Subcategories')

# COMMAND ----------

# MAGIC %md
# MAGIC # Transfromation

# COMMAND ----------

# MAGIC %md
# MAGIC #### Calendar

# COMMAND ----------

df_cal.display()

# COMMAND ----------

df_cal = df_cal.withColumn('Month',month(col('Date')))\
            .withColumn('Year',year(col('Date')))

# COMMAND ----------

df_cal.display()

# COMMAND ----------

df_cal.write.format('parquet')\
            .mode('append')\
            .option("path", "abfss://sliver@awstoragelakep.dfs.core.windows.net/AdventureWorks_Calendar")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### customers

# COMMAND ----------

df_cus.display()

# COMMAND ----------

df_cus.withColumn("fullName",concat(col('Prefix'),lit(' '),col('FirstName'),lit(' '),col('LastName'))).display()

# COMMAND ----------

df_cus = df_cus.withColumn('fullName',concat_ws(' ',col('Prefix'),col('FirstName'),col('lastName')))

# COMMAND ----------

df_cus.display()

# COMMAND ----------

df_cus.write.format('parquet')\
            .mode('append')\
            .option("path", "abfss://sliver@awstoragelakep.dfs.core.windows.net/AdventureWorks_Customers")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sub Catergories

# COMMAND ----------

df_subcat.display()

# COMMAND ----------

df_subcat.write.format('parquet')\
            .mode('append')\
            .option("path", "abfss://sliver@awstoragelakep.dfs.core.windows.net/AdventureWorks_subcategories")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Products
# MAGIC

# COMMAND ----------

df_pro.display()

# COMMAND ----------

df_pro = df_pro.withColumn('ProductSKU',split(col('ProductSKU'),'-')[0])\
                .withColumn('ProductName',split(col('ProductName'),' ')[0])

# COMMAND ----------

df_pro.display()

# COMMAND ----------

df_pro.write.format('parquet')\
            .mode('append')\
            .option("path", "abfss://sliver@awstoragelakep.dfs.core.windows.net/AdventureWorks_Products")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Return

# COMMAND ----------

df_ret.write.format('parquet')\
            .mode('append')\
            .option("path", "abfss://sliver@awstoragelakep.dfs.core.windows.net/AdventureWorks_returns")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Territories

# COMMAND ----------

df_ter.write.format('parquet')\
            .mode('append')\
            .option("path", "abfss://sliver@awstoragelakep.dfs.core.windows.net/AdventureWorks_territories")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sales

# COMMAND ----------

df_sales.display()

# COMMAND ----------

df_sales = df_sales.withColumn('StockDate',to_timestamp('StockDate'))

# COMMAND ----------

df_sales = df_sales.withColumn('OrderNumber',regexp_replace(col('OrderNumber'),'S','T'))

# COMMAND ----------

df_sales = df_sales.withColumn('multiply',col('OrderLineItem')*col('OrderQuantity'))

# COMMAND ----------

df_sales.display()

# COMMAND ----------

df_sales.write.format('parquet')\
            .mode('append')\
            .option("path", "abfss://sliver@awstoragelakep.dfs.core.windows.net/AdventureWorks_Sales")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sales Analysis

# COMMAND ----------

df_sales.groupBy('OrderDate').agg(count('OrderNumber').alias('total_order')).display()

# COMMAND ----------

df_procat.display()

# COMMAND ----------

df_ter.display()

# COMMAND ----------

git init
git add .
git commit -m "Adventure Works Data Engineering Project"
git branch -M main
git remote add origin https://github.com/kadlepremvasanth/Adventure-Works-Data-Engineering-Project.git
git push -u origin main