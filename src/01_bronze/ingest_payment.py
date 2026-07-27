# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
import sys
sys.path.append('/Workspace/Users/rhian.souza@programmers.com.br/gov_br_atletas_analise/src/utils')

# COMMAND ----------

import bronze_utils

# COMMAND ----------

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

df_atletas_abril = spark.read.csv(f"/Volumes/projeto_gov/bronze/atletas/gov-csv/PDA202604 - BolsaAtleta(Planilha1).csv", header=True, inferSchema=True,sep=";")

# COMMAND ----------

df_atletas_abril = bronze_utils.transform_to_string(df_atletas_abril)

# COMMAND ----------

display(df_atletas_abril)

# COMMAND ----------

# MAGIC %md
# MAGIC column names to snake_case

# COMMAND ----------

df_atletas_abril = bronze_utils.remove_bda_chars_from_columns(df_atletas_abril)

# COMMAND ----------

# MAGIC %md
# MAGIC Salvamentos

# COMMAND ----------

display(df_atletas_abril)

# COMMAND ----------

df_atletas_abril = bronze_utils.save_to_bronze(df_atletas_abril, 'atletas_abril')