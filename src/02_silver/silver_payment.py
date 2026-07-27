# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
import sys
sys.path.append('/Workspace/Users/rhian.souza@programmers.com.br/gov_br_atletas_analise/src/utils')

# COMMAND ----------

import silver_utils

# COMMAND ----------

df_atletas_abril = spark.table("projeto_gov.bronze.atletas_abril")


# COMMAND ----------

columns_to_drop = [
    "CPF"
]

# COMMAND ----------

df_atletas_abril = silver_utils.cleanse_data(df_atletas_abril, columns_to_drop)

# COMMAND ----------

display(df_atletas_abril)


# COMMAND ----------

df_atletas_abril.write.mode("overwrite").saveAsTable("projeto_gov.silver.atletas_abril")