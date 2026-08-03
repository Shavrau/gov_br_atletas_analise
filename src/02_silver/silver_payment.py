# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
from pyspark.sql.functions import to_date, col,trim, regexp_replace

# COMMAND ----------

import sys
sys.path.append('/Workspace/Users/rhian.souza@programmers.com.br/gov_br_atletas_analise/src/utils')

# COMMAND ----------

import silver_utils

# COMMAND ----------

df_atletas_abril = spark.table("projeto_gov.bronze.atletas_abril")


# COMMAND ----------

columns_to_drop = [
    "cpf",
    "_valor_pago_"
]

# COMMAND ----------

columns_type = {
    "edital": "string",
    "nome_do_atleta": "string",
    "categoria": "string",
    "modalidade": "string",
    "situação": "string",
    "data_de_pagamento": "date",
    "data_de_referência": "date",
    "uf": "string",
    "municipio": "string",
    "valor_pago": "double"
}

# COMMAND ----------

df_atletas_abril = df_atletas_abril \
    .withColumn("valor_pago", regexp_replace(col("valor_pago"), r"[R\$\s]", "")) \
    .withColumn("valor_pago", regexp_replace(col("valor_pago"), r"\.", "")) \
    .withColumn("valor_pago", regexp_replace(col("valor_pago"), ",", ".")) \
    .withColumn("valor_pago", trim(col("valor_pago")))

# COMMAND ----------

df_atletas_abril = silver_utils.cleanse_data(df_atletas_abril, columns_to_drop)

# COMMAND ----------

for column_name, data_type in columns_type.items():
    df_atletas_abril = df_atletas_abril\
        .withColumn(column_name, col(column_name).cast(data_type))

# COMMAND ----------

df_atletas_abril = df_atletas_abril.drop("cpf")

# COMMAND ----------

display(df_atletas_abril)


# COMMAND ----------

df_atletas_abril.write.option("overwriteSchema", "true").mode("overwrite").saveAsTable("projeto_gov.silver.atletas_abril")

# COMMAND ----------

# CONCAT('BR-', source.uf) 