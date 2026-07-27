from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def drop_columns(
    df: DataFrame,
    columns_to_drop: dict
) -> DataFrame:
    for column in columns_to_drop:
        df_clean =  df.drop(column)

    return df_clean

def invert_uf_and_city(df):
    return(
        df.withColumnRenamed("UF", "placeholder")
        .withColumnRenamed("Municipio", "UF")
        .withColumnRenamed("placeholder", "Municipio")

    )

def trim_caracteres(df) -> DataFrame:
    return(
        df.select([F.col(x).alias(x.lower()) for x in df.columns])
    )


def cleanse_data(
    df: DataFrame,
    columns_to_drop: dict,
) -> DataFrame:
    df_clean = (
        df.transform(invert_uf_and_city)
        .transform(drop_columns,columns_to_drop)
        .transform(trim_caracteres)
    )

    return df_clean