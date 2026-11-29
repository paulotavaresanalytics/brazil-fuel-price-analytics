from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ENTRADA_RAW = "saida/raw/anp"
SAIDA_SILVER = "saida/silver/anp"

def converter_tipos(df):
    df = df.withColumn("data_da_coleta", F.to_date(F.col("data_da_coleta"), "dd/MM/yyyy"))

    for c in ["valor_de_venda", "valor_de_compra"]:
        df = df.withColumn(
            c,
            F.regexp_replace(F.col(c), ",", ".").cast("decimal(10,2)"),
        )

    return df

def remover_espacos_das_colunas_texto(df):
    colunas_texto = [c for c, tipo in df.dtypes if tipo == "string"]
    for c in colunas_texto:
        df = df.withColumn(c, F.trim(F.col(c)))
    return df


def converter_texto_vazio_em_nulo(df):
    colunas_texto = [c for c, tipo in df.dtypes if tipo == "string"]
    for c in colunas_texto:
        df = df.withColumn(c, F.when(F.col(c) == "", None).otherwise(F.col(c)))
    return df


def tratar(df):
    df = converter_tipos(df)
    df = remover_espacos_das_colunas_texto(df)
    df = converter_texto_vazio_em_nulo(df)
    return df


def main() -> None:
    spark = SparkSession.builder.master("local[*]").appName("silver_anp").getOrCreate()
    df = spark.read.parquet(ENTRADA_RAW)
    df = tratar(df)
    df.write.mode("overwrite").parquet(SAIDA_SILVER)
    df.printSchema()
    df.show(5, truncate=False)
    print(df.count())
    spark.stop()


if __name__ == "__main__":
    main()