from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ENTRADA_RAW = "saida/raw/anp"
SAIDA_SILVER = "saida/silver/anp"


def tratar(df):
    df = df.withColumn("data_da_coleta", F.to_date(F.col("data_da_coleta"), "dd/MM/yyyy")) #trata a data

    for c in ["valor_de_venda", "valor_de_compra"]:
        df = df.withColumn(
            c,
            F.regexp_replace(F.col(c), ",", ".").cast("decimal(10,2)"),
        )
    
    df = df.withColumn("numero_rua", F.col("numero_rua").cast("string")) # convertido em texto devido a excessões como: S/N e etc.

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