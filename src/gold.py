from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SILVER_ANP = "saida/silver/anp"
SILVER_BC = "saida/silver/bc"
SAIDA_GOLD = "saida/gold"

def main() -> None:
    spark = SparkSession.builder.master("local[*]").appName("silver_anp").getOrCreate()
    spark = SparkSession.builder.master("local[*]").appName("silver_bc").getOrCreate()
    anp = spark.read.parquet(SILVER_ANP)     
    bc = spark.read.parquet(SILVER_BC)
    
    anp.printSchema()
    bc.printSchema()
    print(anp.count())
    print(bc.count())

    anp = anp.withColumn("mes", F.date_format("data_da_coleta", "yyyy-MM"))

    preco_mes = (
        anp.groupBy("estado_sigla", "produto", "mes")
        .agg(
            F.round(F.avg("valor_de_venda"), 2).alias("preco_medio"),
            F.count("*").alias("qtd_coletas"),
        )
    )

    preco_mes.show(10)
    dolar_mes = (
    bc.groupBy("mes")
    .agg(F.round(F.avg("valor"), 4).alias("dolar_medio"))
)
    print(preco_mes.count())

    dolar_mes.orderBy("mes").show()

    gold = preco_mes.join(dolar_mes, on="mes", how="left")

    gold = gold.withColumn(
    "preco_medio_usd",
    F.round(F.col("preco_medio") / F.col("dolar_medio"), 4),
)

    gold.select(
        F.sum(F.col("dolar_medio").isNull().cast("int")).alias("sem_dolar")
    ).show()  # deve ser 0

    gold.orderBy("estado_sigla", "produto", "mes").show(12)

    # organiza a gravação em parquet
    gold = gold.select(
    "estado_sigla", "produto", "mes", "preco_medio", "qtd_coletas", "dolar_medio", "preco_medio_usd"
)

    gold.write.mode("overwrite").parquet(SAIDA_GOLD)
    spark.stop()

if __name__ == "__main__":
    main()