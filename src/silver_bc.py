from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ENTRADA_RAW = "saida/raw/bc"
SAIDA_SILVER = "saida/silver/bc"

def main() -> None:
    spark = SparkSession.builder.master("local[*]").appName("silver_bc").getOrCreate()
    df = spark.read.parquet(ENTRADA_RAW)

    df = df.withColumn("data", F.to_date("data", "dd/MM/yyyy"))
    df = df.withColumn("valor", F.col("valor").cast("decimal(10,4)"))
    df = df.withColumn("mes", F.date_format("data", "yyyy-MM"))

    df.groupBy("mes").count().orderBy("mes").show()

    df.printSchema()
    print(df.count())
    df.show(3)

    df.select(
    F.sum(F.col("data").isNull().cast("int")).alias("data_nula"),
    F.sum(F.col("valor").isNull().cast("int")).alias("valor_nulo"),
).show()

    df.write.mode("overwrite").parquet(SAIDA_SILVER)
    spark.stop()

if __name__ == "__main__":
    main()