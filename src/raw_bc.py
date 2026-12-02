from pyspark.sql import SparkSession

PASTA_JSON = "data/bc"
SAIDA_RAW = "saida/raw/bc"

def main() -> None:
    spark = SparkSession.builder.master("local[*]").appName("raw_bc").getOrCreate()
    df = spark.read.json(PASTA_JSON, multiLine=True, schema="data string, valor string")

    df.write.mode("overwrite").parquet(SAIDA_RAW)

    df.printSchema()
    print(df.count())
    df.show(3)

    spark.stop()

if __name__ == "__main__":
    main()