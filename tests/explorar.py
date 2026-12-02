from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[*]").getOrCreate()
df = spark.read.parquet("saida/silver/anp")

print("=== numero_rua não numérico ===")
(df.filter(~F.col("numero_rua").rlike(r"^[0-9]+$"))
   .groupBy("numero_rua").count().orderBy(F.desc("count")).show(50, truncate=False))

print("=== bandeiras distintas ===")
df.groupBy("bandeira").count().orderBy(F.desc("count")).show(200, truncate=False)

spark.stop()