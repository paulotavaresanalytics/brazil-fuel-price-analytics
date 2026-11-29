from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ENTRADA_RAW = "saida/raw/anp"
SAIDA_SILVER = "saida/silver/anp"
MAPA_BANDEIRA = {
    "ATEM' S": "ATEMS",
    "D`MAIS": "DMAIS",
}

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
    df = remover_espacos_do_numero_rua(df)          # primeiro os espaços
    df = padronizar_numero_rua_com_hifen_entre_numeros(df)
    df = padronizar_numero_rua_sem_numero(df)       # depois o S/N
    df = padronizar_bandeira(df)
    df = remover_duplicatas_com_contagem(df)
    return df

def remover_espacos_do_numero_rua(df):
    return df.withColumn(
        "numero_rua",
        F.regexp_replace(F.col("numero_rua"), r"\s+(?=\D)|(?<=\D)\s+", ""),
    )

def padronizar_numero_rua_com_hifen_entre_numeros(df):
    return df.withColumn(
        "numero_rua",
        F.regexp_replace(F.col("numero_rua"), r"(?<=\d)\s+(?=\d)", "-"),
    )


def padronizar_numero_rua_sem_numero(df):
    padrao_sem_numero = r"^S\s*[/\-.]?\s*N\s*[ºO°R.]*$"
    return df.withColumn(
        "numero_rua",
        F.when(F.upper(F.col("numero_rua")).rlike(padrao_sem_numero), "Sem número")
         .otherwise(F.col("numero_rua")),
    )

def padronizar_bandeira(df):
    texto = F.upper(F.trim(F.col("bandeira")))
    texto = F.translate(texto, "ÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇ", "AAAAAEEEEIIIIOOOOOUUUUC")
    texto = F.regexp_replace(texto, r"\s+", " ")
    df = df.withColumn("bandeira", texto)
    return df.replace(MAPA_BANDEIRA, subset=["bandeira"])

def remover_duplicatas_com_contagem(df):
    total_antes = df.count()
    df = df.dropDuplicates()
    total_depois = df.count()
    print(f"Duplicatas: antes={total_antes} depois={total_depois} removidas={total_antes - total_depois}")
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