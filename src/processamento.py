from pyspark.sql import SparkSession
from pyspark.sql.functions import col ,  regexp_replace, sum, avg
Spark = SparkSession.builder\
.appName("Bolsa familia")\
.getOrCreate()

caminho_csv = "dados/pagamentos.csv"

df = Spark.read\
.option("header", True)\
.option("inferSchema", True)\
.option("sep",";")\
.option("encoding","ISO-8859-1")\
.csv(caminho_csv)

df.show(10)
df.printSchema()

# PADRONIZAÇÃO DE DADOS

df_tratado = df.withColumnRenamed(\
  "MÊS COMPETÊNCIA", "mes_competencia"
)


#processamento com poucas colunas
colunas_padrao = {
  
  "MÊS COMPETÊNCIA": "mes_competencia",
  "MÊS REFERÊNCIA": "mes_compentencia",
  "UF":"uf",
  "CÓDIGO MUNICÍPIO SIAFI": "codigo_municipio",
  "CPF FAVORECIDO": "cpf_favorecido",
  "NOME MUNICÍPIO":"nome_municipio",
  "NIS FAVORECIDO": "nis_favorecido",
  "NOME FAVORECIDO": "nome_favorecido",
  "VALOR PARCELA": "valor_parcela"

}

for antiga, nova in colunas_padrao.items():
  df_tratado = df_tratado.withColumnRenamed(antiga,nova)

# Tratamento Automatico
import unicodedata
import re
def padronizar_nome(col):
   col = col.lower()
   col = unicodedata.normalize("NFD", col)
   col = col.encore("ascii","ignore").decode("utf-8")
   col = re.sub(r"[^a-z0-9]+","_", col)
   col = col.strip("_")
   return col 


df_tratado = df_tratado.toDF(
    *[padronizar_nome(c) for c in df_tratado.columns]
)
# trata valores nulos de uma coluna da tabela expecifica
#df_tratado = df_tratado.dropna(subset=["valor_parcela"])

#trata valores nulos da tabela inteira
df_tratado = df_tratado.dropna()

#troca vírgula por ponto
df_tratado = df_tratado.withColumn(
  "valor_parcela",
  regexp_replace(col("valor_parcelar"), ",",".")

 )  
df_tratado = df_tratado.withColumn(
    "valor_parcela",
    col("valor_parcela").cast("decimal(10,2)")
  )

df_tratado.agg(
    sum("valor_parcela").alias("total_pago"),
    avg("valor_parcela").alias("media_pagamento")
).show()

df_tratado.groupBy("uf")\
    .agg(sum("valor_parcela").alias("total_pago"))\
    .orderBy("total_pago", ascending=False)\
    .show(26)

    # 13

media_geral = df_tratado.agg(avg("valor_parcela")).collect()[0] [0]
print(f"para fins de comparação, a média geral de cada parcela e R$ {media_geral:.2f}")

# Gráfico
plt.figure()
plt.bar(df_uf["uf"], df_uf["total_pago"])
plt.title("Top 10 UFs - Total Pago Bolsa Família")
plt.xlabel("UF")
plt.ylabel("Total Pago")
plt.show()

df_tratado.show()

