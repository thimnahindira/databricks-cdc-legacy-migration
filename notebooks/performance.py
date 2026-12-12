# Databricks notebook source
# MAGIC %md
# MAGIC # Estudo de performance: antes e depois de otimizar
# MAGIC
# MAGIC Depois da migração, a pergunta do negócio vira "por que minha consulta está lenta?".
# MAGIC Este notebook cria uma versão grande da tabela de contratos (~20 milhões de linhas),
# MAGIC mede consultas típicas, aplica **OPTIMIZE** e **liquid clustering**, e mede de novo.
# MAGIC
# MAGIC Anote os números da sua execução na tabela do final: eles variam com o tamanho do
# MAGIC compute, e o importante é a comparação.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")  # noqa: F821
dbutils.widgets.text("schema", "migracao_dev")  # noqa: F821
catalog = dbutils.widgets.get("catalog")  # noqa: F821
schema = dbutils.widgets.get("schema")  # noqa: F821
table = f"{catalog}.{schema}.contratos_grande"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Gerar a tabela grande, gravada em muitos arquivos pequenos (o "pior caso")

# COMMAND ----------

from pyspark.sql import functions as F  # noqa: E402

big = (
    spark.range(20_000_000)  # noqa: F821
    .withColumn("id_cliente", (F.rand(1) * 500_000).cast("bigint"))
    .withColumn(
        "produto",
        F.element_at(
            F.array(*[F.lit(p) for p in ["consignado", "pessoal", "veiculo", "capital_de_giro"]]),
            (F.rand(2) * 4).cast("int") + 1,
        ),
    )
    .withColumn(
        "uf",
        F.element_at(
            F.array(
                *[F.lit(u) for u in ["SP", "RJ", "MG", "PR", "RS", "BA", "PE", "CE", "DF", "SC"]]
            ),
            (F.rand(3) * 10).cast("int") + 1,
        ),
    )
    .withColumn("valor_contratado", F.round(F.rand(4) * 80000 + 1000, 2))
    .withColumn("data_contratacao", F.date_add(F.lit("2020-01-01"), (F.rand(5) * 2190).cast("int")))
    .withColumnRenamed("id", "id_contrato")
)
big.repartition(400).write.mode("overwrite").saveAsTable(table)
display(spark.sql(f"DESCRIBE DETAIL {table}").select("numFiles", "sizeInBytes"))  # noqa: F821

# COMMAND ----------

import time  # noqa: E402

QUERIES = {
    "um_cliente": f"SELECT * FROM {table} WHERE id_cliente = 123456",
    "uf_e_periodo": f"""SELECT produto, SUM(valor_contratado) FROM {table}
                       WHERE uf = 'PE' AND data_contratacao BETWEEN '2024-01-01' AND '2024-03-31'
                       GROUP BY produto""",
    "agregado_total": f"SELECT uf, COUNT(*), AVG(valor_contratado) FROM {table} GROUP BY uf",
}


def measure(label: str) -> dict:
    results = {}
    for name, sql in QUERIES.items():
        spark.sql(sql).collect()  # noqa: F821  (aquecimento)
        start = time.time()
        spark.sql(sql).collect()  # noqa: F821
        results[name] = round(time.time() - start, 2)
    print(label, results)
    return results


before = measure("antes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Liquid clustering pelas colunas mais filtradas + OPTIMIZE

# COMMAND ----------

spark.sql(f"ALTER TABLE {table} CLUSTER BY (id_cliente, uf, data_contratacao)")  # noqa: F821
spark.sql(f"OPTIMIZE {table}")  # noqa: F821
display(
    spark.sql(f"DESCRIBE DETAIL {table}").select("numFiles", "sizeInBytes", "clusteringColumns")
)  # noqa: E501,F821

# COMMAND ----------

after = measure("depois")
display(
    spark.createDataFrame(  # noqa: F821
        [(q, before[q], after[q], round(before[q] / max(after[q], 0.01), 1)) for q in QUERIES],
        "consulta string, antes_s double, depois_s double, ganho_x double",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. O que observar
# MAGIC
# MAGIC - **numFiles** antes e depois: muitos arquivos pequenos custam caro para abrir.
# MAGIC - Consultas **seletivas** (um cliente, uma UF num período) devem ganhar mais, porque o
# MAGIC   clustering permite pular arquivos inteiros (*data skipping*). Confira em
# MAGIC   *Query profile* > "files pruned".
# MAGIC - O **agregado total** lê tudo de qualquer jeito, então o ganho tende a ser pequeno.
# MAGIC   Otimização tem alvo: depende das consultas que o negócio faz.
# MAGIC
# MAGIC | Consulta | Antes (s) | Depois (s) | Arquivos lidos antes/depois |
# MAGIC |---|---|---|---|
# MAGIC | um_cliente | | | |
# MAGIC | uf_e_periodo | | | |
# MAGIC | agregado_total | | | |

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {table}")  # noqa: F821  (limpa para não ocupar espaço)
