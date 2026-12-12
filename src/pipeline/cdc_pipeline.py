# Lakeflow Declarative Pipeline: aplica o log de mudanças do legado no lakehouse.
#
# Para cada tabela do legado (clientes e contratos):
#   1. <tabela>_cdc_raw      Auto Loader lê os arquivos de CDC como chegaram.
#   2. <tabela>_cdc_clean    tipa os campos e barra eventos inválidos (expectations).
#   3. <tabela>_atual        AUTO CDC tipo 1: a foto atual, igual ao legado.
#   4. <tabela>_historico    AUTO CDC tipo 2: toda versão de cada registro, com
#                            __START_AT e __END_AT.
#
# O pipeline não precisa de código para ordenar eventos, tratar duplicidade de versão
# ou apagar registros: o AUTO CDC faz isso a partir de `sequence_by` e `apply_as_deletes`.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING = spark.conf.get("migration.landing_path")  # noqa: F821 (spark existe no pipeline)

TABLES = {
    "clientes": {
        "key": "id_cliente",
        "types": {
            "id_cliente": "bigint",
            "nome": "string",
            "cidade": "string",
            "uf": "string",
            "segmento": "string",
            "renda_mensal": "decimal(14,2)",
        },
    },
    "contratos": {
        "key": "id_contrato",
        "types": {
            "id_contrato": "bigint",
            "id_cliente": "bigint",
            "produto": "string",
            "valor_contratado": "decimal(14,2)",
            "taxa_mensal": "decimal(8,4)",
            "parcelas": "int",
            "status": "string",
        },
    },
}

VALID_EVENT = {
    "chave_presente": "key_value IS NOT NULL",
    "operacao_conhecida": "operation IN ('INSERT', 'UPDATE', 'DELETE')",
    "sequencia_presente": "sequence_num IS NOT NULL",
}


def define_table(name: str, key: str, types: dict) -> None:
    @dp.table(name=f"{name}_cdc_raw", comment=f"Eventos de CDC de {name}, como chegaram do legado.")
    def raw():
        return (
            spark.readStream.format("cloudFiles")  # noqa: F821
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "false")
            .load(f"{LANDING}/cdc/{name}")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
        )

    @dp.table(name=f"{name}_cdc_clean", comment=f"Eventos de {name} tipados e validados.")
    @dp.expect_all_or_drop(VALID_EVENT)
    def clean():
        typed = [F.col(c).cast(t).alias(c) for c, t in types.items()]
        return (
            spark.readStream.table(f"{name}_cdc_raw")  # noqa: F821
            .select(
                F.col("operation"),
                F.col("sequence_num").cast("bigint").alias("sequence_num"),
                F.to_timestamp("commit_ts").alias("commit_ts"),
                *typed,
                F.col("_ingested_at"),
            )
            .withColumn("key_value", F.col(key))
        )

    for target, scd in ((f"{name}_atual", 1), (f"{name}_historico", 2)):
        dp.create_streaming_table(
            name=target,
            comment=f"{name}: {'foto atual' if scd == 1 else 'histórico completo (SCD 2)'}.",
        )
        dp.create_auto_cdc_flow(
            target=target,
            source=f"{name}_cdc_clean",
            keys=[key],
            sequence_by=F.col("sequence_num"),
            apply_as_deletes=F.expr("operation = 'DELETE'"),
            except_column_list=["operation", "sequence_num", "key_value", "_ingested_at"],
            stored_as_scd_type=scd if scd == 1 else "2",
        )


for table_name, spec in TABLES.items():
    define_table(table_name, spec["key"], spec["types"])


@dp.materialized_view(
    name="carteira_por_produto",
    comment="Visão de negócio pós-migração: carteira ativa por produto e status.",
)
def carteira_por_produto():
    return (
        spark.read.table("contratos_atual")  # noqa: F821
        .groupBy("produto", "status")
        .agg(
            F.count("*").alias("contratos"),
            F.sum("valor_contratado").alias("valor_total"),
            F.round(F.avg("taxa_mensal"), 4).alias("taxa_media"),
        )
    )
