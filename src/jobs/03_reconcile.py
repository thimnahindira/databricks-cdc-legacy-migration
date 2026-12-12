"""Compara a foto do legado com as tabelas do lakehouse e falha se houver divergência."""

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from migration.config import BUSINESS_COLUMNS, KEYS, TABLES, TYPES, from_args
from migration.reconcile import compare, scd2_problems, summarize, typed

cfg = from_args()
spark = SparkSession.builder.getOrCreate()
checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
summaries, failures = [], []

for table in TABLES:
    key, columns = KEYS[table], BUSINESS_COLUMNS[table]
    source = typed(spark.read.json(cfg.snapshot_path(table)), TYPES[table])
    target = typed(spark.table(cfg.table(f"{table}_atual")), TYPES[table])
    history = spark.table(cfg.table(f"{table}_historico"))

    joined, divergences = compare(source, target, key, columns)
    summary = summarize(table, source, target, joined)
    problems = scd2_problems(history, target, key)
    summaries.append(
        (
            checked_at,
            table,
            summary.linhas_origem,
            summary.linhas_destino,
            summary.faltando_no_destino,
            summary.sobrando_no_destino,
            summary.valores_diferentes,
            "; ".join(problems),
            summary.ok and not problems,
        )
    )

    (
        divergences.withColumn("tabela", F.lit(table))
        .withColumn("verificado_em", F.lit(checked_at))
        .withColumn(key, F.col(key).cast("string"))
        .withColumnRenamed(key, "chave")
        .write.mode("append")
        .saveAsTable(cfg.table("reconciliacao_divergencias"))
    )

    print(f"{table}: {summary}  historico: {problems or 'ok'}")
    if not summary.ok or problems:
        failures.append(table)

spark.createDataFrame(
    summaries,
    "verificado_em timestamp, tabela string, linhas_origem long, linhas_destino long, "
    "faltando_no_destino long, sobrando_no_destino long, valores_diferentes long, "
    "problemas_historico string, ok boolean",
).write.mode("append").saveAsTable(cfg.table("reconciliacao"))

if failures:
    raise RuntimeError(f"reconciliação falhou para: {', '.join(failures)}")
print("origem e destino batem")
