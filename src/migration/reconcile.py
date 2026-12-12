"""Reconciliação entre o legado (origem) e o lakehouse (destino).

Em migração, "parece certo" não basta. Aqui a comparação é linha a linha:

* contagem de registros dos dois lados;
* chaves que existem só na origem (faltando no destino) ou só no destino (sobrando);
* registros com a mesma chave mas valores diferentes, detectados por checksum
  (SHA-256 das colunas de negócio).

O resultado é um resumo por tabela e a lista das divergências para investigar.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass
class Summary:
    tabela: str
    linhas_origem: int
    linhas_destino: int
    faltando_no_destino: int
    sobrando_no_destino: int
    valores_diferentes: int

    @property
    def ok(self) -> bool:
        return (
            self.linhas_origem == self.linhas_destino
            and self.faltando_no_destino == 0
            and self.sobrando_no_destino == 0
            and self.valores_diferentes == 0
        )


def typed(df: DataFrame, types: dict[str, str]) -> DataFrame:
    return df.select([F.col(c).cast(t).alias(c) for c, t in types.items()])


def row_hash(columns: list[str]) -> Column:
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<nulo>")) for c in columns]
    return F.sha2(F.concat_ws("||", *parts), 256)


def compare(
    source: DataFrame, target: DataFrame, key: str, columns: list[str]
) -> tuple[DataFrame, DataFrame]:
    """Devolve (todas as chaves com o seu status, só as divergências)."""
    src = source.select(F.col(key), row_hash(columns).alias("hash_origem"))
    tgt = target.select(F.col(key), row_hash(columns).alias("hash_destino"))
    joined = src.join(tgt, key, "full_outer").withColumn(
        "status",
        F.when(F.col("hash_destino").isNull(), "faltando_no_destino")
        .when(F.col("hash_origem").isNull(), "sobrando_no_destino")
        .when(F.col("hash_origem") != F.col("hash_destino"), "valores_diferentes")
        .otherwise("ok"),
    )
    return joined, joined.filter(F.col("status") != "ok")


def summarize(table: str, source: DataFrame, target: DataFrame, joined: DataFrame) -> Summary:
    counts = {r["status"]: r["count"] for r in joined.groupBy("status").count().collect()}
    return Summary(
        tabela=table,
        linhas_origem=source.count(),
        linhas_destino=target.count(),
        faltando_no_destino=counts.get("faltando_no_destino", 0),
        sobrando_no_destino=counts.get("sobrando_no_destino", 0),
        valores_diferentes=counts.get("valores_diferentes", 0),
    )


def scd2_problems(history: DataFrame, current: DataFrame, key: str) -> list[str]:
    """Checagens do histórico: uma versão vigente por chave e vigentes == foto atual."""
    problems = []
    vigentes = history.filter(F.col("__END_AT").isNull())
    dup = vigentes.groupBy(key).count().filter("count > 1").count()
    if dup:
        problems.append(f"{dup} chaves com mais de uma versão vigente")
    if vigentes.count() != current.count():
        problems.append(
            f"vigentes no histórico ({vigentes.count()}) diferente da foto atual "
            f"({current.count()})"
        )
    invertidas = history.filter(F.col("__END_AT") < F.col("__START_AT")).count()
    if invertidas:
        problems.append(f"{invertidas} versões terminam antes de começar")
    return problems
