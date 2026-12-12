"""Nomes e caminhos compartilhados entre o gerador, o pipeline e a reconciliação."""

from __future__ import annotations

import argparse
from dataclasses import dataclass

TABLES = ("clientes", "contratos")
KEYS = {"clientes": "id_cliente", "contratos": "id_contrato"}

# Colunas de negócio de cada tabela, na ordem usada para o checksum de reconciliação.
BUSINESS_COLUMNS = {
    "clientes": ["id_cliente", "nome", "cidade", "uf", "segmento", "renda_mensal"],
    "contratos": [
        "id_contrato",
        "id_cliente",
        "produto",
        "valor_contratado",
        "taxa_mensal",
        "parcelas",
        "status",
    ],
}


# Tipos no destino (os mesmos usados no pipeline).
TYPES = {
    "clientes": {
        "id_cliente": "bigint",
        "nome": "string",
        "cidade": "string",
        "uf": "string",
        "segmento": "string",
        "renda_mensal": "decimal(14,2)",
    },
    "contratos": {
        "id_contrato": "bigint",
        "id_cliente": "bigint",
        "produto": "string",
        "valor_contratado": "decimal(14,2)",
        "taxa_mensal": "decimal(8,4)",
        "parcelas": "int",
        "status": "string",
    },
}


@dataclass(frozen=True)
class Config:
    catalog: str = "workspace"
    schema: str = "migracao_dev"

    @property
    def landing_path(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/landing"

    def cdc_path(self, table: str) -> str:
        return f"{self.landing_path}/cdc/{table}"

    def snapshot_path(self, table: str) -> str:
        return f"{self.landing_path}/source_snapshot/{table}"

    def table(self, name: str) -> str:
        return f"{self.catalog}.{self.schema}.{name}"


def from_args(argv: list[str] | None = None) -> Config:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--schema", default="migracao_dev")
    args, _ = parser.parse_known_args(argv)
    return Config(catalog=args.catalog, schema=args.schema)
