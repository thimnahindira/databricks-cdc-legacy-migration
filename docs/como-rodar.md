# Como rodar no Databricks Free Edition

## 1. Preparar

1. Crie uma conta gratuita no Databricks Free Edition. O workspace já vem com o
   catálogo `workspace`.
2. Instale a CLI do Databricks e o `uv`:
   ```bash
   brew tap databricks/tap && brew install databricks   # ou winget no Windows
   curl -LsSf https://astral.sh/uv/install.sh | sh
   ```
3. Conecte a CLI: `databricks auth login --host https://<seu-workspace>.cloud.databricks.com`

## 2. Subir e rodar

```bash
git clone https://github.com/thimnahindira/databricks-cdc-legacy-migration
cd databricks-cdc-legacy-migration
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run migration_job -t dev
```

A primeira execução é a carga inicial (2.000 clientes e 3.000 contratos). Rode mais
2 ou 3 vezes para simular dias de operação com atualizações e exclusões.

## 3. Ver os resultados

- **Jobs & Pipelines > cdc-legacy-migration-dev**: o grafo do pipeline mostra cada
  tabela, quantas linhas passaram e quantas as expectations barraram.
- **Catalog > workspace > migracao_dev**: as tabelas `*_atual`, `*_historico`,
  `reconciliacao` e `reconciliacao_divergencias`.
- **Notebook de performance**: importe `notebooks/performance.py` no workspace (ou
  abra pela pasta do bundle) e rode as células. Anote os tempos.

## 4. Provocar uma divergência (ótimo para explicar em entrevista)

Apague uma linha do destino e rode só a reconciliação:

```sql
DELETE FROM workspace.migracao_dev.contratos_atual WHERE id_contrato = 10;
```

```bash
databricks bundle run migration_job -t dev --only reconcile
```

O job falha e `reconciliacao_divergencias` mostra a chave 10 como `faltando_no_destino`.
Rode o job completo de novo com um *full refresh* do pipeline para corrigir.

## Limpar

```bash
databricks bundle destroy -t dev
```

Depois apague o schema `migracao_dev` no Catalog.
