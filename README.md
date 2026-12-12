# Migração de sistema legado para o Databricks com CDC

> **Projeto de estudos.** Já liderei uma migração de dados on-premise para a AWS. Aqui eu
> estudo como o mesmo problema se resolve no Databricks: captura de mudanças (CDC),
> histórico de versões e, principalmente, como **provar** que origem e destino batem.
> O sistema legado e os dados são simulados.

Um "banco legado" de crédito (clientes e contratos) gera todo dia um log de mudanças:
inserções, atualizações e exclusões. Um **pipeline declarativo** (Lakeflow Declarative
Pipelines) aplica esse log no lakehouse com **AUTO CDC**, mantendo uma foto atual e o
histórico completo. No fim, um job de **reconciliação** compara linha a linha o legado
com o destino e falha se algo não bater.

## Arquitetura

```mermaid
flowchart LR
    L[(Legado simulado<br/>clientes, contratos)] -->|log de CDC<br/>JSON por dia| V[(Volume landing/cdc)]
    L -->|foto completa| SNAP[(landing/source_snapshot)]
    subgraph Pipeline declarativo
      V -->|Auto Loader| R[*_cdc_raw]
      R -->|tipagem +<br/>expectations| C[*_cdc_clean]
      C -->|AUTO CDC SCD 1| A[*_atual]
      C -->|AUTO CDC SCD 2| H[*_historico]
      A --> MV[carteira_por_produto]
    end
    SNAP --> REC{Reconciliação<br/>contagem + checksum}
    A --> REC
    H --> REC
    REC --> RT[(reconciliacao<br/>reconciliacao_divergencias)]
```

Orquestração: um job com 3 tarefas, `generate → apply_cdc (pipeline) → reconcile`,
tudo definido como código num **Databricks Asset Bundle**.

## O que o projeto mostra

| Tema | Onde está |
|---|---|
| Simulação de log de CDC com eventos fora de ordem e corrompidos | [`src/migration/legacy.py`](src/migration/legacy.py) |
| Pipeline declarativo com Auto Loader e expectations | [`src/pipeline/cdc_pipeline.py`](src/pipeline/cdc_pipeline.py) |
| AUTO CDC tipo 1 (foto atual) e tipo 2 (histórico) | [`src/pipeline/cdc_pipeline.py`](src/pipeline/cdc_pipeline.py) |
| Reconciliação origem x destino por contagem e checksum | [`src/migration/reconcile.py`](src/migration/reconcile.py), [`src/jobs/03_reconcile.py`](src/jobs/03_reconcile.py) |
| Checagens de consistência do histórico (SCD 2) | [`src/migration/reconcile.py`](src/migration/reconcile.py) |
| Estudo de performance: OPTIMIZE e liquid clustering | [`notebooks/performance.py`](notebooks/performance.py) |
| Pipeline e job como código (dev e prod) | [`databricks.yml`](databricks.yml), [`resources/`](resources) |
| Testes com Spark local e CI | [`tests/`](tests), [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |

## Por que CDC e não "copiar as tabelas de novo"

Numa migração real, o legado continua funcionando enquanto o destino é construído.
Copiar tudo todo dia é caro e não mostra o que mudou. Com CDC, só as mudanças trafegam,
e o histórico (SCD 2) responde perguntas como "qual era a taxa deste contrato antes da
renegociação?", que o legado sozinho muitas vezes não responde.

## Os problemas que o pipeline precisa resolver

O simulador cria, de propósito, situações que aparecem em migrações de verdade:

| Situação | Como é tratada |
|---|---|
| Eventos chegam **fora de ordem** no arquivo | `sequence_by` no AUTO CDC aplica na ordem lógica |
| A mesma chave muda **duas vezes no dia** | Só a versão com maior sequência fica na foto atual; o histórico guarda as duas |
| Registros **excluídos** no legado | `apply_as_deletes` remove da foto atual e fecha a versão no histórico |
| Eventos **corrompidos** (chave nula, operação desconhecida) | `expect_all_or_drop` barra e as métricas do pipeline mostram quantos |

## Reconciliação

Depois de cada execução, o job compara a foto do legado com `*_atual`:

- contagem de linhas dos dois lados;
- chaves **faltando** ou **sobrando** no destino;
- chaves com **valores diferentes**, via SHA-256 das colunas de negócio;
- no histórico: uma única versão vigente por chave, e vigentes igual à foto atual.

O resumo vai para a tabela `reconciliacao` e cada divergência para
`reconciliacao_divergencias`. Se qualquer coisa não bater, o job falha. A validação
deixa de ser "achismo".

## Como rodar

**Testes locais** (Python 3.12 e Java 17):

```bash
pip install -e ".[dev]"
pytest -q
```

Um dos testes reaplica todo o log de CDC em Python puro e confere que o resultado é
igual à foto do legado. É a prova de que o simulador é consistente.

**No Databricks** (passo a passo completo em [`docs/como-rodar.md`](docs/como-rodar.md)):

```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
databricks bundle deploy -t dev
databricks bundle run migration_job -t dev     # rode 3 ou 4 vezes: cada uma é um dia
```

## Consultas para explorar

```sql
-- Histórico de um contrato: cada versão com início e fim de vigência
SELECT id_contrato, status, taxa_mensal, parcelas, __START_AT, __END_AT
FROM workspace.migracao_dev.contratos_historico
WHERE id_contrato = 42 ORDER BY __START_AT;

-- Resultado das reconciliações
SELECT * FROM workspace.migracao_dev.reconciliacao ORDER BY verificado_em DESC;

-- Quantos eventos as expectations barraram (log de eventos do pipeline)
SELECT * FROM event_log(TABLE(workspace.migracao_dev.contratos_cdc_clean))
WHERE event_type = 'flow_progress' ORDER BY timestamp DESC;
```

## Estrutura

```
src/migration/       simulador do legado, configuração e reconciliação (testáveis localmente)
src/pipeline/        pipeline declarativo (roda no Databricks)
src/jobs/            tarefas Python do job
notebooks/           estudo de performance
resources/           pipeline e job (Asset Bundle)
docs/                passo a passo e decisões
tests/               testes com Spark local
```

## Decisões e próximos passos

Trade-offs em [`docs/decisoes.md`](docs/decisoes.md). Próximos estudos:

- [ ] Reconciliação por amostragem para tabelas muito grandes
- [ ] Alertas do pipeline quando a taxa de eventos barrados passar de um limite
- [ ] Ler o CDC de um Postgres real com Lakeflow Connect

## Diário de estudo

<!-- Anote aqui: quanto tempo cada execução levou, o que quebrou, os números do
     notebook de performance. Isso vira ótima conversa em entrevista. -->
