# Decisões de arquitetura

## Pipeline declarativo em vez de MERGE escrito à mão
Aplicar CDC "na mão" exige ordenar eventos, tratar chave repetida no mesmo lote,
exclusões e fechamento de versões. O AUTO CDC faz isso a partir de três parâmetros
(`keys`, `sequence_by`, `apply_as_deletes`). Menos código próprio é menos lugar para erro.

## `sequence_num` e não `commit_ts` como ordem
Dois eventos podem ter o mesmo segundo de commit. A sequência do log é única e
crescente, então é a única ordem confiável.

## Foto atual e histórico lado a lado
A foto atual (SCD 1) é o que o negócio consulta no dia a dia e o que é comparado com o
legado. O histórico (SCD 2) responde auditoria e "como era antes". Os dois saem do
mesmo fluxo de eventos limpos, então nunca discordam.

## Eventos inválidos são descartados, mas contados
`expect_all_or_drop` tira o evento do fluxo e registra no log do pipeline. Para uma
migração real eu também gravaria esses eventos numa tabela de quarentena para análise.

## Reconciliação por checksum
Comparar coluna a coluna é caro e verboso. Um SHA-256 das colunas de negócio por linha
resolve com um único join e aponta exatamente quais chaves divergem.

## O legado é simulado em Python puro
Assim o mesmo código roda nos testes locais e no Databricks, e um teste prova que
reaplicar o log reconstrói o legado. Sem isso, uma divergência poderia ser bug do
simulador e não do pipeline.
