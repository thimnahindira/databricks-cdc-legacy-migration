"""Simulador de um sistema legado de crédito (on-premise) e do seu log de mudanças (CDC).

O "banco legado" é um dicionário em memória com duas tabelas, `clientes` e `contratos`.
A cada lote (um dia de operação) acontecem inserções, atualizações e exclusões, e cada
mudança vira um evento de CDC, como o que uma ferramenta tipo Debezium ou o log de
transações do banco entregaria:

    {"operation": "UPDATE", "sequence_num": 10234, "commit_ts": "...", <colunas>}

Para o pipeline ter problemas reais para tratar:

* parte dos eventos chega **fora de ordem** dentro do arquivo (o `sequence_num` é que
  diz a ordem certa);
* uma pequena fração de eventos vem **corrompida** (chave nula ou operação desconhecida)
  e não deve ser aplicada;
* depois de cada lote o simulador grava uma **foto completa do legado**, que a
  reconciliação usa como "verdade" para comparar com o destino.

Tudo é determinístico: o mesmo seed e o mesmo lote geram sempre os mesmos eventos.
"""

from __future__ import annotations

import json
import os
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from migration.config import BUSINESS_COLUMNS, KEYS, TABLES

START = datetime(2026, 3, 1, 8, 0, 0)
TS_FORMAT = "%Y-%m-%d %H:%M:%S"

FIRST_NAMES = [
    "Ana",
    "Bruno",
    "Carla",
    "Diego",
    "Elisa",
    "Fábio",
    "Gabriela",
    "Hugo",
    "Isabela",
    "João",
    "Karina",
    "Lucas",
    "Mariana",
    "Nuno",
    "Olívia",
    "Paulo",
    "Renata",
    "Sérgio",
    "Tatiane",
    "Vitor",
]
LAST_NAMES = [
    "Silva",
    "Souza",
    "Oliveira",
    "Santos",
    "Lima",
    "Pereira",
    "Costa",
    "Rodrigues",
    "Almeida",
    "Nascimento",
    "Carvalho",
    "Ribeiro",
]
CITIES = [
    ("São Paulo", "SP"),
    ("Campinas", "SP"),
    ("Rio de Janeiro", "RJ"),
    ("Belo Horizonte", "MG"),
    ("Curitiba", "PR"),
    ("Porto Alegre", "RS"),
    ("Salvador", "BA"),
    ("Recife", "PE"),
    ("Fortaleza", "CE"),
    ("Brasília", "DF"),
]
SEGMENTS = ["varejo", "alta_renda", "pequena_empresa"]
PRODUCTS = {
    "consignado": (0.015, 0.025),
    "pessoal": (0.03, 0.07),
    "veiculo": (0.012, 0.022),
    "capital_de_giro": (0.018, 0.04),
}

INITIAL_CLIENTES = 2000
INITIAL_CONTRATOS = 3000


@dataclass
class Event:
    table: str
    row: dict

    def to_json(self) -> str:
        return json.dumps(self.row, ensure_ascii=False)


@dataclass
class BatchResult:
    number: int
    events: dict[str, list[dict]] = field(default_factory=dict)
    snapshot: dict[str, list[dict]] = field(default_factory=dict)

    def counts(self) -> dict[str, dict[str, int]]:
        out = {}
        for table, rows in self.events.items():
            ops: dict[str, int] = {}
            for row in rows:
                ops[str(row["operation"])] = ops.get(str(row["operation"]), 0) + 1
            out[table] = ops
        return out


class LegacySystem:
    def __init__(self, seed: int = 7, corrupt_rate: float = 0.005, shuffle_rate: float = 0.05):
        self.seed = seed
        self.corrupt_rate = corrupt_rate
        self.shuffle_rate = shuffle_rate
        self.state: dict[str, dict[int, dict]] = {t: {} for t in TABLES}
        self.next_id = {t: 1 for t in TABLES}
        self.sequence = 0
        self.batches_run = 0

    # ------------------------------------------------------------ geração
    def _new_cliente(self, rng: random.Random) -> dict:
        city, uf = rng.choice(CITIES)
        cid = self.next_id["clientes"]
        self.next_id["clientes"] += 1
        return {
            "id_cliente": cid,
            "nome": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
            "cidade": city,
            "uf": uf,
            "segmento": rng.choices(SEGMENTS, [75, 10, 15])[0],
            "renda_mensal": round(rng.lognormvariate(8.3, 0.6), 2),
        }

    def _new_contrato(self, rng: random.Random) -> dict:
        product = rng.choice(list(PRODUCTS))
        low, high = PRODUCTS[product]
        cid = self.next_id["contratos"]
        self.next_id["contratos"] += 1
        return {
            "id_contrato": cid,
            "id_cliente": rng.choice(list(self.state["clientes"])),
            "produto": product,
            "valor_contratado": round(rng.uniform(1000, 80000), 2),
            "taxa_mensal": round(rng.uniform(low, high), 4),
            "parcelas": rng.choice([12, 24, 36, 48, 60]),
            "status": "ativo",
        }

    @staticmethod
    def _update_cliente(rng: random.Random, row: dict) -> dict:
        new = dict(row)
        change = rng.choice(["endereco", "segmento", "renda"])
        if change == "endereco":
            new["cidade"], new["uf"] = rng.choice(CITIES)
        elif change == "segmento":
            new["segmento"] = rng.choice(SEGMENTS)
        else:
            new["renda_mensal"] = round(row["renda_mensal"] * rng.uniform(0.8, 1.3), 2)
        return new

    @staticmethod
    def _update_contrato(rng: random.Random, row: dict) -> dict:
        new = dict(row)
        transitions = {
            "ativo": ["em_atraso", "quitado", "renegociado"],
            "em_atraso": ["ativo", "renegociado", "inadimplente"],
            "renegociado": ["ativo", "quitado"],
            "quitado": ["quitado"],
            "inadimplente": ["renegociado"],
        }
        new["status"] = rng.choice(transitions[row["status"]])
        if new["status"] == "renegociado":
            new["taxa_mensal"] = round(row["taxa_mensal"] * 0.9, 4)
            new["parcelas"] = row["parcelas"] + 12
        return new

    def _emit(self, table: str, op: str, row: dict, ts: datetime) -> dict:
        self.sequence += 1
        event = {
            "operation": op,
            "sequence_num": self.sequence,
            "commit_ts": ts.strftime(TS_FORMAT),
        }
        if op == "DELETE":
            key = KEYS[table]
            event.update({c: (row[c] if c == key else None) for c in BUSINESS_COLUMNS[table]})
        else:
            event.update({c: row[c] for c in BUSINESS_COLUMNS[table]})
        return event

    def _run_one(self) -> BatchResult:
        n = self.batches_run
        rng = random.Random(f"{self.seed}-batch-{n}")
        day = START + timedelta(days=n)
        events: dict[str, list[dict]] = {t: [] for t in TABLES}
        clock = [day]

        def tick() -> datetime:
            clock[0] += timedelta(seconds=rng.randint(1, 20))
            return clock[0]

        def insert(table: str, row: dict) -> None:
            self.state[table][row[KEYS[table]]] = row
            events[table].append(self._emit(table, "INSERT", row, tick()))

        def update(table: str, key: int, row: dict) -> None:
            self.state[table][key] = row
            events[table].append(self._emit(table, "UPDATE", row, tick()))

        def delete(table: str, key: int) -> None:
            row = self.state[table].pop(key)
            events[table].append(self._emit(table, "DELETE", row, tick()))

        if n == 0:
            for _ in range(INITIAL_CLIENTES):
                insert("clientes", self._new_cliente(rng))
            for _ in range(INITIAL_CONTRATOS):
                insert("contratos", self._new_contrato(rng))
        else:
            for _ in range(60):
                insert("clientes", self._new_cliente(rng))
            for _ in range(150):
                insert("contratos", self._new_contrato(rng))
            for key in rng.sample(sorted(self.state["clientes"]), 80):
                update("clientes", key, self._update_cliente(rng, self.state["clientes"][key]))
            for key in rng.sample(sorted(self.state["contratos"]), 300):
                update("contratos", key, self._update_contrato(rng, self.state["contratos"][key]))
            # Algumas chaves mudam duas vezes no mesmo dia: só a última versão vale.
            for key in rng.sample(sorted(self.state["contratos"]), 40):
                update("contratos", key, self._update_contrato(rng, self.state["contratos"][key]))
            # Contratos quitados há tempo são expurgados do legado.
            quitados = sorted(
                k for k, r in self.state["contratos"].items() if r["status"] == "quitado"
            )
            for key in rng.sample(quitados, min(20, len(quitados))):
                delete("contratos", key)
            for key in rng.sample(sorted(self.state["clientes"]), 5):
                delete("clientes", key)

        self._corrupt_and_shuffle(rng, events, clock[0])
        snapshot = {t: [dict(r) for _, r in sorted(self.state[t].items())] for t in TABLES}
        self.batches_run += 1
        return BatchResult(number=n, events=events, snapshot=snapshot)

    def _corrupt_and_shuffle(
        self, rng: random.Random, events: dict[str, list[dict]], ts: datetime
    ) -> None:
        for table, rows in events.items():
            # Eventos corrompidos são extras: não mudam o estado do legado.
            for _ in range(max(1, int(len(rows) * self.corrupt_rate))):
                bad = dict(rng.choice(rows))
                self.sequence += 1
                bad["sequence_num"] = self.sequence
                if rng.random() < 0.5:
                    bad[KEYS[table]] = None
                else:
                    bad["operation"] = "MERGE"
                rows.append(bad)
            # Embaralha um trecho do arquivo: a ordem física deixa de ser a ordem lógica.
            k = int(len(rows) * self.shuffle_rate)
            if k > 1:
                idx = rng.sample(range(len(rows)), k)
                moved = [rows[i] for i in idx]
                rng.shuffle(moved)
                for i, row in zip(idx, moved, strict=True):
                    rows[i] = row

    # ------------------------------------------------------------ API pública
    def run_until(self, batch: int) -> BatchResult:
        """Reexecuta o legado do lote 0 até `batch` e devolve o resultado desse lote."""
        if batch < self.batches_run:
            raise ValueError("crie um novo LegacySystem para voltar no tempo")
        result = None
        while self.batches_run <= batch:
            result = self._run_one()
        assert result is not None
        return result


def write_batch(result: BatchResult, landing_path: str) -> None:
    for table, rows in result.events.items():
        folder = os.path.join(landing_path, "cdc", table)
        os.makedirs(folder, exist_ok=True)
        with open(
            os.path.join(folder, f"batch_{result.number:04d}.json"), "w", encoding="utf-8"
        ) as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    for table, rows in result.snapshot.items():
        folder = os.path.join(landing_path, "source_snapshot", table)
        os.makedirs(folder, exist_ok=True)
        # A foto é substituída a cada lote: representa o legado "agora".
        with open(os.path.join(folder, "snapshot.json"), "w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        with open(os.path.join(folder, "_batch.txt"), "w", encoding="utf-8") as fh:
            fh.write(str(result.number))


def next_batch_number(landing_path: str) -> int:
    folder = os.path.join(landing_path, "cdc", "contratos")
    if not os.path.isdir(folder):
        return 0
    numbers = [int(n[6:10]) for n in os.listdir(folder) if n.startswith("batch_")]
    return max(numbers) + 1 if numbers else 0


def apply_events(events: list[dict], key: str, current: dict | None = None) -> dict:
    """Implementação de referência de CDC tipo 1 em Python puro (usada nos testes).

    Ordena pelo `sequence_num`, ignora eventos inválidos e aplica INSERT/UPDATE/DELETE.
    É exatamente o que esperamos que o AUTO CDC faça no Databricks.
    """
    state = dict(current or {})
    valid = [
        e
        for e in events
        if e.get(key) is not None and e.get("operation") in ("INSERT", "UPDATE", "DELETE")
    ]
    for event in sorted(valid, key=lambda e: e["sequence_num"]):
        if event["operation"] == "DELETE":
            state.pop(event[key], None)
        else:
            state[event[key]] = {
                c: v
                for c, v in event.items()
                if c not in ("operation", "sequence_num", "commit_ts")
            }
    return state
