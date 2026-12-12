import json

from migration.config import KEYS, TABLES
from migration.legacy import LegacySystem, apply_events, next_batch_number, write_batch


def test_deterministic():
    a = LegacySystem(seed=1).run_until(2)
    b = LegacySystem(seed=1).run_until(2)
    assert a.events == b.events and a.snapshot == b.snapshot


def test_replaying_events_rebuilds_the_source():
    """Aplicar todo o log de CDC, na ordem do sequence_num, tem que dar a foto do legado."""
    legacy = LegacySystem()
    state = {t: {} for t in TABLES}
    for day in range(4):
        result = legacy.run_until(day)
        for table in TABLES:
            state[table] = apply_events(result.events[table], KEYS[table], state[table])
    for table in TABLES:
        expected = {row[KEYS[table]]: row for row in result.snapshot[table]}
        assert state[table] == expected, table


def test_file_order_is_not_sequence_order():
    events = LegacySystem().run_until(1).events["contratos"]
    sequences = [e["sequence_num"] for e in events]
    assert sequences != sorted(sequences)


def test_has_all_operations_and_corrupt_events():
    events = LegacySystem().run_until(1).events["contratos"]
    ops = {e["operation"] for e in events}
    assert {"INSERT", "UPDATE", "DELETE"} <= ops
    assert "MERGE" in ops or any(e["id_contrato"] is None for e in events)


def test_some_keys_change_twice_in_a_day():
    events = LegacySystem().run_until(1).events["contratos"]
    updates = [e["id_contrato"] for e in events if e["operation"] == "UPDATE"]
    assert len(updates) > len(set(updates))


def test_write_batch(tmp_path):
    legacy = LegacySystem()
    write_batch(legacy.run_until(0), str(tmp_path))
    write_batch(legacy.run_until(1), str(tmp_path))
    assert next_batch_number(str(tmp_path)) == 2
    snap = tmp_path / "source_snapshot" / "clientes" / "snapshot.json"
    first = json.loads(snap.read_text(encoding="utf-8").splitlines()[0])
    assert set(first) >= {"id_cliente", "nome", "uf"}
