from migration.config import BUSINESS_COLUMNS, TYPES
from migration.legacy import LegacySystem, apply_events
from migration.reconcile import compare, scd2_problems, summarize, typed

KEY = "id_contrato"
COLS = BUSINESS_COLUMNS["contratos"]


def _frames(spark):
    result = LegacySystem().run_until(1)
    source_rows = result.snapshot["contratos"]
    target_rows = list(
        apply_events(
            result.events["contratos"],
            KEY,
            {r[KEY]: r for r in LegacySystem().run_until(0).snapshot["contratos"]},
        ).values()
    )
    schema = ", ".join(f"{c} {t}" for c, t in TYPES["contratos"].items())

    def df(rows):
        return typed(
            spark.createDataFrame(
                [tuple(r[c] for c in TYPES["contratos"]) for r in rows],
                schema.replace("decimal(14,2)", "double").replace("decimal(8,4)", "double"),
            ),
            TYPES["contratos"],
        )

    return source_rows, target_rows, df


def test_matching_sides_are_ok(spark):
    source_rows, target_rows, df = _frames(spark)
    source, target = df(source_rows), df(target_rows)
    joined, divergences = compare(source, target, KEY, COLS)
    summary = summarize("contratos", source, target, joined)
    assert summary.ok, summary
    assert divergences.count() == 0


def test_detects_missing_extra_and_changed(spark):
    source_rows, target_rows, df = _frames(spark)
    target_rows = [dict(r) for r in target_rows]
    target_rows.pop(0)  # falta 1
    target_rows[0]["status"] = "status_errado"  # 1 valor diferente
    extra = dict(target_rows[1], id_contrato=999_999)  # sobra 1
    target_rows.append(extra)

    source, target = df(source_rows), df(target_rows)
    joined, _ = compare(source, target, KEY, COLS)
    summary = summarize("contratos", source, target, joined)
    assert (
        summary.faltando_no_destino,
        summary.sobrando_no_destino,
        summary.valores_diferentes,
    ) == (1, 1, 1)
    assert not summary.ok


def test_scd2_checks(spark):
    history = spark.createDataFrame(
        [(1, 1, None), (1, 0, 1), (2, 0, None), (2, 1, None), (3, 5, 2)],
        "id_contrato int, __START_AT int, __END_AT int",
    )
    current = spark.createDataFrame([(1,), (2,)], "id_contrato int")
    problems = scd2_problems(history, current, KEY)
    assert any("mais de uma versão vigente" in p for p in problems)
    assert any("terminam antes de começar" in p for p in problems)
