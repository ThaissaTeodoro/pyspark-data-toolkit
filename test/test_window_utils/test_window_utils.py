import pytest
from pyspark.sql import Row
from window_utils import get_latest_records, drop_duplicates_keep_latest


def test_get_latest_records_basico(df_window_base):
    out = get_latest_records(df_window_base, ["id"], ["date"])
    rows = {r["id"]: r for r in out.collect()}
    assert rows[1]["value"] == 200
    assert rows[2]["value"] == 350
    assert rows[3]["value"] == 500
    assert rows[4]["value"] == 600
    # Deve retornar apenas um registro por chave primária
    assert out.count() == 4

def test_get_latest_records_order_por_valor(df_window_base):
    out = get_latest_records(df_window_base, ["id"], ["value"])
    rows = {r["id"]: r for r in out.collect()}
    assert rows[1]["value"] == 200
    assert rows[2]["value"] == 350
    assert rows[3]["value"] == 500

def test_get_latest_records_multichave(spark):
    data = [
        Row(a=1, b="A", v=10, dt="2024-01-01"),
        Row(a=1, b="A", v=15, dt="2024-01-02"),
        Row(a=1, b="B", v=12, dt="2024-01-01"),
        Row(a=1, b="B", v=13, dt="2024-01-05"),
        Row(a=2, b="C", v=100, dt="2024-01-02"),
    ]
    df = spark.createDataFrame(data)
    out = get_latest_records(df, ["a", "b"], ["dt"])
    assert out.count() == 3
    rows = {(r.a, r.b): r.v for r in out.collect()}
    assert rows[(1, "A")] == 15
    assert rows[(1, "B")] == 13
    assert rows[(2, "C")] == 100

def test_drop_duplicates_keep_latest(df_window_base):
    out = drop_duplicates_keep_latest(df_window_base, ["id"], "date")
    rows = {r["id"]: r for r in out.collect()}
    assert rows[1]["value"] == 200
    assert rows[2]["value"] == 350

def test_drop_duplicates_keep_latest_edge_vazios(spark):
    df = spark.createDataFrame([], "id INT, valor INT, date STRING")
    out = drop_duplicates_keep_latest(df, ["id"], "date")
    assert out.count() == 0

def test_get_latest_records_coluna_inexistente(df_window_base):
    # Deve falhar caso coluna de ordenação não exista
    with pytest.raises(Exception):
        get_latest_records(df_window_base, ["id"], ["nao_existe"])

def test_get_latest_records_todas_linhas_iguais(spark):
    data = [Row(a=1, v=10)] * 10
    df = spark.createDataFrame(data)
    out = get_latest_records(df, ["a"], ["v"])
    assert out.count() == 1

def test_get_latest_records_integration(df_window_base):
    # Pipeline: filtra, pega latest, soma valores
    out = get_latest_records(df_window_base.filter("id < 3"), ["id"], ["date"])
    total = out.groupBy().sum("value").first()[0]
    assert total == 200 + 350
