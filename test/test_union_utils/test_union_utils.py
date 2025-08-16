import pytest
from pyspark.sql import Row
from union_utils import union_all_with_schema, union_all


def test_union_all_with_schema_basic(df_union1, df_union2):
    df = union_all_with_schema([df_union1, df_union2])
    assert set(df.columns) == {"a", "b", "c"}
    rows = df.orderBy("a").collect()
    assert rows[0].a == 1
    assert rows[1].a == 2
    assert rows[0].b == "foo"
    assert rows[1].c == "bar"

def test_union_all_with_schema_multiple(df_union1, df_union2, df_union3):
    df = union_all_with_schema([df_union1, df_union2, df_union3])
    # Todas as colunas de todos os DataFrames
    assert set(df.columns) == {"a", "b", "c"}
    assert df.count() == 3

def test_union_all_with_schema_empty():
    with pytest.raises(ValueError):
        union_all_with_schema([])

def test_union_all_with_schema_null_fill(df_union1, df_union3):
    df = union_all_with_schema([df_union1, df_union3])
    rows = df.collect()
    # Alguma linha terá coluna 'a' ou 'c' igual a None (preenchimento)
    assert any(row.c is None for row in rows) and any(row.a is None for row in rows)

def test_union_all_only_dataframes(df_union1, df_union2):
    df = union_all([df_union1, df_union2])
    assert df.count() == 2

def test_union_all_only_dict():
    items = [{"a": 1, "b": 2}, {"c": 3}]
    result = union_all(items)
    assert isinstance(result, list)
    assert {"a": 1, "b": 2} in result
    assert {"c": 3} in result

def test_union_all_list_of_lists_and_dicts():
    items = [{"a": 1}, [{"b": 2}, {"c": 3}]]
    result = union_all(items)
    assert len(result) == 3
    assert {"b": 2} in result and {"c": 3} in result

def test_union_all_mixed_types(df_union1):
    with pytest.raises(ValueError):
        union_all([df_union1, {"a": 2}])

def test_union_all_empty():
    with pytest.raises(ValueError):
        union_all([])

def test_union_all_with_schema_integration(df_union1, df_union2, df_union3):
    # Pipeline: cria, une todos, faz uma transformação
    df = union_all([df_union1, df_union2, df_union3])
    assert set(df.columns) == {"a", "b", "c"}
    # Checa se pode filtrar uma coluna ausente em algum DF
    assert df.filter(df.c.isNotNull()).count() == 2

# Performance (exemplo básico, não estressa, requer pytest-benchmark)
def test_union_all_with_schema_performance(benchmark, df_union1, df_union2, df_union3):
    dfs = [df_union1, df_union2, df_union3]
    benchmark(lambda: union_all_with_schema(dfs))

