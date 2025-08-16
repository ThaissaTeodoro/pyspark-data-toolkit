import pytest
from pyspark.sql import Row
from dataframe_utils import (
    rename_columns_by_list,
    select_columns,
    add_columns_by_list,
    repartition_and_cache,
    explode_array_column,
    transform_all_nested_key_value_columns,
)

# ====================== Testes Unitários =====================

def test_rename_columns_by_list(df_rename_cols):
    mappings = [{"column_name": "a", "new_name": "colA"}, {"column_name": "b", "new_name": "colB"}]
    df2 = rename_columns_by_list(df_rename_cols, mappings)
    assert "colA" in df2.columns and "colB" in df2.columns
    assert "a" not in df2.columns

def test_select_columns(df_select_cols):
    df2 = select_columns(df_select_cols, ["col1", "col3", "nao_existe"])
    assert set(df2.columns) == {"col1", "col3"}

def test_add_columns_by_list(df_add_cols):
    df2 = add_columns_by_list(df_add_cols, ["a", "b", "c"], default_value=42)
    assert set(df2.columns) == {"a", "b", "c"}
    row = df2.first()
    assert row.b == 42 and row.c == 42

def test_repartition_and_cache(df_rename_cols):
    df2 = repartition_and_cache(df_rename_cols, 3)
    assert df2.rdd.getNumPartitions() == 3
    # Checa que foi persistido (StorageLevel.MEMORY_ONLY)
    assert df2.is_cached

def test_explode_array_column(df_explode_array):
    df2 = explode_array_column(df_explode_array, "vals")
    assert "vals" in df2.columns
    # 1, "a"; 1, "b"; 2, None; 3, None (explode_outer preserva None e arrays vazios)
    assert df2.count() == 4

def test_explode_array_column_drop(df_explode_array):
    df2 = explode_array_column(df_explode_array, "vals", drop_original=True)
    assert "vals" not in df2.columns

def test_transform_all_nested_key_value_columns(df_nested_key_value):
    df2 = transform_all_nested_key_value_columns(df_nested_key_value)
    assert "event_params_map" in df2.columns
    # Deve remover coluna original se drop_original=True
    assert "event_params" not in df2.columns

# ===================== Edge Cases =====================

def test_rename_columns_by_list_nome_vazio(df_rename_cols):
    # Ignora renomeação se new_name vazio ou None
    mappings = [{"column_name": "a", "new_name": ""}]
    df2 = rename_columns_by_list(df_rename_cols, mappings)
    assert "a" in df2.columns

def test_add_columns_by_list_none_default(df_add_cols):
    df2 = add_columns_by_list(df_add_cols, ["b"], default_value=None)
    assert df2.first().b is None

def test_select_columns_todas_ausentes(df_add_cols):
    df2 = select_columns(df_add_cols, ["x", "y"])
    assert df2.columns == []

def test_explode_array_column_nao_array(df_add_cols):
    # Não faz nada se a coluna não for array
    df2 = explode_array_column(df_add_cols, "a")
    assert df2.collect() == df_add_cols.collect()

def test_transform_all_nested_key_value_columns_sem_coluna(df_add_cols):
    # Não faz nada se não existir coluna compatível
    df2 = transform_all_nested_key_value_columns(df_add_cols)
    assert set(df2.columns) == set(df_add_cols.columns)

# ============= Integração: mini pipeline =============

def test_pipeline_utils_integration(df_rename_cols):
    # Renomeia, adiciona colunas, seleciona, reparte, cacheia
    mappings = [{"column_name": "a", "new_name": "A"}]
    df2 = rename_columns_by_list(df_rename_cols, mappings)
    df3 = add_columns_by_list(df2, ["B"], default_value=99)
    df4 = select_columns(df3, ["A", "B"])
    df5 = repartition_and_cache(df4, 2)
    assert set(df5.columns) == {"A", "B"}
    assert df5.count() == 1
    assert df5.is_cached

# ==================== Performance ====================

import time

@pytest.mark.slow
def test_repartition_and_cache_performance(spark):
    data = [Row(x=i) for i in range(100000)]
    df = spark.createDataFrame(data)
    t0 = time.time()
    df2 = repartition_and_cache(df, 8)
    count = df2.count()
    t1 = time.time()
    assert count == 100000
    assert t1 - t0 < 10  # Ajuste o tempo conforme hardware

@pytest.mark.slow
def test_explode_array_column_performance(spark):
    data = [Row(id=i, arr=[str(j) for j in range(10)]) for i in range(5000)]
    df = spark.createDataFrame(data)
    t0 = time.time()
    df2 = explode_array_column(df, "arr")
    count = df2.count()
    t1 = time.time()
    assert count == 50000
    assert t1 - t0 < 10

