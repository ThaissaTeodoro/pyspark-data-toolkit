import pytest
from diff_utils import (
    diff_dataframes,
    diff_schemas,
    summarize_diff,
    tag_row_changes
)

# ================== UNITÁRIOS ==================

def test_diff_dataframes_inserts_and_deletes(df_diff_base, df_diff_modificado):
    diff = diff_dataframes(df_diff_base, df_diff_modificado, keys=["id"])
    types = [r._change for r in diff.collect()]
    assert "inserted" in types
    assert "deleted" in types
    assert set(types) == {"deleted", "inserted"}

def test_diff_schemas_basic(df_diff_base, df_diff_modificado, spark):
    # Modifica schema
    df_alt = df_diff_modificado.drop("grupo").withColumn("novo", df_diff_modificado.val)
    schema_diff = diff_schemas(df_diff_base, df_alt)
    assert "grupo" in schema_diff["only_in_df1"]
    assert "novo" in schema_diff["only_in_df2"]

def test_diff_schemas_type_mismatch(spark):
    df1 = spark.createDataFrame([{"id": 1, "v": 1}])
    df2 = spark.createDataFrame([{"id": 1, "v": "1"}])
    schema_diff = diff_schemas(df1, df2)
    assert "v" in schema_diff["type_mismatches"]

def test_summarize_diff(df_diff_base, df_diff_modificado):
    summary = summarize_diff(df_diff_base, df_diff_modificado, keys=["id"])
    assert summary["inserted"] == 1
    assert summary["deleted"] == 1
    assert summary["updated"] == 1

def test_tag_row_changes_default(df_diff_base, df_diff_modificado):
    tagged = tag_row_changes(df_diff_base, df_diff_modificado, keys=["id"])
    tipos = set(r.change_type for r in tagged.collect())
    assert "inserted" in tipos
    assert "updated" in tipos or "deleted" in tipos or "unchanged" in tipos

# =============== EDGE CASES ===============

def test_diff_dataframes_empty(spark, df_diff_base):
    empty = spark.createDataFrame([], df_diff_base.schema)
    diff = diff_dataframes(df_diff_base, empty, keys=["id"])
    assert all(r._change == "deleted" for r in diff.collect())

def test_diff_schemas_equal(df_diff_base):
    diff = diff_schemas(df_diff_base, df_diff_base)
    assert all(len(v) == 0 for v in diff.values())

def test_summarize_diff_all_unchanged(df_diff_base):
    summary = summarize_diff(df_diff_base, df_diff_base, keys=["id"])
    assert summary == {"inserted": 0, "deleted": 0, "updated": 0}

def test_tag_row_changes_all_unchanged(df_diff_base):
    tagged = tag_row_changes(df_diff_base, df_diff_base, keys=["id"])
    assert set(r.change_type for r in tagged.collect()) == {"unchanged"}

def test_tag_row_changes_custom_hash_cols(df_diff_base, df_diff_modificado):
    tagged = tag_row_changes(df_diff_base, df_diff_modificado, keys=["id"], hash_cols=["val"])
    tipos = set(r.change_type for r in tagged.collect())
    assert "updated" in tipos or "inserted" in tipos

# =============== INTEGRAÇÃO ===============

def test_diff_integration_full_workflow(df_diff_base, df_diff_modificado):
    schema_diff = diff_schemas(df_diff_base, df_diff_modificado)
    row_diff = diff_dataframes(df_diff_base, df_diff_modificado, keys=["id"])
    summary = summarize_diff(df_diff_base, df_diff_modificado, keys=["id"])
    tagged = tag_row_changes(df_diff_base, df_diff_modificado, keys=["id"])
    # Checa consistência do workflow
    assert isinstance(schema_diff, dict)
    assert "_change" in row_diff.columns
    assert all(k in summary for k in ["inserted", "deleted", "updated"])
    assert "change_type" in tagged.columns

# =============== PERFORMANCE ===============

import time

@pytest.mark.slow
def test_tag_row_changes_performance(spark):
    """Performance: compara 50 mil linhas"""
    base = [{"id": i, "val": str(i), "grupo": str(i%10)} for i in range(50000)]
    mod = [{"id": i, "val": str(i) if i % 2 == 0 else str(i+1), "grupo": str(i%10)} for i in range(50000)]
    df1 = spark.createDataFrame(base)
    df2 = spark.createDataFrame(mod)
    t0 = time.time()
    tagged = tag_row_changes(df1, df2, keys=["id"])
    count = tagged.count()
    t1 = time.time()
    assert count == 50000
    assert t1 - t0 < 18  # ajuste conforme hardware
