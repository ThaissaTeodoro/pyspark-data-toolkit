import pytest
import pandas as pd
from profiling_utils import *

# ============ UNITÁRIOS ============

def test_profile_nulls_basic(df_profile_base):
    result = profile_nulls(df_profile_base, threshold=0.4)
    cols = [r["column"] for r in result]
    assert "b" in cols or "d" in cols
    assert all(0 <= r["null_pct"] <= 1 for r in result)

def test_profile_dataframe_list(df_profile_base):
    res = profile_dataframe(df_profile_base, output_format="list")
    assert isinstance(res, list)
    assert all("column" in x and "data_type" in x for x in res)

def test_profile_dataframe_pandas(df_profile_base):
    res = profile_dataframe(df_profile_base, output_format="pandas")
    import pandas as pd
    assert isinstance(res, pd.DataFrame)
    assert "null_count" in res.columns

def test_profile_dataframe_spark(df_profile_base):
    res = profile_dataframe(df_profile_base, output_format="spark")
    assert hasattr(res, "schema")
    assert "distinct_count" in res.columns

def test_profile_schema_changes(df_profile_base, df_profile_changed):
    diff = profile_schema_changes(df_profile_base, df_profile_changed)
    assert "added" in diff and "removed" in diff and "type_changes" in diff
    assert "e" in diff["added"]

def test_profile_value_distribution(df_profile_base):
    result = profile_value_distribution(df_profile_base, ["c"])
    assert "c" in result
    assert isinstance(result["c"], list)
    assert result["c"][0]["count"] >= 1

def test_profile_numeric_stats(df_profile_base):
    stats = profile_numeric_stats(df_profile_base)
    assert "a" in stats and "b" in stats
    assert all("min" in s for s in stats.values())

def test_detect_outliers(df_profile_base):
    out = detect_outliers(df_profile_base, ["b"])
    assert "b" in out
    assert hasattr(out["b"], "schema")

def test_detect_skewed_columns(df_profile_base):
    skew = detect_skewed_columns(df_profile_base, threshold=0.7)
    assert isinstance(skew, list)
    assert "c" in skew

def test_profile_correlations(df_profile_base):
    corrs = profile_correlations(df_profile_base)
    assert isinstance(corrs, dict)

def test_profile_sample(df_profile_base):
    sample = profile_sample(df_profile_base, n=3)
    assert isinstance(sample, list)
    assert len(sample) == 3

def test_profile_memory_usage(df_profile_base):
    mem = profile_memory_usage(df_profile_base)
    assert isinstance(mem, dict)
    assert "a" in mem

def test_profile_cardinality(df_profile_base):
    card = profile_cardinality(df_profile_base)
    assert card["c"] >= 2

def test_profile_duplicates(df_profile_base):
    dups = profile_duplicates(df_profile_base)
    assert isinstance(dups, int)
    dups_k = profile_duplicates(df_profile_base, keys=["a", "c"])
    assert isinstance(dups_k, int)

# ============ EDGE CASES ============

def test_profile_nulls_all_none(spark):
    from pyspark.sql.types import StructType, StructField, StringType
    schema = StructType([StructField("a", StringType(), True), StructField("b", StringType(), True)])
    df = spark.createDataFrame([{"a": None, "b": None}, {"a": None, "b": None}], schema)
    out = profile_nulls(df, threshold=0.5)
    assert {"column": "a", "null_pct": 1.0} in out

def test_profile_numeric_stats_empty(spark):
    df = spark.createDataFrame([], "a int, b double")
    stats = profile_numeric_stats(df)
    assert "a" in stats and stats["a"]["min"] is None

def test_detect_outliers_no_outlier(df_no_outlier):
    out = detect_outliers(df_no_outlier, ["a"])
    assert out["a"].count() == 0

def test_profile_cardinality_empty(spark):
    df = spark.createDataFrame([], "a int, b double")
    card = profile_cardinality(df)
    assert card["a"] == 0

def test_profile_duplicates_all_unique(df_profile_base):
    dups = profile_duplicates(df_profile_base, keys=["a", "b", "c", "d"])
    print(dups)
    assert dups == 1  # pois (a=2, b=10.0, c="foo", d=None) aparece 2x

# ============ INTEGRAÇÃO ============

def test_profile_integration_full(df_profile_base, df_profile_changed):
    # Integra tudo: schema, nulls, stats, outliers, cardinalidade, dups
    diff = profile_schema_changes(df_profile_base, df_profile_changed)
    nulls = profile_nulls(df_profile_base, threshold=0.0)
    stats = profile_numeric_stats(df_profile_base)
    out = detect_outliers(df_profile_base, ["b"])
    card = profile_cardinality(df_profile_base)
    dups = profile_duplicates(df_profile_base)
    assert isinstance(diff, dict)
    assert isinstance(nulls, list)
    assert isinstance(stats, dict)
    assert isinstance(out, dict)
    assert isinstance(card, dict)
    assert isinstance(dups, int)

# ============ PERFORMANCE ============

import time

@pytest.mark.slow
def test_profile_dataframe_performance(spark):
    pdf = pd.DataFrame({
        "a": list(range(30000)),
        "b": [x % 5 for x in range(30000)],
        "c": [str(x % 100) for x in range(30000)],
    })
    df = spark.createDataFrame(pdf)
    t0 = time.time()
    stats = profile_dataframe(df, output_format="list")
    t1 = time.time()
    assert isinstance(stats, list)
    assert t1 - t0 < 12  # ajuste conforme máquina

