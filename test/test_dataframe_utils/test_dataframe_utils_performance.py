import time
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