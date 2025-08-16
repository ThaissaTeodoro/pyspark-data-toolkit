import time
import pytest
from pyspark.sql import Row
from datetime_utils import (
    convert_timezone,
    safe_to_date,
    safe_to_timestamp,
)

@pytest.mark.slow
def test_safe_to_date_performance(spark):
    """Testa performance de safe_to_date com 100 mil registros."""
    data = [{"data": f"2023-08-{(i%28)+1:02d}"} for i in range(100000)]
    df = spark.createDataFrame(data)
    t0 = time.time()
    df2 = safe_to_date(df, "data", formats=["yyyy-MM-dd"])
    count = df2.count()
    t1 = time.time()
    assert count == 100000
    assert t1 - t0 < 10  # ajuste conforme hardware
    print(f"safe_to_date 100k linhas: {t1-t0:.2f}s")

@pytest.mark.slow
def test_safe_to_timestamp_performance(spark):
    """Testa performance de safe_to_timestamp com 100 mil registros."""
    data = [{"data": f"2023-08-01 12:{i%60:02d}:00"} for i in range(100000)]
    df = spark.createDataFrame(data)
    t0 = time.time()
    df2 = safe_to_timestamp(df, "data", formats=["yyyy-MM-dd HH:mm:ss"])
    count = df2.count()
    t1 = time.time()
    assert count == 100000
    assert t1 - t0 < 12
    print(f"safe_to_timestamp 100k linhas: {t1-t0:.2f}s")

@pytest.mark.slow
def test_convert_timezone_performance(spark):
    """Testa performance de convert_timezone com 100 mil registros."""
    data = [{"dt_str": f"2023-08-01 12:{i%60:02d}:00"} for i in range(100000)]
    df = spark.createDataFrame(data)
    t0 = time.time()
    df2 = convert_timezone(df, "dt_str", from_tz="UTC", to_tz="America/Sao_Paulo", new_column_name="dt_brt")
    count = df2.count()
    t1 = time.time()
    assert count == 100000
    assert t1 - t0 < 10
    print(f"convert_timezone 100k linhas: {t1-t0:.2f}s")
