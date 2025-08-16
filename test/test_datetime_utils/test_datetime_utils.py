import pytest
from datetime_utils import (
    convert_timezone,
    format_timestamp,
    safe_to_date,
    safe_to_timestamp,
    validate_date_native,
)

# ================== Testes Unitários ==================

def test_convert_timezone_basic(df_timestamps):
    df2 = convert_timezone(df_timestamps, "dt_str", from_tz="UTC", to_tz="America/Sao_Paulo", new_column_name="dt_brt")
    assert "dt_brt" in df2.columns
    # A conversão UTC para São Paulo reduz o horário em 3 horas (ou 2, conforme DST)
    val = df2.select("dt_brt").first()[0]
    assert ":00:00" in str(val)

def test_format_timestamp(df_timestamps):
    df2 = format_timestamp(df_timestamps, "dt_str", format_pattern="dd/MM/yyyy HH:mm", new_column_name="dt_fmt")
    assert "dt_fmt" in df2.columns
    row = df2.filter(df2.dt_fmt.isNotNull()).first()
    assert row.dt_fmt.count("/") == 2 or row.dt_fmt.count("-") == 2

def test_safe_to_date_varios_formatos(df_strings_data):
    df2 = safe_to_date(df_strings_data, "data", formats=["yyyy-MM-dd", "dd/MM/yyyy", "dd-MM-yyyy"])
    vals = [r.data for r in df2.orderBy("data").collect() if r.data is not None]
    assert "2023-08-01" in [str(v) for v in vals]
    assert "2023-07-15" in [str(v) for v in vals]

def test_safe_to_date_default(df_strings_data):
    df2 = safe_to_date(df_strings_data, "data", formats=["yyyy-MM-dd"], default="2022-01-01")
    assert any(str(r.data) == "2022-01-01" for r in df2.collect())

def test_safe_to_timestamp_varios_formatos(df_timestamps):
    df2 = safe_to_timestamp(df_timestamps, "dt_eur", formats=["dd/MM/yyyy HH:mm", "yyyy-MM-dd HH:mm:ss"])
    assert "dt_eur" in df2.columns
    assert df2.filter(df2.dt_eur.isNotNull()).count() > 0

def test_safe_to_timestamp_default(df_timestamps):
    df2 = safe_to_timestamp(df_timestamps, "dt_eur", formats=["xxxx"], default="2022-01-01 00:00:00")
    assert any(str(r.dt_eur).startswith("2022-01-01") for r in df2.collect())

def test_validate_date_native(df_strings_data):
    df2 = validate_date_native(df_strings_data, "data", format_pattern="yyyy-MM-dd", default="9999-01-01")
    for r in df2.collect():
        if r.data is not None and "-" not in r.data:
            assert r.data == "9999-01-01"

# ================== Edge Cases ==================

def test_coluna_inexistente_erro(df_timestamps):
    with pytest.raises(ValueError):
        convert_timezone(df_timestamps, "col_inexistente")

def test_safe_to_date_col_inexistente(df_timestamps):
    with pytest.raises(ValueError):
        safe_to_date(df_timestamps, "nope", ["yyyy-MM-dd"])

def test_format_timestamp_col_inexistente(df_timestamps):
    with pytest.raises(ValueError):
        format_timestamp(df_timestamps, "semcol")

def test_validate_date_native_col_inexistente(df_timestamps):
    with pytest.raises(ValueError):
        validate_date_native(df_timestamps, "semcol")

# ============== Integração ==============

def test_workflow_datetime_integration(df_strings_data):
    # Pipeline: valida, transforma, formata e converte fuso
    df2 = validate_date_native(df_strings_data, "data", format_pattern="dd/MM/yyyy", default="2000-01-01", new_column_name="data_val")
    df3 = safe_to_date(df2, "data_val", formats=["yyyy-MM-dd", "dd/MM/yyyy"], new_column_name="data_date")
    df4 = safe_to_timestamp(df3, "data_val", formats=["yyyy-MM-dd HH:mm:ss", "dd/MM/yyyy"])
    df5 = format_timestamp(df4, "data_val", format_pattern="yyyy-MM-dd", new_column_name="data_fmt")
    assert "data_fmt" in df5.columns

# ============== Performance ==============

import time

@pytest.mark.slow
def test_safe_to_date_performance(spark):
    # 100 mil datas (só formato yyyy-MM-dd)
    data = [{"data": f"2023-08-{(i%28)+1:02d}"} for i in range(100000)]
    df = spark.createDataFrame(data)
    t0 = time.time()
    df2 = safe_to_date(df, "data", formats=["yyyy-MM-dd"])
    count = df2.count()
    t1 = time.time()
    assert count == 100000
    assert t1 - t0 < 10  # ajuste conforme seu ambiente

@pytest.mark.slow
def test_safe_to_timestamp_performance(spark):
    data = [{"data": f"2023-08-01 12:{i%60:02d}:00"} for i in range(100000)]
    df = spark.createDataFrame(data)
    t0 = time.time()
    df2 = safe_to_timestamp(df, "data", formats=["yyyy-MM-dd HH:mm:ss"])
    count = df2.count()
    t1 = time.time()
    assert count == 100000
    assert t1 - t0 < 12
