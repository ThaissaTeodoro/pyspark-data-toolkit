import pytest
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, BooleanType, StringType, DateType, TimestampType

from schema_utils import (
    apply_schema,
    cast_columns_types_by_schema,
    validate_dataframe_schema,
)
# ============ UNITÁRIOS ============

def test_apply_schema_basic(df_schema_base, schema_tudo):
    df2 = apply_schema(df_schema_base, schema_tudo)
    assert df2.schema["a"].dataType == IntegerType()
    assert df2.schema["b"].dataType == BooleanType()
    assert df2.schema["c"].dataType == DoubleType()
    assert df2.schema["d"].dataType == DateType()
    assert df2.schema["e"].dataType == StringType()

def test_cast_columns_types_by_schema_types(df_schema_base, schema_tudo):
    df2 = cast_columns_types_by_schema(df_schema_base, schema_tudo["columns"])
    assert df2.schema["a"].dataType == IntegerType()
    assert df2.schema["b"].dataType == BooleanType()
    assert df2.schema["c"].dataType == DoubleType()
    assert df2.schema["d"].dataType == DateType()

def test_cast_columns_types_by_schema_empty_to_null(df_schema_base, schema_tudo):
    # Coluna 'f' tem "", deve virar None
    df2 = cast_columns_types_by_schema(df_schema_base, schema_tudo["columns"], empty_to_null=True)
    rows = df2.collect()
    assert rows[0].f is None
    assert rows[1].f is None or rows[1].f == ""  # None já na origem
    assert rows[2].f == "x"

def test_cast_columns_types_by_schema_truncate_string(df_schema_base, schema_tudo):
    # Trunca string na coluna 'e'
    df3 = cast_columns_types_by_schema(df_schema_base, schema_tudo["columns"], truncate_strings=True, max_string_length=2)
    assert all(len(row.e) <= 2 for row in df3.collect())

def test_cast_columns_types_by_schema_missing_column(df_schema_base):
    # Coluna "z" não existe, default_value usado
    schema = [{"column_name": "z", "data_type": "integer"}]
    df2 = cast_columns_types_by_schema(df_schema_base, schema, default_value=999)
    assert all(row.z == 999 for row in df2.collect())

def test_cast_columns_types_by_schema_strict_mode(df_schema_base):
    schema = [{"column_name": "z", "data_type": "integer"}]
    with pytest.raises(ValueError):
        cast_columns_types_by_schema(df_schema_base, schema, strict_mode=True)

def test_apply_schema_subset(df_schema_base):
    schema = {
        "columns": [
            {"column_name": "a", "data_type": "integer"},
            {"column_name": "e", "data_type": "string"}
        ]
    }
    df2 = apply_schema(df_schema_base, schema)
    assert set(df2.columns) == {"a", "e"}

def test_validate_dataframe_schema_ok(df_schema_base, schema_tudo):
    assert validate_dataframe_schema(df_schema_base, schema_tudo) is True

def test_validate_dataframe_schema_missing(df_schema_base):
    schema = {
        "columns": [
            {"column_name": "a", "data_type": "integer"},
            {"column_name": "z", "data_type": "string"}
        ]
    }
    assert validate_dataframe_schema(df_schema_base, schema) is False

# Edge: column as timestamp
def test_cast_column_timestamp(df_schema_base):
    schema = [{"column_name": "d", "data_type": "timestamp"}]
    df2 = cast_columns_types_by_schema(df_schema_base, schema)
    assert df2.schema["d"].dataType == TimestampType()

# Integração: pipeline schema completo
def test_schema_pipeline_integration(df_schema_base, schema_tudo):
    df2 = cast_columns_types_by_schema(df_schema_base, schema_tudo["columns"])
    assert set(df2.columns) == set(df_schema_base.columns)
    assert df2.schema["a"].dataType == IntegerType()
    assert df2.schema["b"].dataType == BooleanType()
    # Testa que não explode ao aplicar tudo em sequência
    df3 = apply_schema(df_schema_base, schema_tudo)
    assert df3.count() == df_schema_base.count()

# Performance (básico, não estressa)
def test_cast_columns_types_performance(benchmark, df_schema_base, schema_tudo):
    benchmark(lambda: cast_columns_types_by_schema(df_schema_base, schema_tudo["columns"]))