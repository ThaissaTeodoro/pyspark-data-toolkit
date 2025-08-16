## 📖 Usage Examples
### Audit

```python
from pyspark.sql import SparkSession, Row
from logging_metrics import configure_basic_logging
from pyspark_data_toolkit.audit_utils import *

spark = SparkSession.builder.getOrCreate()
logger = configure_basic_logging()

# 1) Criar DataFrame inicial
df = spark.createDataFrame([
    Row(id=1, valor=10),
    Row(id=2, valor=20),
    Row(id=3, valor=20)
])

# 2) Adicionar colunas de controle
df = add_control_columns(df, add_hash=True, version='v2', log=logger)

# 3) Validar colunas de controle
logger.info(validate_control_columns(df))

# 4) Checar duplicados
df = check_row_duplicates(df)

# 5) Adicionar colunas de trilha de auditoria
df = add_audit_trail_columns(df)

df.show(truncate=False)
```
### Dataframe
```python
from pyspark.sql import SparkSession, Row
from pyspark_data_toolkit.dataframe_utils import *

spark = SparkSession.builder.getOrCreate()

df = spark.createDataFrame([Row(a=1, b=2, c=3, vals=["x", "y"])])

# Aplicando transformações em sequência
df = rename_columns_by_list(df, [{"column_name": "a", "new_name": "A"}])
df = add_columns_by_list(df, ["B"], default_value=99)
df = select_columns(df, ["A", "B", "vals"])
df = repartition_and_cache(df, 3)
df = explode_array_column(df, "vals")

df.show()
```

### Datetime
```python
from pyspark.sql import SparkSession, Row
from pyspark_data_toolkit.datetime_utils import *

spark = SparkSession.builder.getOrCreate()

df = spark.createDataFrame([
    Row(data="01/08/2023"),
    Row(data="15-07-2023"),
    Row(data=None)
])

df = validate_date_native(df, "data", format_pattern="dd/MM/yyyy", default="2000-01-01", new_column_name="data_val")
df = safe_to_date(df, "data_val", formats=["yyyy-MM-dd", "dd/MM/yyyy"], new_column_name="data_date")
df = format_timestamp(df, "data_date", format_pattern="yyyy-MM-dd", new_column_name="data_fmt")
df = convert_timezone(df, "data_date", from_tz="UTC", to_tz="America/Sao_Paulo", new_column_name="data_brt")

df.show(truncate=False)


```

### Delta Tables

```python
from pyspark.sql import SparkSession, Row
from delta.tables import DeltaTable
from pyspark_data_toolkit.delta_table_utils import *

spark = SparkSession.builder.getOrCreate()
path = "/tmp/delta_example"
tbl = "default.tbl_example"

# Criar base
df = spark.createDataFrame([Row(id=1, part="A", valor=100)])
write_delta_table(spark, df, tbl, path, arq_format="delta", mode="overwrite", partition_cols=("part",))

# Merge
df_upd = spark.createDataFrame([Row(id=1, part="A", valor=200)])
merge_delta_table(spark, df_upd, tbl, path, merge_cols=("id",))

# Optimize + Vacuum
optimize_and_vacuum_table(spark, tbl, vacuum_retention_hours=200)

DeltaTable.forPath(spark, path).toDF().show()

```
> ⚠️ **Important:** When using `overwrite` mode on Delta tables, specify `replace_where` to avoid accidentally removing unrelated partitions.

### Diff
```python
from pyspark.sql import SparkSession, Row
from pyspark_data_toolkit.diff_utils import *

spark = SparkSession.builder.getOrCreate()

df_old = spark.createDataFrame([Row(id=1, val="A"), Row(id=2, val="B")])
df_new = spark.createDataFrame([Row(id=1, val="A"), Row(id=2, val="BB"), Row(id=3, val="C")])

print(diff_schemas(df_old, df_new))
print(summarize_diff(df_old, df_new, keys=["id"]))
diff_dataframes(df_old, df_new, keys=["id"]).show()
```

### Json
```python
from pyspark.sql import SparkSession
from pyspark_data_toolkit.json_utils import *

spark = SparkSession.builder.getOrCreate()

df = spark.createDataFrame([
    ('{"name": "João", "age": 30}',),
    ('{"name": "Maria", "age": 25}',)
], ["json_data"])

df = infer_json_schema(df, "json_data")
df = flatten_json_columns(df)
df.show()

```

### Normalization
```python
from pyspark.sql import SparkSession, Row
from pyspark_data_toolkit.normalization_utils import *

spark = SparkSession.builder.getOrCreate()

df = spark.createDataFrame([Row(prod=" Café ", preco="2,99")])
df = normalize_strings(df, columns=["prod"])
df = safe_string_to_double_spark(df, columns=["preco"])
df = normalize_column_names(df)

df.show()
```

### Profiling DataFrames

```python
from pyspark.sql import SparkSession, Row
from pyspark_data_toolkit.profiling_utils import (
    profile_schema_changes,
    profile_nulls,
    profile_numeric_stats,
    detect_outliers,
    profile_cardinality,
    profile_duplicates,
)

spark = SparkSession.builder.getOrCreate()

# 1) Base de comparação (com nulos e duplicatas)
df_base = spark.createDataFrame([
    Row(a=1, b=10.0, c="foo", d=None),
    Row(a=2, b=15.0, c="bar", d=None),
    Row(a=2, b=10.0, c="foo", d=None),
    Row(a=2, b=10.0, c="foo", d="y"),
    Row(a=2, b=10.0, c="foo", d="y"),   # duplicata exata
    Row(a=3, b=None, c="foo", d="z"),
    Row(a=None, b=None, c="foo", d=None),
])

# 2) Versão alterada (mudanças de tipos e colunas)
df_changed = spark.createDataFrame([
    {"a": "1", "b": 10.0, "c": "foo", "e": "novo"},
    {"a": "2", "b": 15.5, "c": "bar", "e": "novo"},
    {"a": "3", "b": 15.5, "c": "foo", "e": None},
])

# 3) Pipeline de profiling
schema_diff = profile_schema_changes(df_base, df_changed)     # diferenças de schema
null_report = profile_nulls(df_base, threshold=0.0)           # nulos por coluna
numeric_stats = profile_numeric_stats(df_base)                # estatísticas numéricas
outliers = detect_outliers(df_base, ["b"])                    # outliers em colunas numéricas
cardinality = profile_cardinality(df_base)                    # cardinalidade por coluna
dup_count = profile_duplicates(df_base)                       # duplicatas exatas

# 4) Inspeção rápida (exemplos)
print("— Schema diff —")
print(schema_diff)

print("\n— Nulls —")
for item in null_report:
    print(item)

print("\n— Numeric stats —")
for col, stats in numeric_stats.items():
    print(col, stats)

print("\n— Outliers —")
print(outliers)

print("\n— Cardinality —")
for col, info in cardinality.items():
    print(col, info)

print("\n— Duplicates —")
print(dup_count)

```

### Schema Validation and Management

```python
from pyspark.sql import SparkSession, Row
from pyspark.sql.types import IntegerType, BooleanType
from pyspark_data_toolkit.schema_utils import (
    apply_schema,
    cast_columns_types_by_schema,
    validate_dataframe_schema,
)

spark = SparkSession.builder.getOrCreate()

# 1) DF com tudo como string (ou valores inconsistentes)
df = spark.createDataFrame([
    Row(a="1", b="true",  c="10.5", d="2023-01-01", e="foo", f=""),
    Row(a="2", b="false", c="20.5", d=None,         e="bar", f=None),
    Row(a=None, b=None,   c=None,   d="2023-03-01", e="",    f="x"),
])

# 2) Esquema-alvo (estilo declarativo)
schema_spec = {
    "columns": [
        {"column_name": "a", "data_type": "integer"},
        {"column_name": "b", "data_type": "boolean"},
        {"column_name": "c", "data_type": "double"},
        {"column_name": "d", "data_type": "date"},
        {"column_name": "e", "data_type": "string"},
        {"column_name": "f", "data_type": "string"},
    ]
}

# 3) Pipeline de schema
# 3.1) Cast explícito de tipos (mantém mesmas colunas)
df_cast = cast_columns_types_by_schema(df, schema_spec["columns"])

# 3.2) Aplicação completa do schema (inclui validações/tratamentos extras do seu utilitário)
df_ready = apply_schema(df_cast, schema_spec)

# 4) Validação final (ex.: checa tipos, colunas faltantes etc.)
validation = validate_dataframe_schema(df_ready, schema_spec)

# 5) Inspeção rápida
print("— Schema após cast —")
print(df_cast.printSchema())

print("\n— Schema final aplicado —")
print(df_ready.printSchema())

print("\n— Validação —")
print(validation)

# 6) Exemplos de asserções simples (úteis em docs/testes)
assert set(df_cast.columns) == set(df.columns)
assert df_cast.schema["a"].dataType == IntegerType()
assert df_cast.schema["b"].dataType == BooleanType()
assert df_ready.count() == df.count()

```

### union
```python
from pyspark.sql import SparkSession, Row
from pyspark_data_toolkit.union_utils import union_all, union_all_with_schema

spark = SparkSession.builder.getOrCreate()

# 1) Criar DataFrames com schemas diferentes
df1 = spark.createDataFrame([
    Row(id=1, nome="Ana"),
    Row(id=2, nome="Bruno")
])

df2 = spark.createDataFrame([
    Row(id=3, nome="Carla", idade=30),
    Row(id=4, nome="Daniel", idade=25)
])

# 2) Unir DataFrames alinhando schema (campos ausentes recebem NULL)
df_union = union_all_with_schema([df1, df2])
df_union.show()

# 3) Também funciona para listas/dicts JSON
json_list1 = [{"id": 1, "nome": "Ana"}, {"id": 2, "nome": "Bruno"}]
json_list2 = [{"id": 3, "nome": "Carla"}]

json_merged = union_all([json_list1, json_list2])
print(json_merged)
```

### Window
```python
from pyspark.sql import SparkSession, Row
from pyspark_data_toolkit.window_utils import get_latest_records, drop_duplicates_keep_latest

spark = SparkSession.builder.getOrCreate()

# 1) Criar DataFrame com registros duplicados por chave
df = spark.createDataFrame([
    Row(id=1, valor=10, data="2024-01-01"),
    Row(id=1, valor=15, data="2024-02-01"),  # mais recente
    Row(id=2, valor=20, data="2024-01-15"),
    Row(id=2, valor=25, data="2024-03-10"),  # mais recente
])

# 2) Manter apenas o registro mais recente por ID usando múltiplas colunas de ordenação
df_latest = get_latest_records(df, primary_key_columns=["id"], order_by_columns=["data"])
df_latest.show()

# 3) Ou usando a função simplificada para uma coluna de ordenação
df_latest_simple = drop_duplicates_keep_latest(df, keys=["id"], order_col="data")
df_latest_simple.show()

```