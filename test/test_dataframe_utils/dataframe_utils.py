from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import ArrayType, StructType, StringType
from typing import List, Dict, Optional, Any

__all__ = [
    "rename_columns_by_list",
    "select_columns",
    "add_columns_by_list",
    "repartition_and_cache",
    "explode_array_column",
    "transform_all_nested_key_value_columns"
]

def rename_columns_by_list(
    df: DataFrame,
    rename_mappings: List[Dict[str, str]]
) -> DataFrame:
    """Renomeia colunas de um DataFrame segundo mapeamentos fornecidos.

    Args:
        df (DataFrame): DataFrame original.
        rename_mappings (List[Dict[str, str]]): Lista de dicionários com chaves:
            - "column_name": nome atual da coluna
            - "new_name": novo nome desejado

    Returns:
        DataFrame: DataFrame com colunas renomeadas.
    """
    result_df = df
    for mapping in rename_mappings:
        old = mapping["column_name"]
        new = mapping["new_name"]
        if old in result_df.columns and new and new.strip():
            result_df = result_df.withColumnRenamed(old, new)
    return result_df


def select_columns(
    df: DataFrame,
    columns_to_keep: List[str]
) -> DataFrame:
    """Mantém apenas as colunas especificadas no DataFrame.

    Args:
        df (DataFrame): DataFrame original.
        columns_to_keep (List[str]): Lista de nomes de colunas a manter.

    Returns:
        DataFrame: Novo DataFrame contendo apenas as colunas existentes em `columns_to_keep`.
    """
    existing = [c for c in columns_to_keep if c in df.columns]
    return df.select(*existing)


def add_columns_by_list(
    df: DataFrame,
    required_columns: List[str],
    default_value: Any = None
) -> DataFrame:
    """Adiciona colunas ausentes com valor padrão.

    Args:
        df (DataFrame): DataFrame original.
        required_columns (List[str]): Colunas que devem existir.
        default_value (Any): Valor atribuído às novas colunas. Defaults to None.

    Returns:
        DataFrame: DataFrame com todas as colunas de `required_columns` presentes.
    """
    result_df = df
    for col in required_columns:
        if col not in result_df.columns:
            result_df = result_df.withColumn(col, F.lit(default_value))
    return result_df


def repartition_and_cache(
    df: DataFrame,
    partitions: int
) -> DataFrame:
    """Reparte o DataFrame em `partitions` e aplica cache em memória.

    Args:
        df (DataFrame): DataFrame original.
        partitions (int): Número desejado de partições.

    Returns:
        DataFrame: DataFrame reparticionado e cacheado.
    """
    return df.repartition(partitions).cache()


def explode_array_column(
    df: DataFrame,
    col_name: str,
    drop_original: bool = False
) -> DataFrame:
    """Transforma uma coluna Array em múltiplas linhas mantendo as demais colunas.

    Args:
        df (DataFrame): DataFrame original.
        col_name (str): Nome da coluna do tipo Array a explodir.
        drop_original (bool): Se True, remove a coluna original após o explode.

    Returns:
        DataFrame: DataFrame com a coluna explodida.
    """
    # Verifica se coluna existe e é ArrayType
    if col_name not in df.columns:
        return df
    col_schema = df.schema[col_name].dataType
    if not isinstance(col_schema, ArrayType):
        return df

    exploded = df.withColumn(col_name, F.explode_outer(F.col(col_name)))
    return exploded.drop(col_name) if drop_original else exploded


def transform_all_nested_key_value_columns(
    df: DataFrame,
    drop_original: bool = True
) -> DataFrame:
    """Detecta colunas GA4/Firebase (array<struct<key,value>>) e as converte em MapType.

    Para cada coluna detectada:
      - Gera `<coluna>_map` com map_from_arrays(key, valor não-nulo)
      - Remove a coluna original se `drop_original=True`

    Args:
        df (DataFrame): DataFrame original.
        drop_original (bool): Remove coluna original após transformação. Defaults to True.

    Returns:
        DataFrame: DataFrame com colunas mapeadas em MapType.
    """
    from pyspark.sql.functions import udf

    def _extract_values(arr):
        result = []
        if arr:
            for item in arr:
                if item is None:
                    result.append(None)
                else:
                    d = item.asDict()
                    # pega primeiro valor não-nulo
                    val = next((v for v in d.values() if v is not None), None)
                    result.append(str(val) if val is not None else None)
        return result

    get_vals_udf = udf(_extract_values, ArrayType(StringType()))
    result = df
    to_drop = []

    for field in df.schema.fields:
        if isinstance(field.dataType, ArrayType) and isinstance(field.dataType.elementType, StructType):
            names = [f.name for f in field.dataType.elementType.fields]
            if "key" in names and "value" in names:
                orig = field.name
                new = f"{orig}_map"
                result = result.withColumn(
                    new,
                    F.map_from_arrays(F.col(f"{orig}.key"), get_vals_udf(F.col(f"{orig}.value")))
                )
                to_drop.append(orig)

    if drop_original and to_drop:
        result = result.drop(*to_drop)
    return result
