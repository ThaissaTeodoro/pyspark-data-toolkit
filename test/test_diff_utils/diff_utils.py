from typing import List, Dict, Any, Optional
from pyspark.sql import DataFrame
import pyspark.sql.functions as F

__all__ = [
    "diff_dataframes",
    "diff_schemas",
    "summarize_diff",
    "tag_row_changes"
]

def diff_dataframes(df1: DataFrame, df2: DataFrame, keys: List[str]) -> DataFrame:
    """Identifica diferenças entre dois DataFrames baseadas em chaves primárias.

    Linhas presentes em df1 e não em df2 são marcadas como 'deleted';
    linhas presentes em df2 e não em df1 são marcadas como 'inserted'.

    Args:
        df1 (DataFrame): DataFrame original.
        df2 (DataFrame): DataFrame comparado.
        keys (List[str]): Colunas-chave para correspondência.

    Returns:
        DataFrame: União de linhas removidas e inseridas, com coluna `_change`.
    """
    removed = (
        df1.join(df2, keys, how="left_anti")
           .withColumn("_change", F.lit("deleted"))
    )
    inserted = (
        df2.join(df1, keys, how="left_anti")
           .withColumn("_change", F.lit("inserted"))
    )
    return removed.unionByName(inserted)

def diff_schemas(df1: DataFrame, df2: DataFrame) -> Dict[str, Any]:
    """Compara schemas de dois DataFrames e retorna diferenças.

    Args:
        df1 (DataFrame): Primeiro DataFrame.
        df2 (DataFrame): Segundo DataFrame.

    Returns:
        Dict[str, Any]: Dicionário com chaves:
            - 'only_in_df1': lista de colunas só em df1
            - 'only_in_df2': lista de colunas só em df2
            - 'type_mismatches': mapeamento de colunas com tipos divergentes
    """
    s1 = {f.name: f.dataType for f in df1.schema.fields}
    s2 = {f.name: f.dataType for f in df2.schema.fields}

    only1 = set(s1) - set(s2)
    only2 = set(s2) - set(s1)
    mismatches = {
        col: (s1[col], s2[col])
        for col in set(s1).intersection(s2)
        if s1[col] != s2[col]
    }
    return {
        "only_in_df1": list(only1),
        "only_in_df2": list(only2),
        "type_mismatches": mismatches
    }


def summarize_diff(df1: DataFrame, df2: DataFrame, keys: List[str]) -> Dict[str, int]:
    """Conta registros inseridos, removidos e atualizados entre dois DataFrames.

    Args:
        df1 (DataFrame): DataFrame original.
        df2 (DataFrame): DataFrame comparado.
        keys (List[str]): Colunas-chave para correspondência.

    Returns:
        Dict[str, int]: Mapa com contagens:
            - 'inserted': linhas em df2 não em df1
            - 'deleted': linhas em df1 não em df2
            - 'updated': linhas com mesmas chaves e valores diferentes
    """
    removed_df = df1.join(df2, keys, how="left_anti")
    inserted_df = df2.join(df1, keys, how="left_anti")

    non_keys = [c for c in df1.columns if c not in keys]
    df1_ren = df1
    df2_ren = df2
    for col in non_keys:
        df1_ren = df1_ren.withColumnRenamed(col, f"{col}_1")
        df2_ren = df2_ren.withColumnRenamed(col, f"{col}_2")
    common = df1_ren.join(df2_ren, keys, how="inner")

    cond = None
    for col in non_keys:
        diff = F.col(f"{col}_1") != F.col(f"{col}_2")
        cond = diff if cond is None else cond | diff

    updated_df = common.filter(cond) if cond is not None else common.limit(0)

    return {
        "inserted": inserted_df.count(),
        "deleted": removed_df.count(),
        "updated": updated_df.count()
    }


def tag_row_changes(
    df1: DataFrame,
    df2: DataFrame,
    keys: List[str],
    hash_cols: Optional[List[str]] = None,
    tag_col: str = "change_type"
) -> DataFrame:
    cols = hash_cols if hash_cols is not None else df2.columns

    # Gere nomes temporários únicos para cada DataFrame
    df1_tmp_cols = [f"tmp1_{i}" for i in range(len(df1.columns))]
    df2_tmp_cols = [f"tmp2_{i}" for i in range(len(df2.columns))]
    df1_temp = df1.toDF(*df1_tmp_cols)
    df2_temp = df2.toDF(*df2_tmp_cols)

    # Crie mapeamento de nomes originais -> temporários
    df1_colmap = dict(zip(df1.columns, df1_tmp_cols))
    df2_colmap = dict(zip(df2.columns, df2_tmp_cols))

    # Adicione o hash
    df1_temp = df1_temp.withColumn("__hash_1", F.sha2(F.concat_ws("||", *[F.col(df1_colmap[c]) for c in cols]), 256))
    df2_temp = df2_temp.withColumn("__hash_2", F.sha2(F.concat_ws("||", *[F.col(df2_colmap[c]) for c in cols]), 256))

    # Join usando os temporários das keys
    join_cond = [df1_temp[df1_colmap[k]] == df2_temp[df2_colmap[k]] for k in keys]
    joined = df1_temp.join(df2_temp, join_cond, how="full_outer")

    # Flags
    is_insert = F.col(df2_colmap[keys[0]]).isNotNull() & F.col(df1_colmap[keys[0]]).isNull()
    is_delete = F.col(df1_colmap[keys[0]]).isNotNull() & F.col(df2_colmap[keys[0]]).isNull()
    is_update = (
        (F.col("__hash_1") != F.col("__hash_2"))
        & F.col("__hash_1").isNotNull() & F.col("__hash_2").isNotNull()
    )
    is_unchanged = (
        (F.col("__hash_1") == F.col("__hash_2"))
        & F.col("__hash_1").isNotNull()
    )

    result = joined.withColumn(
        tag_col,
        F.when(is_insert, F.lit("inserted"))
         .when(is_delete, F.lit("deleted"))
         .when(is_update, F.lit("updated"))
         .when(is_unchanged, F.lit("unchanged"))
    )

    # Reconstrua o resultado: pegue as colunas de df2 (temporárias) com os nomes originais, mais o tipo de mudança
    select_cols = [F.col(df2_colmap[c]).alias(c) for c in df2.columns] + [F.col(tag_col)]
    return result.select(*select_cols)
