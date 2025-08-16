from typing import List, Dict, Optional, Any, Literal
import pandas as pd
from pyspark.sql import DataFrame, functions as F

__all__ = [
    "profile_nulls",
    "profile_dataframe",
    "profile_schema_changes",
    "profile_value_distribution",
    "profile_numeric_stats",
    "detect_outliers",
    "detect_skewed_columns",
    "profile_correlations",
    "profile_sample",
    "profile_memory_usage",
    "profile_cardinality",
    "profile_duplicates",
]

def profile_nulls(df: DataFrame, threshold: float = 0.5) -> List[Dict[str, Any]]:
    """Retorna colunas com percentual de nulos maior ou igual ao threshold.

    Args:
        df (DataFrame): DataFrame de entrada.
        threshold (float): Fração mínima de nulos (0 a 1) para reportar. Defaults to 0.5.

    Returns:
        List[Dict[str, Any]]: Lista de dicionários com chaves:
            - "column": nome da coluna
            - "null_pct": percentual de valores nulos
    """
    total = df.count()
    results: List[Dict[str, Any]] = []
    for c in df.columns:
        null_count = df.filter(F.col(c).isNull()).count()
        pct = null_count / total if total > 0 else 0.0
        if pct >= threshold:
            results.append({"column": c, "null_pct": pct})
    return results


def profile_dataframe(
    df: DataFrame,
    output_format: Literal["list", "pandas", "spark"] = "list",
    include_min_max: bool = True
) -> Any:
    """Gera um perfil detalhado do DataFrame.

    Para cada coluna:
      - Tipo de dado
      - Contagem de valores distintos e percentual
      - Contagem de nulos e percentual
      - (opcional) Min/Max para numéricos e datas

    Args:
        df (DataFrame): DataFrame Spark de entrada.
        output_format (Literal["list","pandas","spark"]): Formato de saída. Defaults to "list".
        include_min_max (bool): Se True, inclui min e max em colunas numéricas/datas. Defaults to True.

    Returns:
        list[dict] | pandas.DataFrame | pyspark.sql.DataFrame: Perfil no formato solicitado.
    """
    total = df.count()
    dtypes = dict(df.dtypes)
    results: List[Dict[str, Any]] = []

    for c in df.columns:
        distinct_count = df.select(c).distinct().count()
        null_count = df.filter(F.col(c).isNull()).count()
        info: Dict[str, Any] = {
            "column": c,
            "data_type": dtypes[c],
            "total_rows": total,
            "distinct_count": float(distinct_count),
            "distinct_pct": float(distinct_count) / total if total > 0 else 0.0,
            "null_count": float(null_count),
            "null_pct": float(null_count) / total if total > 0 else 0.0
        }
        if include_min_max and any(
            t in dtypes[c] for t in ["int", "double", "float", "bigint", "date", "timestamp"]
        ):
            agg = df.agg(F.min(c).alias("min"), F.max(c).alias("max")).first()
            info["min"] = float(agg["min"]) if agg["min"] is not None else None
            info["max"] = float(agg["max"]) if agg["max"] is not None else None
        results.append(info)

    if output_format == "list":
        return results
    elif output_format == "pandas":
        return pd.DataFrame(results)
    elif output_format == "spark":
        # Converta todo valor int para float para evitar erro de merge type
        for row in results:
            for k, v in row.items():
                if isinstance(v, int):
                    row[k] = float(v)
        return df.sql_ctx.createDataFrame(results)
    else:
        raise ValueError("output_format deve ser 'list', 'pandas' ou 'spark'")



def profile_schema_changes(df1: DataFrame, df2: DataFrame) -> Dict[str, Any]:
    """Compara o schema de dois DataFrames e retorna diferenças.

    Args:
        df1 (DataFrame): Primeiro DataFrame.
        df2 (DataFrame): Segundo DataFrame.

    Returns:
        Dict[str, Any]: Dicionário com:
            - "added": colunas só em df2
            - "removed": colunas só em df1
            - "type_changes": colunas presentes em ambos com tipos diferentes
    """
    s1 = dict(df1.dtypes)
    s2 = dict(df2.dtypes)
    added = [c for c in s2 if c not in s1]
    removed = [c for c in s1 if c not in s2]
    type_changes = [c for c in s1 if c in s2 and s1[c] != s2[c]]
    return {"added": added, "removed": removed, "type_changes": type_changes}


def profile_value_distribution(
    df: DataFrame,
    columns: List[str],
    top_n: int = 10
) -> Dict[str, List[Any]]:
    """Obtém distribuição de valores (Top N) para colunas categóricas.

    Args:
        df (DataFrame): DataFrame de entrada.
        columns (List[str]): Lista de colunas categóricas.
        top_n (int): Número de valores mais frequentes a retornar. Defaults to 10.

    Returns:
        Dict[str, List[Any]]: Mapeamento de coluna para lista de Rows de (value, count).
    """
    result: Dict[str, List[Any]] = {}
    for c in columns:
        result[c] = (
            df.groupBy(c)
              .count()
              .orderBy(F.desc("count"))
              .limit(top_n)
              .collect()
        )
    return result


def profile_numeric_stats(
    df: DataFrame,
    columns: Optional[List[str]] = None
) -> Dict[str, Dict[str, Any]]:
    """Calcula estatísticas descritivas para colunas numéricas.

    Args:
        df (DataFrame): DataFrame de entrada.
        columns (List[str], optional): Colunas numéricas a computar. Se None, detecta automaticamente.

    Returns:
        Dict[str, Dict[str, Any]]: Mapeamento de coluna para estatísticas {min, max, mean, median, stddev}.
    """
    numeric_cols = columns or [c for c, t in df.dtypes if t in ["int", "double", "bigint", "float"]]
    stats: Dict[str, Dict[str, Any]] = {}
    for c in numeric_cols:
        row = df.select(
            F.min(c).alias("min"),
            F.max(c).alias("max"),
            F.mean(c).alias("mean"),
            F.expr(f"percentile_approx({c}, 0.5)").alias("median"),
            F.stddev(c).alias("stddev")
        ).first()
        stats[c] = row.asDict()
    return stats


def detect_outliers(
    df: DataFrame,
    columns: List[str],
    factor: float = 1.5
) -> Dict[str, DataFrame]:
    """Detecta outliers usando IQR (Interquartile Range).

    Args:
        df (DataFrame): DataFrame de entrada.
        columns (List[str]): Colunas numéricas para verificar.
        factor (float): Multiplicador do IQR para limites. Defaults to 1.5.

    Returns:
        Dict[str, DataFrame]: Mapeamento de coluna para DataFrame de outliers.
    """
    outliers: Dict[str, DataFrame] = {}
    for c in columns:
        stats = df.select(F.expr(f"percentile_approx({c}, array(0.25,0.5,0.75))")).first()[0]
        q1, _, q3 = stats
        iqr = q3 - q1
        lower, upper = q1 - factor * iqr, q3 + factor * iqr
        outliers[c] = df.filter((F.col(c) < lower) | (F.col(c) > upper))
    return outliers


def detect_skewed_columns(df: DataFrame, threshold: float = 0.95) -> List[str]:
    """Identifica colunas onde um único valor domina >= threshold dos registros.

    Args:
        df (DataFrame): DataFrame de entrada.
        threshold (float): Fração mínima para considerar skew. Defaults to 0.95.

    Returns:
        List[str]: Lista de colunas skewed.
    """
    skewed: List[str] = []
    total = df.count()
    for c in df.columns:
        top = df.groupBy(c).count().orderBy(F.desc("count")).first()
        if top and top["count"] / total >= threshold:
            skewed.append(c)
    return skewed


def profile_correlations(
    df: DataFrame,
    columns: Optional[List[str]] = None
) -> Dict[str, Dict[str, float]]:
    """Calcula matriz de correlação de Pearson entre colunas numéricas.

    Args:
        df (DataFrame): DataFrame de entrada.
        columns (List[str], optional): Colunas numéricas a correlacionar. Se None, detecta automaticamente.

    Returns:
        Dict[str, Dict[str, float]]: Correlações {col1: {col2: value}}.
    """
    cols = columns or [c for c, t in df.dtypes if t in ["int", "double", "bigint", "float"]]
    corrs: Dict[str, Dict[str, float]] = {}
    for i, c1 in enumerate(cols):
        corrs[c1] = {}
        for c2 in cols[i+1:]:
            corrs[c1][c2] = df.stat.corr(c1, c2)
    return corrs


def profile_sample(df: DataFrame, n: int = 10) -> List[Any]:
    """Retorna uma amostra dos primeiros n registros.

    Args:
        df (DataFrame): DataFrame de entrada.
        n (int): Número de registros a amostrar. Defaults to 10.

    Returns:
        List[Any]: Lista de Rows.
    """
    return df.limit(n).collect()


def profile_memory_usage(df: DataFrame) -> Dict[str, float]:
    """Estima o uso de memória por coluna (em MB) baseado em amostra.

    Args:
        df (DataFrame): DataFrame de entrada.

    Returns:
        Dict[str, float]: Mapeamento de coluna para tamanho estimado em MB.
    """
    total = df.count()
    sample_pdf = df.limit(1000).toPandas()
    usage: Dict[str, float] = {}
    for c in df.columns:
        size_bytes = sample_pdf[c].memory_usage(deep=True) * (total / 1000)
        usage[c] = size_bytes / (1024**2)
    return usage


def profile_cardinality(df: DataFrame) -> Dict[str, int]:
    """Conta valores distintos por coluna.

    Args:
        df (DataFrame): DataFrame de entrada.

    Returns:
        Dict[str, int]: Mapeamento de coluna para número de valores distintos.
    """
    return {c: df.select(c).distinct().count() for c in df.columns}


def profile_duplicates(df: DataFrame, keys: Optional[List[str]] = None) -> int:
    """Conta registros duplicados no DataFrame.

    Args:
        df (DataFrame): DataFrame de entrada.
        keys (List[str], optional): Colunas para identificar duplicados. 
            Se None, considera todas as colunas.

    Returns:
        int: Número de registros duplicados.
    """
    if keys:
        return df.count() - df.select(keys).dropDuplicates().count()
    return df.count() - df.dropDuplicates().count()
