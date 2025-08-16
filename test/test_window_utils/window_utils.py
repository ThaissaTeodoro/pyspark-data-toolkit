from typing import List, Optional
import logging
from pyspark.sql import DataFrame, Window, functions as F
from logging_utils import configure_basic_logging

__all__ = [
    "get_latest_records",
    "drop_duplicates_keep_latest",
]


def get_logger() -> logging.Logger:
    """Inicializa e retorna um logger configurado para escrita em arquivo.

    Args:
        logger (Optional[logging.Logger]): Logger já existente.
        name (str): Nome do logger. Defaults to __name__.

    Returns:
        logging.Logger: Logger configurado com rotação de arquivos.
    """
    return configure_basic_logging()


def get_latest_records(
    df: DataFrame,
    primary_key_columns: List[str],
    order_by_columns: List[str],
    logger: Optional[logging.Logger] = None
) -> DataFrame:
    """Retorna os registros mais recentes para cada combinação de chaves primárias.

    Usa uma janela particionada pelas colunas de chave primária e ordenada
    pelas colunas de ordenação em ordem decrescente, mantendo apenas a
    primeira linha de cada partição.

    Args:
        df (DataFrame): DataFrame de entrada.
        primary_key_columns (List[str]): Colunas que definem a chave primária.
        order_by_columns (List[str]): Colunas para determinar o registro mais recente (descendente).
        logger (logging.Logger, optional): Logger para auditoria. Se None, usa `get_logger()`.

    Returns:
        DataFrame: DataFrame contendo apenas os registros mais recentes por chave primária.
    """
    log = logger or get_logger()
    window_spec = Window.partitionBy(*primary_key_columns) \
                        .orderBy(*[F.col(col).desc() for col in order_by_columns])
    result = (
        df.withColumn("row_num", F.row_number().over(window_spec))
          .filter(F.col("row_num") == 1)
          .drop("row_num")
    )
    log.info(f"get_latest_records: mantidos registros mais recentes por {primary_key_columns}")
    return result


def drop_duplicates_keep_latest(
    df: DataFrame,
    keys: List[str],
    order_col: str
) -> DataFrame:
    """Remove duplicados, mantendo apenas o registro mais recente por chave.

    Wrapper sobre `get_latest_records` que considera uma única coluna de ordenação.

    Args:
        df (DataFrame): DataFrame de entrada.
        keys (List[str]): Colunas que definem a chave primária.
        order_col (str): Coluna usada para ordenação decrescente do mais recente.

    Returns:
        DataFrame: DataFrame sem duplicados, contendo apenas os registros mais recentes.
    """
    return get_latest_records(df, keys, [order_col])
