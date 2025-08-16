"""
datetime_utils.py

Este módulo contém funções aprimoradas para manipulação de timestamps e datas em PySpark,
incluindo conversões de fuso, formatação, parsing seguro e validação sem UDFs para melhor performance.
"""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import TimestampType, DateType, StringType
import logging
from typing import List, Optional
from logging_utils import configure_basic_logging

__all__ = [
    "convert_timezone",
    "format_timestamp",
    "safe_to_date",
    "safe_to_timestamp",
    "validate_date_native",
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


def convert_timezone(
    df: DataFrame,
    column_name: str,
    from_tz: str = "UTC",
    to_tz: str = "America/Sao_Paulo",
    new_column_name: Optional[str] = None,
    logger: Optional[logging.Logger] = None
) -> DataFrame:
    """Converte um timestamp (ou string) de um fuso horário para outro.

    Args:
        df (DataFrame): DataFrame de entrada.
        column_name (str): Nome da coluna de timestamp ou string.
        from_tz (str): Fuso original (ex: 'UTC'). Defaults to "UTC".
        to_tz (str): Fuso de destino. Defaults to "America/Sao_Paulo".
        new_column_name (str, optional): Nome da coluna de saída. Se None, sobrescreve `column_name`.
        logger (logging.Logger, optional): Logger para auditoria. Se None, usa get_logger().

    Returns:
        DataFrame: DataFrame com a coluna convertida de fuso.
    """
    if column_name not in df.columns:
        raise ValueError(f"Coluna '{column_name}' não encontrada no DataFrame.")
    out_col = new_column_name or column_name
    log = logger or get_logger()

    col = F.col(column_name).cast("timestamp")
    if from_tz.upper() != "UTC":
        col = F.to_utc_timestamp(col, from_tz)
    result = df.withColumn(out_col, F.from_utc_timestamp(col, to_tz))
    log.info(f"convert_timezone: {column_name} -> {out_col} ({from_tz} -> {to_tz})")
    return result

def format_timestamp(
    df: DataFrame,
    timestamp_col: str,
    format_pattern: str = "HH:mm",
    new_column_name: Optional[str] = None,
    logger: Optional[logging.Logger] = None
) -> DataFrame:
    """Formata um TimestampType em string segundo um padrão de data/hora.

    Args:
        df (DataFrame): DataFrame de entrada.
        timestamp_col (str): Nome da coluna de timestamp.
        format_pattern (str): Padrão de formatação (ex: 'yyyy-MM-dd HH:mm'). Defaults to "HH:mm".
        new_column_name (str, optional): Nome da coluna de saída. Se None, sobrescreve `timestamp_col`.
        logger (logging.Logger, optional): Logger para auditoria. Se None, usa get_logger().

    Returns:
        DataFrame: DataFrame com a coluna formatada em string.
    """
    if timestamp_col not in df.columns:
        raise ValueError(f"Coluna '{timestamp_col}' não encontrada no DataFrame.")
    out_col = new_column_name or timestamp_col
    log = logger or get_logger()

    col = F.col(timestamp_col).cast("timestamp")
    result = df.withColumn(out_col, F.date_format(col, format_pattern))
    log.info(f"format_timestamp: {timestamp_col} -> {out_col} (pattern={format_pattern})")
    return result

def safe_to_date(
    df: DataFrame,
    col_name: str,
    formats: List[str],
    new_column_name: Optional[str] = None,
    default: Optional[str] = None,
    logger: Optional[logging.Logger] = None
) -> DataFrame:
    """Converte strings para DateType usando múltiplos formatos, sem UDFs.

    Args:
        df (DataFrame): DataFrame de entrada.
        col_name (str): Nome da coluna de string de data.
        formats (List[str]): Lista de padrões de data (ex: ['yyyy-MM-dd', 'dd/MM/yyyy']).
        new_column_name (str, optional): Nome da coluna de saída. Se None, sobrescreve `col_name`.
        default (str, optional): Valor padrão para datas inválidas. Se None, retorna null.
        logger (logging.Logger, optional): Logger para auditoria. Se None, usa get_logger().

    Returns:
        DataFrame: DataFrame com a coluna convertida para DateType.
    """
    if col_name not in df.columns:
        raise ValueError(f"Coluna '{col_name}' não encontrada no DataFrame.")
    out_col = new_column_name or col_name
    log = logger or get_logger()

    expr = None
    for fmt in formats:
        parsed = F.to_date(F.col(col_name), fmt)
        expr = parsed if expr is None else F.coalesce(expr, parsed)
    if default is not None:
        expr = F.coalesce(expr, F.lit(default).cast(DateType()))

    result = df.withColumn(out_col, expr)
    log.info(f"safe_to_date: {col_name} -> {out_col} using formats={formats}")
    return result

def safe_to_timestamp(
    df: DataFrame,
    col_name: str,
    formats: List[str],
    new_column_name: Optional[str] = None,
    default: Optional[str] = None,
    logger: Optional[logging.Logger] = None
) -> DataFrame:
    """Converte strings para TimestampType usando múltiplos formatos, sem UDFs.

    Args:
        df (DataFrame): DataFrame de entrada.
        col_name (str): Nome da coluna de string de timestamp.
        formats (List[str]): Lista de padrões de timestamp (ex: ['yyyy-MM-dd HH:mm:ss']).
        new_column_name (str, optional): Nome da coluna de saída. Se None, sobrescreve `col_name`.
        default (str, optional): Valor padrão para timestamps inválidos. Se None, retorna null.
        logger (logging.Logger, optional): Logger para auditoria. Se None, usa get_logger().

    Returns:
        DataFrame: DataFrame com a coluna convertida para TimestampType.
    """
    if col_name not in df.columns:
        raise ValueError(f"Coluna '{col_name}' não encontrada no DataFrame.")
    out_col = new_column_name or col_name
    log = logger or get_logger()

    expr = None
    for fmt in formats:
        parsed = F.to_timestamp(F.col(col_name), fmt)
        expr = parsed if expr is None else F.coalesce(expr, parsed)
    if default is not None:
        expr = F.coalesce(expr, F.lit(default).cast(TimestampType()))

    result = df.withColumn(out_col, expr)
    log.info(f"safe_to_timestamp: {col_name} -> {out_col} using formats={formats}")
    return result

def validate_date_native(
    df: DataFrame,
    col_name: str,
    format_pattern: str = "yyyy-MM-dd",
    default: str = "1900-01-01",
    new_column_name: Optional[str] = None,
    logger: Optional[logging.Logger] = None
) -> DataFrame:
    """Valida strings de data segundo um padrão, substituindo inválidos por default.

    Args:
        df (DataFrame): DataFrame de entrada.
        col_name (str): Nome da coluna de string de data.
        format_pattern (str): Padrão de data (ex: 'yyyy-MM-dd'). Defaults to "yyyy-MM-dd".
        default (str): Valor padrão para datas inválidas. Defaults to "1900-01-01".
        new_column_name (str, optional): Nome da coluna de saída. Se None, sobrescreve `col_name`.
        logger (logging.Logger, optional): Logger para auditoria. Se None, usa get_logger().

    Returns:
        DataFrame: DataFrame com a coluna validada e formatada.
    """
    if col_name not in df.columns:
        raise ValueError(f"Coluna '{col_name}' não encontrada no DataFrame.")
    out_col = new_column_name or col_name
    log = logger or get_logger()

    parsed = F.to_date(F.col(col_name), format_pattern)
    result = df.withColumn(
        out_col,
        F.when(parsed.isNotNull(), F.date_format(parsed, format_pattern))
         .otherwise(F.lit(default))
    )
    log.info(f"validate_date_native: {col_name} -> {out_col} format={format_pattern}")
    return result
