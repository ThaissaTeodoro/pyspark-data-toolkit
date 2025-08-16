from typing import List, Dict, Optional, Any
import re
import logging
from pyspark.sql import DataFrame, functions as F
from logging_utils import configure_basic_logging

__all__ = [
    "apply_schema",
    "cast_columns_types_by_schema",
    "validate_dataframe_schema",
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


def apply_schema(df: DataFrame, schema: Dict[str, Any]) -> DataFrame:
    """Aplica um schema ao DataFrame, selecionando e convertendo colunas.

    Este método:
      1. Seleciona apenas as colunas definidas em `schema["columns"]`.
      2. Converte os tipos de cada coluna conforme especificado no schema.

    Args:
        df (DataFrame): DataFrame de entrada.
        schema (Dict[str, Any]): Dicionário com chave "columns", cujo valor é
            uma lista de dicionários contendo:
                - "column_name": nome da coluna
                - "data_type": tipo desejado

    Returns:
        DataFrame: DataFrame com as colunas selecionadas e convertidas.
    """
    cols = [col_def["column_name"] for col_def in schema["columns"]]
    result_df = df.select(*cols)
    result_df = cast_columns_types_by_schema(
        result_df,
        schema_list=schema["columns"],
        empty_to_null=True
    )
    return result_df


def cast_columns_types_by_schema(
    df: DataFrame,
    schema_list: List[Dict[str, str]],
    empty_to_null: bool = False,
    truncate_strings: bool = False,
    max_string_length: int = 16382,
    logger: Optional[logging.Logger] = None,
    default_value: Any = None,
    strict_mode: bool = False
) -> DataFrame:
    """Converte colunas para os tipos especificados em um schema.

    Para cada definição em `schema_list`, tenta:
      - Converter o tipo conforme `data_type` (int, boolean, double, date, timestamp, string).
      - Opcionalmente truncar strings e converter strings vazias em null.
      - Em modo estrito, lança erro se a coluna não existir.

    Args:
        df (DataFrame): DataFrame de entrada.
        schema_list (List[Dict[str, str]]): Lista de dicionários com:
            - "column_name": nome da coluna
            - "data_type": tipo alvo (ex: "integer", "boolean", "double", "date", "timestamp", etc.)
        empty_to_null (bool): Se True, converte strings vazias em null. Defaults to False.
        truncate_strings (bool): Se True, trunca strings maiores que `max_string_length`. Defaults to False.
        max_string_length (int): Tamanho máximo para truncamento de strings. Defaults to 16382.
        logger (logging.Logger, optional): Logger para auditoria. Se None, obtém via get_logger().
        default_value (Any): Valor padrão para colunas ausentes quando `strict_mode` é False.
        strict_mode (bool): Se True, lança ValueError se coluna não existir. Defaults to False.

    Returns:
        DataFrame: DataFrame com colunas convertidas conforme o schema.
    """
    log = logger or get_logger()
    result_df = df

    for col_def in schema_list:
        name = col_def["column_name"]
        dtype = col_def["data_type"].lower()

        if name not in result_df.columns:
            if strict_mode:
                raise ValueError(f"Coluna '{name}' não encontrada no DataFrame.")
            result_df = result_df.withColumn(name, F.lit(default_value))
            continue

        try:
            if re.fullmatch(r"int(eger)?", dtype):
                casted = F.col(name).cast("int")
            elif "bool" in dtype:
                casted = F.col(name).cast("boolean")
            elif any(t in dtype for t in ["numeric", "decimal", "double", "float", "real", "money"]):
                casted = F.col(name).cast("double")
            elif dtype == "date":
                casted = F.to_date(F.col(name))
            elif dtype in ["datetime", "timestamp"]:
                casted = F.coalesce(
                    F.to_timestamp(F.col(name), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
                    F.to_timestamp(F.col(name), "yyyy-MM-dd HH:mm:ss.SSS"),
                    F.to_timestamp(F.col(name), "yyyy-MM-dd HH:mm:ss"),
                    F.to_timestamp(F.col(name))
                )
            else:
                casted = F.col(name).cast("string")

            if truncate_strings and dtype == "string":
                casted = F.substring(casted, 1, max_string_length)
            if empty_to_null and dtype in ["string", "date", "timestamp"]:
                casted = F.when(F.trim(casted) == "", None).otherwise(casted)

            result_df = result_df.withColumn(name, casted)
        except Exception as e:
            log.error(f"Erro ao converter coluna '{name}' para {dtype}: {e}")

    return result_df


def validate_dataframe_schema(df: DataFrame, schema: Dict[str, Any]) -> bool:
    """Valida se o DataFrame contém todas as colunas definidas no schema.

    Args:
        df (DataFrame): DataFrame a validar.
        schema (Dict[str, Any]): Dicionário com chave "columns", cujo valor é
            uma lista de dicionários contendo "column_name".

    Returns:
        bool: True se todas as colunas estiverem presentes, False caso contrário.
    """
    df_cols = set(df.columns)
    schema_cols = {col_def["column_name"] for col_def in schema["columns"]}
    return schema_cols.issubset(df_cols)
