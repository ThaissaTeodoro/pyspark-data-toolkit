from pyspark.sql import DataFrame, functions as F
from typing import List, Optional, Dict, Any
import uuid

__all__ = [
    "add_control_columns",
    "add_audit_trail_columns",
    "validate_control_columns",
    "check_row_duplicates",
    "add_metadata_columns"
]

def add_control_columns(
    df: DataFrame,
    source_system: Optional[str] = None,
    batch_id: Optional[str] = None,
    add_hash: bool = False,
    lst_hash_columns: Optional[List[str]] = None,
    version: str = "v1",
    timezone: str = "America/Sao_Paulo",
    execution_id: Optional[str] = None,
    environment: Optional[str] = None,
    execution_metadata: Optional[Dict[str, Any]] = None
) -> DataFrame:
    """Adiciona colunas de auditoria e controle ao DataFrame.

    As colunas adicionadas são:
        - sys_load_date: data de carga no fuso informado
        - sys_load_timestamp: timestamp de carga no fuso informado
        - sys_file_path ou sys_source_file_path (v2)
        - sys_source_system: sistema de origem (se fornecido)
        - sys_batch_id: identificador de lote
        - sys_hash_row: hash da linha (se `add_hash=True`)
        - sys_user: usuário que executou o notebook

    Args:
        df (DataFrame): DataFrame de entrada.
        source_system (str, opcional): Nome do sistema de origem. Default é None.
        batch_id (str, opcional): ID do lote de carga. Se não informado, gera UUID. Default é None.
        add_hash (bool): Se True, adiciona coluna de hash da linha (`sys_hash_row`). Default é False.
        lst_hash_columns (List[str], opcional): Lista de colunas para calcular o hash. Se None, usa todas as colunas. Default é None.
        version (str): Versão do layout, "v1" usa `sys_file_path`, "v2" usa `sys_source_file_path`. Default é "v1".
        timezone (str): Fuso horário para normalizar datas/timestamps. Default é "America/Sao_Paulo".
        execution_id (str, opcional): ID de execução. Default é None.
        environment (str, opcional): Ambiente de execução. Default é None.
        execution_metadata (Dict[str, Any], opcional): Dicionário de metadados adicionais do histórico de execução. Default é None.

    Returns:
        DataFrame: DataFrame com colunas de auditoria e controle adicionadas.
    """
    batch_id = batch_id or str(uuid.uuid4())

    result_df = (
        df.withColumn("sys_load_date", F.to_date(F.from_utc_timestamp(F.current_timestamp(), timezone)))
          .withColumn("sys_load_timestamp", F.from_utc_timestamp(F.current_timestamp(), timezone))
    )

    column_name_file = "sys_file_path" if version == "v1" else "sys_source_file_path"
    try:
        result_df = result_df.withColumn(column_name_file, F.input_file_name())
    except Exception:
        result_df = result_df.withColumn(column_name_file, F.lit(None))

    if source_system:
        result_df = result_df.withColumn("sys_source_system", F.lit(source_system))

    result_df = result_df.withColumn("sys_batch_id", F.lit(str(batch_id)))

    if add_hash:
        cols_to_hash = lst_hash_columns or result_df.columns
        result_df = result_df.withColumn(
            "sys_hash_row",
            F.sha2(
                F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols_to_hash]),
                256
            )
        )

    # Obtém usuário de execução (Databricks, se disponível)
    try:
        from IPython import get_ipython
        ipython = get_ipython()
        if ipython and "dbutils" in ipython.user_ns:
            dbutils = ipython.user_ns["dbutils"]
        elif "dbutils" in globals():
            dbutils = globals()["dbutils"]
        else:
            dbutils = None
        user = (
            dbutils.notebook.entry_point.getDbutils()
                   .notebook()
                   .getContext()
                   .userName()
                   .get()
            if dbutils else "unknown"
        )
    except Exception:
        user = "unknown"
    result_df = result_df.withColumn("sys_user", F.lit(user))

    # Adiciona colunas de histórico de execução, se fornecidas
    if execution_metadata:
        for key, value in execution_metadata.items():
            result_df = result_df.withColumn(f"sys_exec_{key}", F.lit(value))

    return result_df

def add_audit_trail_columns(
    df: DataFrame,
    updated_by: Optional[str] = None,
    add_timestamp: bool = True,
    timezone: str = "America/Sao_Paulo"
) -> DataFrame:
    """
    Adiciona colunas para trilha de alterações (auditoria de updates).

    Args:
        df (DataFrame): DataFrame de entrada.
        updated_by (str, opcional): Usuário responsável pela alteração. Default é None.
        add_timestamp (bool): Se True, adiciona coluna de timestamp da alteração. Default é True.
        timezone (str): Fuso horário para o timestamp. Default é "America/Sao_Paulo".

    Returns:
        DataFrame: DataFrame com colunas de trilha de alterações adicionadas.
    """
    result_df = df
    if add_timestamp:
        result_df = result_df.withColumn(
            "sys_updated_at",
            F.from_utc_timestamp(F.current_timestamp(), timezone)
        )
    if updated_by:
        result_df = result_df.withColumn("sys_updated_by", F.lit(updated_by))
    return result_df

def validate_control_columns(
    df: DataFrame,
    required_columns: Optional[List[str]] = None
) -> bool:
    """
    Valida se todas as colunas de auditoria e controle existem no DataFrame.

    Args:
        df (DataFrame): DataFrame a ser validado.
        required_columns (List[str], opcional): Lista de colunas obrigatórias. Default inclui principais colunas de auditoria.

    Raises:
        ValueError: Se houver colunas obrigatórias ausentes.

    Returns:
        bool: True se todas as colunas estiverem presentes.
    """
    required = required_columns or [
        "sys_load_date", "sys_load_timestamp", "sys_user", "sys_batch_id"
    ]
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise ValueError(f"Colunas de auditoria ausentes: {missing}")
    return True

def check_row_duplicates(
    df: DataFrame,
    hash_column: str = "sys_hash_row"
) -> DataFrame:
    """
    Retorna as linhas duplicadas com base no hash da linha (`sys_hash_row`).

    Args:
        df (DataFrame): DataFrame de entrada.
        hash_column (str): Nome da coluna de hash utilizada para identificar duplicidade. Default é "sys_hash_row".

    Returns:
        DataFrame: DataFrame com hashes duplicados e contagem de ocorrências.
    """
    return (
        df.groupBy(hash_column)
          .count()
          .filter(F.col("count") > 1)
    )

def add_metadata_columns(
    df: DataFrame,
    metadata: Dict[str, Any]
) -> DataFrame:
    """
    Adiciona colunas customizadas de metadados ao DataFrame.

    Args:
        df (DataFrame): DataFrame de entrada.
        metadata (Dict[str, Any]): Dicionário contendo nomes e valores de metadados a serem adicionados.

    Returns:
        DataFrame: DataFrame com colunas de metadados adicionadas.
    """
    result_df = df
    for key, value in metadata.items():
        result_df = result_df.withColumn(f"meta_{key}", F.lit(value))
    return result_df
