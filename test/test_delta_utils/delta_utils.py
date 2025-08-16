from pyspark.sql import DataFrame, SparkSession
from delta.tables import DeltaTable
from typing import Dict, Tuple, List, Any, Optional
import logging
from logging_utils import configure_basic_logging

__all__ = [
    "optimize_and_vacuum_table",
    "write_or_replace_delta_table",
    "merge_or_create_delta_table",
    "overwrite_delta_table_partitions",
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

def optimize_and_vacuum_table(
    spark: SparkSession,
    table_name: str,
    vacuum_retention_hours: int = 168
) -> None:
    """Executa OPTIMIZE e VACUUM em uma tabela Delta.

    Args:
        spark (SparkSession): Sessão Spark.
        table_name (str): Nome completo da tabela Delta.
        vacuum_retention_hours (int): Horas de retenção para VACUUM. Defaults to 168.
    """
    spark.sql(f"OPTIMIZE {table_name}")
    spark.sql(f"VACUUM {table_name} RETAIN {vacuum_retention_hours} HOURS")


def write_or_replace_delta_table(
    spark: SparkSession,
    df_with_partition_cols: DataFrame,
    target_full_path: str,
    table_full_name: str,
    arq_format: str,
    partition_cols: List[str],
    partition_filters: Dict[str, Any],
    logger: Optional[logging.Logger] = None
) -> None:
    """Escreve ou substitui dados em uma tabela Delta usando replaceWhere.

    Args:
        spark (SparkSession): Sessão Spark.
        df_with_partition_cols (DataFrame): DataFrame contendo colunas de partição.
        target_full_path (str): Caminho completo no filesystem para a tabela Delta.
        table_full_name (str): Nome completo da tabela no metastore.
        arq_format (str): Formato de escrita (ex: "delta").
        partition_cols (List[str]): Lista de colunas de partição.
        partition_filters (Dict[str, Any]): Filtros para replaceWhere, por coluna.
        logger (logging.Logger, optional): Logger para auditoria. Se None, usa get_logger().
    """
    logger = logger or get_logger()

    clauses: List[str] = []
    for col in partition_cols:
        v = partition_filters[col]
        if isinstance(v, list):
            for cond in v:
                clauses.append(f"{col} {cond['op']} {repr(cond['value'])}")
        elif isinstance(v, dict) and "op" in v:
            clauses.append(f"{col} {v['op']} {repr(v['value'])}")
        else:
            clauses.append(f"{col} = {repr(v)}")

    replace_where = " AND ".join(clauses)
    logger.info(f"replaceWhere gerado: {replace_where}")

    if DeltaTable.isDeltaTable(spark, target_full_path):
        logger.info(f"Writing on existing table: {table_full_name}")
        (df_with_partition_cols.write
            .format(arq_format)
            .mode("overwrite")
            .option("replaceWhere", replace_where)
            .option("path", target_full_path)
            .saveAsTable(table_full_name)
        )
    else:
        logger.info(f"Creating new table: {table_full_name}")
        (df_with_partition_cols.write
            .format(arq_format)
            .mode("overwrite")
            .partitionBy(*partition_cols)
            .option("mergeSchema", "true")
            .option("path", target_full_path)
            .saveAsTable(table_full_name)
        )
        spark.sql(f"""
            ALTER TABLE {table_full_name}
            SET TBLPROPERTIES (
              'delta.autoOptimize.optimizeWrite' = 'true',
              'delta.autoOptimize.autoCompact'  = 'true'
            )
        """)


def merge_or_create_delta_table(
    spark: SparkSession,
    df_with_partitions: DataFrame,
    target_path: str,
    table_name: str,
    partition_cols: Tuple[str, ...],
    natural_keys: List[str] = ["id"],
    logger: Optional[logging.Logger] = None,
    optimize_after: bool = False,
    vacuum_after: bool = False
) -> None:
    """Atualiza (merge) ou cria uma tabela Delta, com opções de OPTIMIZE e VACUUM.

    Args:
        spark (SparkSession): Sessão Spark.
        df_with_partitions (DataFrame): DataFrame contendo colunas de partição e chaves naturais.
        target_path (str): Caminho no filesystem para a tabela Delta.
        table_name (str): Nome da tabela no metastore.
        partition_cols (Tuple[str, ...]): Colunas de partição.
        natural_keys (List[str], optional): Chaves de negócio para merge. Defaults to ["id"].
        logger (logging.Logger, optional): Logger para auditoria. Se None, usa get_logger().
        optimize_after (bool): Se True, executa OPTIMIZE após merge. Defaults to False.
        vacuum_after (bool): Se True, executa VACUUM após merge. Defaults to False.

    Raises:
        ValueError: Se faltarem colunas obrigatórias no DataFrame.
    """
    logger = logger or get_logger()

    required_cols = set(partition_cols) | set(natural_keys)
    missing = required_cols - set(df_with_partitions.columns)
    if missing:
        msg = f"DataFrame está faltando colunas obrigatórias: {missing}"
        logger.error(msg)
        raise ValueError(msg)

    count = df_with_partitions.count()
    logger.info(f"Preparando merge com {count} registros na tabela {table_name}")

    try:
        if DeltaTable.isDeltaTable(spark, target_path):
            logger.info(f"Merging into existing table: {table_name}")
            delta_tbl = DeltaTable.forPath(spark, target_path)
            all_keys = list(partition_cols) + natural_keys
            match_cond = " AND ".join([f"target.{c} = source.{c}" for c in all_keys])

            (delta_tbl.alias("target")
               .merge(
                   source=df_with_partitions.alias("source"),
                   condition=match_cond
               )
               .whenMatchedUpdateAll()
               .whenNotMatchedInsertAll()
               .execute()
            )
            logger.info("Merge concluído com sucesso.")
        else:
            logger.info(f"Creating new Delta table: {table_name}")
            (df_with_partitions.write
               .format("delta")
               .mode("overwrite")
               .partitionBy(*partition_cols)
               .option("mergeSchema", "true")
               .option("path", target_path)
               .saveAsTable(table_name)
            )
            spark.sql(f"""
              ALTER TABLE {table_name}
              SET TBLPROPERTIES (
                'delta.autoOptimize.optimizeWrite' = 'true',
                'delta.autoOptimize.autoCompact'  = 'true'
              )
            """)
            logger.info("Tabela criada e otimizações habilitadas.")

        if optimize_after:
            logger.info(f"Executando OPTIMIZE na tabela {table_name}")
            spark.sql(f"OPTIMIZE {table_name}")
        if vacuum_after:
            optimize_and_vacuum_table(spark, table_name)
    except Exception as e:
        logger.error(f"Falha no merge/criação: {e}", exc_info=True)
        raise


def overwrite_delta_table_partitions(
    spark: SparkSession,
    df: DataFrame,
    path: str,
    table_name: str,
    partition_cols: Tuple[str, ...],
    logger: Optional[logging.Logger] = None
) -> None:
    """Sobrescreve partições de uma tabela Delta com os dados fornecidos.

    Args:
        spark (SparkSession): Sessão Spark.
        df (DataFrame): DataFrame a ser escrito.
        path (str): Caminho no filesystem da tabela Delta.
        table_name (str): Nome da tabela no metastore.
        partition_cols (Tuple[str, ...]): Colunas de partição.
        logger (logging.Logger, optional): Logger para auditoria. Se None, usa get_logger().
    """
    logger = logger or get_logger()
    logger.info(f"Upsert simples na tabela {table_name}")

    (df.write
       .format("delta")
       .mode("overwrite")
       .partitionBy(*partition_cols)
       .option("mergeSchema", "true")
       .option("path", path)
       .saveAsTable(table_name)
    )

    spark.sql(f"""
      ALTER TABLE {table_name}
      SET TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'  = 'true'
      )
    """)
