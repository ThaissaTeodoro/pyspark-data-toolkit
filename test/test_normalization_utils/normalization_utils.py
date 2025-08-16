from typing import List, Union, Optional
from pyspark.sql import DataFrame, functions as F
import re
import logging
import unicodedata
import collections
from logging_utils import configure_basic_logging
from pyspark.sql.types import StringType


__all__ = [
    "get_logger",
    "normalize_strings",
    "normalize_column_names",
    "safe_string_to_double_spark",
    "fill_null_values"
]


def get_logger() -> logging.Logger:
    """Inicializa e retorna um logger configurado para escrita em arquivo.

    Returns:
        logging.Logger: Logger configurado com rotação de arquivos.
    """
    return configure_basic_logging()


def remove_accents_udf():
    """Cria UDF para remover acentos usando unicodedata"""
    def _remove_accents(text):
        if text is None or text == "":
            return text
        # Normaliza para NFD (decompõe caracteres acentuados)
        nfd = unicodedata.normalize('NFD', text)
        # Remove caracteres de combinação (acentos)
        without_accents = ''.join(char for char in nfd if unicodedata.category(char) != 'Mn')
        return without_accents
    
    return F.udf(_remove_accents, StringType())


def normalize_strings(
    df: DataFrame,
    columns: List[str],
    new_suffix: str = "_norm",
    logger: Optional[logging.Logger] = None
) -> DataFrame:
    """Remove acentos, pontuação, espaços duplicados e converte para minúsculas em colunas string.

    Cria novas colunas com o sufixo especificado contendo os valores normalizados.

    Args:
        df (DataFrame): DataFrame de entrada.
        columns (List[str]): Lista de colunas a normalizar.
        new_suffix (str): Sufixo para as colunas normalizadas. Defaults to "_norm".
        logger (logging.Logger, optional): Logger para auditoria. Se None, é criado via get_logger().

    Raises:
        ValueError: Se alguma coluna em `columns` não existir no DataFrame.

    Returns:
        DataFrame: DataFrame com colunas normalizadas adicionadas.
    """
    log = logger or get_logger()
    
    # Verifica se todas as colunas existem
    for col in columns:
        if col not in df.columns:
            raise ValueError(f"Coluna '{col}' não existe no DataFrame.")
    
    # Cria UDF para remoção de acentos
    remove_accents_func = remove_accents_udf()
    
    result_df = df
    for col in columns:
        # Pipeline de normalização: trim -> remove acentos -> lowercase -> remove pontuação -> normaliza espaços
        cleaned = (
            F.when(F.col(col).isNull(), None)
            .when(F.col(col) == "", None)  # Strings vazias viram None
            .otherwise(
                F.regexp_replace(
                    F.regexp_replace(
                        F.lower(
                            remove_accents_func(
                                F.trim(F.col(col).cast("string"))
                            )
                        ),
                        r'[^\w\s]', ''  # remove pontuação
                    ),
                    r'\s+', ' '  # normaliza espaços múltiplos
                )
            )
        )
        out_col = f"{col}{new_suffix}"
        result_df = result_df.withColumn(out_col, cleaned)
        log.info(f"normalize_strings: coluna '{col}' normalizada para '{out_col}'")
    
    return result_df

def normalize_column_names(df: DataFrame) -> DataFrame:
    """Normaliza nomes de colunas removendo acentos e substituindo caracteres especiais por '_'.

    Args:
        df (DataFrame): DataFrame de entrada.

    Returns:
        DataFrame: DataFrame com nomes de colunas normalizados.
    """

    temp_names = [f"tmp_col_{i}" for i in range(len(df.columns))]
    df_temp = df.toDF(*temp_names)
    
    # Agora gere os nomes normalizados, únicos de verdade
    import unicodedata, re, collections

    def remove_accents(text):
        nfd = unicodedata.normalize('NFD', text)
        return ''.join(char for char in nfd if unicodedata.category(char) != 'Mn')

    base_names = []
    for old_name in df.columns:
        new_name = remove_accents(old_name)
        new_name = re.sub(r'[^0-9a-zA-Z_]', '_', new_name.lower())
        base_names.append(new_name)
    # Garante nomes finais únicos
    name_count = collections.defaultdict(int)
    final_names = []
    for base_name in base_names:
        name_count[base_name] += 1
        if name_count[base_name] == 1:
            final_names.append(base_name)
        else:
            final_names.append(f"{base_name}_{name_count[base_name]}")

    # Associe temp_names aos nomes finais
    cols_aliased = [F.col(tmp).alias(new) for tmp, new in zip(temp_names, final_names)]

    return df_temp.select(*cols_aliased)

def safe_string_to_double_spark(
    df: DataFrame,
    columns: Union[str, List[str]] = None,
    return_none_if_error: bool = True
) -> DataFrame:
    """Converte colunas de string com números para double de forma robusta.

    Remove caracteres não numéricos, trata diferentes formatos (vírgula/ponto decimal),
    e converte para double. Em caso de falha na conversão, retorna None ou 0.0.

    Args:
        df (DataFrame): DataFrame de entrada.
        columns (str or List[str], optional): Nome ou lista de nomes de colunas a converter.
            Se None, converte todas as colunas do DataFrame. Defaults to None.
        return_none_if_error (bool): Se True, substitui valores inválidos por None;
            caso contrário, por 0.0. Defaults to True.

    Returns:
        DataFrame: DataFrame com as colunas convertidas para double.
    """
    if columns is None:
        cols = df.columns
    elif isinstance(columns, str):
        cols = [columns]
    else:
        cols = columns

    existing_cols = [col_name for col_name in cols if col_name in df.columns]
    result_df = df
    error_value = None if return_none_if_error else F.lit(0.0)

    for col_name in existing_cols:
        col_ref = F.col(col_name)
        cleaned_expr = (
            F.when(col_ref.isNull(), None)
            .when(col_ref == "", error_value)
            # Caso 1: Formato brasileiro - milhar e vírgula decimal ("1.234,56")
            .when(
                col_ref.rlike(r'^\s*-?\d{1,3}(\.\d{3})*,\d+\s*$'),
                F.regexp_replace(
                    F.regexp_replace(col_ref, r"\.", ""),
                    ",", "."
                ).cast("double")
            )
            # Caso 2: Formato brasileiro simples - vírgula decimal ("123,45")
            .when(
                col_ref.rlike(r'^\s*-?\d+,\d+\s*$'),
                F.regexp_replace(col_ref, ",", ".").cast("double")
            )
            # Caso 3: Formato americano com separador de milhares ("1,234.56")
            .when(
                col_ref.rlike(r'^\s*-?\d{1,3}(,\d{3})*\.\d+\s*$'),
                F.regexp_replace(col_ref, ",", "").cast("double")
            )
            # Caso 4: Números simples (inteiros ou decimais com ponto)
            .when(
                col_ref.rlike(r'^\s*-?\d+\.?\d*\s*$'),
                col_ref.cast("double")
            )
            # Caso 5: Tentativa genérica
            .otherwise(
                F.when(
                    F.regexp_replace(F.regexp_replace(col_ref, r"[^\d,.-]", ""), ",", ".").cast("double").isNotNull(),
                    F.regexp_replace(F.regexp_replace(col_ref, r"[^\d,.-]", ""), ",", ".").cast("double")
                ).otherwise(error_value)
            )
        )
        result_df = result_df.withColumn(col_name, cleaned_expr)
    return result_df


def fill_null_values(
    df: DataFrame,
    columns: Union[str, List[str]],
    fill_value: Union[str, int, float, bool],
    logger: Optional[logging.Logger] = None
) -> DataFrame:
    """Substitui valores null, NaN e outros valores especiais por um valor específico.
    
    Trata diferentes tipos de valores "vazios" ou inválidos:
    - NULL/None
    - NaN (Not a Number) 
    - Strings vazias ("")
    - Strings com apenas espaços em branco
    - Valores específicos como "null", "NULL", "N/A", "n/a", "NaN", etc.
    
    Args:
        df (DataFrame): DataFrame de entrada.
        columns (str or List[str]): Nome ou lista de nomes de colunas para tratar.
        fill_value (str, int, float, bool): Valor para substituir os casos null/NaN.
        logger (logging.Logger, optional): Logger para auditoria. Se None, é criado via get_logger().
        
    Returns:
        DataFrame: DataFrame com valores null/NaN substituídos.
        
    Raises:
        ValueError: Se alguma coluna especificada não existir no DataFrame.
        
    Examples:
        >>> # Substitui nulls por string vazia
        >>> df_clean = fill_null_values(df, ["nome", "email"], "")
        
        >>> # Substitui nulls por zero em colunas numéricas
        >>> df_clean = fill_null_values(df, ["idade", "salario"], 0)
        
        >>> # Substitui nulls por valor padrão em todas as colunas string
        >>> string_cols = [col for col, dtype in df.dtypes if dtype == 'string']
        >>> df_clean = fill_null_values(df, string_cols, "N/A")
    """
    log = logger or get_logger()
    
    # Normaliza entrada de colunas
    if isinstance(columns, str):
        cols = [columns]
    else:
        cols = columns
    
    # Verifica se todas as colunas existem
    missing_cols = [col_name for col_name in cols if col_name not in df.columns]
    if missing_cols:
        raise ValueError(f"Colunas não encontradas no DataFrame: {missing_cols}")
    
    result_df = df
    
    # Lista de valores que devem ser considerados como "null" ou inválidos
    null_like_values = [
        "null", "NULL", "Null", 
        "n/a", "N/A", "n.a.", "N.A.",
        "nan", "NaN", "NAN",
        "none", "None", "NONE",
        "#N/A", "#NULL!", "#DIV/0!",  # Valores do Excel
        "", "  ", "   "  # Strings vazias e com espaços
    ]
    
    for col_name in cols:
        col_ref = F.col(col_name)
        
        # Constrói a condição para identificar valores "null-like"
        null_condition = col_ref.isNull() | F.isnan(col_ref)
        
        # Adiciona condições para strings vazias e valores especiais
        for null_val in null_like_values:
            null_condition = null_condition | (F.trim(col_ref) == null_val)
        
        # Aplica a substituição
        filled_col = F.when(null_condition, F.lit(fill_value)).otherwise(col_ref)
        
        result_df = result_df.withColumn(col_name, filled_col)
        log.info(f"fill_null_values: coluna '{col_name}' - valores null/NaN substituídos por '{fill_value}'")
    
    return result_df


def fill_null_values_advanced(
    df: DataFrame,
    column_fill_map: dict,
    logger: Optional[logging.Logger] = None
) -> DataFrame:
    """Versão avançada que permite valores de preenchimento diferentes para cada coluna.
    
    Args:
        df (DataFrame): DataFrame de entrada.
        column_fill_map (dict): Dicionário mapeando nome da coluna -> valor de preenchimento.
            Exemplo: {"nome": "Desconhecido", "idade": 0, "ativo": False}
        logger (logging.Logger, optional): Logger para auditoria.
        
    Returns:
        DataFrame: DataFrame com valores null/NaN substituídos conforme mapeamento.
        
    Examples:
        >>> # Diferentes valores para diferentes colunas
        >>> fill_map = {
        ...     "nome": "Nome não informado",
        ...     "idade": 0,
        ...     "salario": 0.0,
        ...     "ativo": False
        ... }
        >>> df_clean = fill_null_values_advanced(df, fill_map)
    """
    log = logger or get_logger()
    
    # Verifica se todas as colunas existem
    missing_cols = [col_name for col_name in column_fill_map.keys() if col_name not in df.columns]
    if missing_cols:
        raise ValueError(f"Colunas não encontradas no DataFrame: {missing_cols}")
    
    result_df = df
    
    for col_name, fill_value in column_fill_map.items():
        result_df = fill_null_values(result_df, [col_name], fill_value, logger=log)
    
    log.info(f"fill_null_values_advanced: processadas {len(column_fill_map)} colunas")
    return result_df