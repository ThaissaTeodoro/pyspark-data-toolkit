from typing import List, Union
from functools import reduce
from pyspark.sql import DataFrame, functions as F

__all__ = [
    "union_all_with_schema",
    "union_all",
]

def union_all_with_schema(df_list: List[DataFrame]) -> DataFrame:
    """Une múltiplos DataFrames Spark alinhando todas as colunas.

    Garante que todas as colunas presentes em qualquer DataFrame sejam incluídas,
    preenchendo com NULL as colunas ausentes antes de aplicar unionByName.

    Args:
        df_list (List[DataFrame]): Lista de DataFrames a unir.

    Returns:
        DataFrame: DataFrame resultante da união de todos os DataFrames em `df_list`.

    Raises:
        ValueError: Se `df_list` estiver vazio.
    """
    if not df_list:
        raise ValueError("A lista de DataFrames para union_all_with_schema não pode ser vazia.")

    # Coleta todas as colunas
    cols = list({col for df in df_list for col in df.columns})

    # Alinha cada DataFrame para conter todas as colunas
    aligned = [
        df.select(
            *[F.col(c) if c in df.columns else F.lit(None).alias(c) for c in cols]
        )
        for df in df_list
    ]

    # Une todos via unionByName
    return reduce(lambda a, b: a.unionByName(b), aligned)


def union_all(items: List[Union[DataFrame, dict, list]]) -> Union[DataFrame, list]:
    """Faz união de múltiplos itens, seja DataFrames Spark ou objetos JSON (dict/list).

    Se todos os itens forem DataFrames, utiliza `union_all_with_schema` para uni-los.
    Se todos os itens forem dict ou list, concatena-os em uma única lista de dicts.
    Caso misture tipos, lança erro.

    Args:
        items (List[Union[DataFrame, dict, list]]): Itens a unir.

    Returns:
        DataFrame: União de DataFrames, se todos os itens forem DataFrame.
        list: Lista concatenada de dicts, se todos os itens forem dict/list.

    Raises:
        ValueError: Se `items` estiver vazio ou conter tipos mistos.
    """
    if not items:
        raise ValueError("Nenhum item passado para union_all")

    # Caso JSONs (dict ou list)
    if all(isinstance(x, (dict, list)) for x in items):
        result: list = []
        for x in items:
            if isinstance(x, dict):
                result.append(x)
            else:  # list
                result.extend(x)
        return result

    # Caso DataFrames Spark
    if all(isinstance(x, DataFrame) for x in items):
        return union_all_with_schema(items)  # type: ignore

    raise ValueError("Os itens devem ser todos DataFrames Spark OU todos JSON (dict/list)")
