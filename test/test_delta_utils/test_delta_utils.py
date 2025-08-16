import time
import pytest
from delta.tables import DeltaTable

from delta_utils import (
    build_replace_where_clause,
    create_delta_table,
    write_delta_table,
    replace_delta_table,
    merge_delta_table,
    optimize_and_vacuum_table
)

# =========================
#         UNITÁRIOS
# =========================

def test_build_replace_where_clause_examples():
    # string direta
    assert build_replace_where_clause("region = 'BR' AND year = 2024") == "region = 'BR' AND year = 2024"

    # dict simples (igualdade)
    assert build_replace_where_clause({"region": "BR", "year": 2024}) in (
        "region = 'BR' AND year = 2024",
        "year = 2024 AND region = 'BR'",
    )

    # lista -> IN
    out = build_replace_where_clause({"region": ["BR", "US"], "year": 2024})
    assert "region IN ('BR', 'US')" in out and "year = 2024" in out

    # operadores
    out = build_replace_where_clause({
        "date": {">=": "2024-01-01"},
        "score": {"between": [80, 100]},
        "status": {"in": ["active", "pending"]},
        "flag": {"is": "NULL"},
    })
    assert "date >= '2024-01-01'" in out
    assert "score BETWEEN 80 AND 100" in out
    assert "status IN ('active', 'pending')" in out
    assert "flag IS NULL" in out


def test_create_and_replace_partition(spark, df_delta_base, delta_tmpdir):
    """
    Cria a tabela particionada e depois substitui apenas a partição 'A'
    usando replace_delta_table com filtros.
    """
    path = f"{delta_tmpdir}/tabela"
    tbl = "default.tabela_delta1"

    # Cria a tabela completa (particionada)
    create_delta_table(
        spark, df_delta_base, table_full_name=tbl, target_full_path=path, partition_cols=("part",)
    )
    assert DeltaTable.isDeltaTable(spark, path)

    # Garante que vamos substituir 'A' apenas com linhas de 'A'
    df_A = df_delta_base.filter("part = 'A'")
    replace_delta_table(
        spark=spark,
        df=df_A,
        target_full_path=path,
        table_full_name=tbl,
        partition_filters={"part": "A"},
        file_format="delta",
        optimize_after=False,
    )

    dt = DeltaTable.forPath(spark, path)
    total_A = dt.toDF().filter("part = 'A'").count()
    assert total_A == df_A.count()


def test_create_delta_table_new_table(spark, df_delta_base, delta_tmpdir):
    path = f"{delta_tmpdir}/newtbl"
    tbl = "default.tbl_nova"
    create_delta_table(spark, df_delta_base, tbl, path, partition_cols=("part",))
    dt = DeltaTable.forPath(spark, path)
    assert dt.toDF().count() == df_delta_base.count()


def test_write_delta_table_overwrite(spark, df_delta_base, delta_tmpdir):
    """
    Escreve com overwrite (particionado) usando write_delta_table.
    """
    path = f"{delta_tmpdir}/over1"
    tbl = "default.tbl_over1"
    write_delta_table(
        spark=spark,
        df=df_delta_base,
        table_full_name=tbl,
        target_full_path=path,
        arq_format="delta",
        mode="overwrite",
        partition_cols=("part",),
    )
    assert DeltaTable.isDeltaTable(spark, path)
    assert spark.read.format("delta").load(path).count() == df_delta_base.count()


def test_write_delta_table_replace_requires_filter(spark, df_delta_base, delta_tmpdir):
    """
    Modo 'replace' exige replace_where; deve levantar ValueError se ausente.
    """
    path = f"{delta_tmpdir}/nofilter"
    tbl = "default.tbl_nofilter"

    # Primeiro cria a tabela (overwrite)
    write_delta_table(
        spark, df_delta_base, tbl, path, arq_format="delta", mode="overwrite", partition_cols=("part",)
    )

    with pytest.raises(ValueError):
        write_delta_table(
            spark=spark,
            df=df_delta_base,
            table_full_name=tbl,
            target_full_path=path,
            arq_format="delta",
            mode="replace",
            # replace_where ausente
        )

# =========================
#        MERGE CASES
# =========================

def test_merge_delta_table_update(spark, df_delta_base, delta_tmpdir):
    """
    Cria a tabela e depois executa merge para atualizar/inserir.
    """
    path = f"{delta_tmpdir}/merge2"
    tbl = "default.tbl_merge2"

    # Cria a tabela base
    create_delta_table(spark, df_delta_base, tbl, path, partition_cols=("part",))
    assert DeltaTable.isDeltaTable(spark, path)

    # Atualiza valor do id=2
    df_update = spark.createDataFrame([{"id": 2, "part": "A", "valor": 999}])
    merge_delta_table(
        spark=spark,
        df=df_update,
        table_full_name=tbl,
        target_full_path=path,
        merge_cols=("id",),
        optimize_after=False,
    )

    dt = DeltaTable.forPath(spark, path)
    vals = [r.valor for r in dt.toDF().filter("id=2").collect()]
    assert 999 in vals


def test_merge_missing_columns_error(spark, df_delta_base, delta_tmpdir):
    """
    Falha se faltar coluna de chave de merge no DataFrame (Spark deve estourar erro).
    """
    path = f"{delta_tmpdir}/fail1"
    tbl = "default.tbl_fail"

    # cria tabela válida
    create_delta_table(spark, df_delta_base, tbl, path, partition_cols=("part",))

    # DataFrame sem coluna 'id' usada no merge
    df_missing = df_delta_base.drop("id")

    with pytest.raises(Exception):
        merge_delta_table(
            spark=spark,
            df=df_missing,
            table_full_name=tbl,
            target_full_path=path,
            merge_cols=("id",),
        )

# =========================
#        INTEGRAÇÃO
# =========================

def test_delta_integration_pipeline(spark, df_delta_base, delta_tmpdir):
    """
    Pipeline: criação (overwrite), merge, optimize e vacuum.
    """
    path = f"{delta_tmpdir}/pip1"
    tbl = "default.tbl_pip1"

    # 1) overwrite para criar
    write_delta_table(
        spark, df_delta_base, tbl, path, arq_format="delta", mode="overwrite", partition_cols=("part",)
    )
    assert DeltaTable.isDeltaTable(spark, path)

    # 2) merge atualização
    df_upd = spark.createDataFrame([{"id": 3, "part": "B", "valor": 555}])
    merge_delta_table(
        spark, df_upd, tbl, path, merge_cols=("id",)
    )

    # 3) optimize+vacuum
    optimize_and_vacuum_table(spark, tbl, vacuum_retention_hours=200)

    dt = DeltaTable.forPath(spark, path)
    vals = [r.valor for r in dt.toDF().filter("id=3").collect()]
    assert 555 in vals

# =========================
#       PERFORMANCE
# =========================

@pytest.mark.slow
def test_overwrite_delta_performance(spark, delta_tmpdir):
    """
    Teste de performance: sobrescreve 50k linhas com partitioning.
    """
    data = [{"id": i, "part": f"A{i%10}"} for i in range(50000)]
    df = spark.createDataFrame(data)
    path = f"{delta_tmpdir}/perf1"
    tbl = "default.tbl_perf1"
    t0 = time.time()
    write_delta_table(
        spark, df, tbl, path, arq_format="delta", mode="overwrite", partition_cols=("part",)
    )
    count = spark.read.format("delta").load(path).count()
    t1 = time.time()
    assert count == 50000
    assert t1 - t0 < 30
