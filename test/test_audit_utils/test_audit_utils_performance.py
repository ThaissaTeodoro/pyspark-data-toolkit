import pytest
import time
from pyspark.sql import Row
from audit_utils import add_control_columns, check_row_duplicates

@pytest.mark.slow
def test_add_control_columns_performance(spark):
    """Testa performance para adicionar colunas de auditoria em grande volume"""
    data = [Row(id=i, nome=f"Pessoa{i}", valor=float(i)) for i in range(5000)]
    df = spark.createDataFrame(data)
    start = time.time()
    df2 = add_control_columns(df, source_system="ERP", add_hash=True)
    count = df2.count()
    duration = time.time() - start
    assert count == 5000
    assert duration < 25  # ajuste conforme necessário
    print(f"Audit cols em {count} linhas: {duration:.2f}s")

@pytest.mark.slow
def test_check_row_duplicates_performance(spark):
    """Testa detecção de duplicidade em DF grande"""
    data = [Row(valor=f"X{i%100}") for i in range(10000)]
    df = spark.createDataFrame(data)
    df2 = add_control_columns(df, add_hash=True, lst_hash_columns=["valor"])
    start = time.time()
    dups = check_row_duplicates(df2).count()
    duration = time.time() - start
    assert dups > 0
    assert duration < 20
    print(f"Detecção duplicidade em 10k linhas: {duration:.2f}s")
