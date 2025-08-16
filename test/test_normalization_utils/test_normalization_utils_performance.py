"""
Testes de performance para normalization.
"""

import pytest
import time
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from normalization_utils import (
    normalize_strings,
    normalize_column_names,
    safe_string_to_double_spark,
)

@pytest.mark.slow
@pytest.mark.performance
class TestPerformance:
    """Testes de performance para grandes datasets."""

    def test_normalize_strings_large_dataset(self, spark):
        """Performance da normalização em DataFrame grande."""
        data = [Row(text=f"Café com açúcar! LINHA {i}") for i in range(2000)]
        df = spark.createDataFrame(data)
        start_time = time.time()
        result = normalize_strings(df, columns=["text"])
        count = result.count()  # Força execução
        end_time = time.time()
        execution_time = end_time - start_time
        assert count == 2000
        assert execution_time < 30
        print(f"normalize_strings: 2000 registros em {execution_time:.2f}s")

    def test_normalize_column_names_large(self, spark):
        """Performance do renomeador em DataFrame com muitos campos."""
        columns = [f"CólunA {i} - Açúcar!" for i in range(150)]
        row_data = {col: f"valor_{col}" for col in columns}
        df = spark.createDataFrame([row_data])
        start_time = time.time()
        result = normalize_column_names(df)
        end_time = time.time()
        execution_time = end_time - start_time
        assert len(result.columns) == 150
        assert execution_time < 8
        print(f"normalize_column_names: 150 colunas em {execution_time:.2f}s")

    def test_safe_string_to_double_spark_large(self, spark):
        """Performance da conversão de string->double em DataFrame com muitos valores."""
        data = [Row(valor=f"{i},{i%100:02d}") for i in range(5000)]
        df = spark.createDataFrame(data)
        start_time = time.time()
        result = safe_string_to_double_spark(df, columns=["valor"])
        count = result.count()
        end_time = time.time()
        execution_time = end_time - start_time
        assert count == 5000
        assert execution_time < 30
        assert abs(result.agg({"valor": "sum"}).first()[0] - sum([float(f"{i}.{i%100:02d}") for i in range(5000)])) < 10
        print(f"safe_string_to_double_spark: 5000 linhas em {execution_time:.2f}s")


@pytest.mark.benchmark
class TestMemoryUsage:
    """Testes para verificar uso de memória."""

    def test_memory_usage_normalize_strings(self, spark):
        """Verifica vazamento de memória em normalização."""
        import psutil
        import os
        process = psutil.Process(os.getpid())
        initial = process.memory_info().rss / 1024 / 1024
        # Executa vários batches
        for batch in range(5):
            data = [Row(text=f"Linha {i} batch {batch} com açúcar!") for i in range(1000)]
            df = spark.createDataFrame(data)
            result = normalize_strings(df, columns=["text"])
            result.count()
            import gc
            gc.collect()
        final = process.memory_info().rss / 1024 / 1024
        increment = final - initial
        print(f"Memória - Inicial: {initial:.1f}MB, Final: {final:.1f}MB, Incremento: {increment:.1f}MB")
        assert increment < 150  # Pode ajustar se necessário


@pytest.mark.slow
class TestScalability:
    """Testes de escalabilidade."""

    @pytest.mark.parametrize("num_records", [100, 500, 1000, 2000])
    def test_scalability_normalize_strings(self, spark, num_records):
        """Performance da normalização cresce linearmente com tamanho do dataset?"""
        data = [Row(text=f"Áçúcar TESTE {i}...") for i in range(num_records)]
        df = spark.createDataFrame(data)
        start_time = time.time()
        result = normalize_strings(df, columns=["text"])
        count = result.count()
        end_time = time.time()
        execution_time = end_time - start_time
        throughput = num_records / execution_time if execution_time > 0 else float("inf")
        assert count == num_records
        print(f"normalize_strings: {num_records} registros em {execution_time:.2f}s, throughput: {throughput:.0f} rec/s")
        assert throughput > 50

    @pytest.mark.parametrize("num_columns", [10, 50, 100])
    def test_scalability_column_names(self, spark, num_columns):
        """Performance do renomeador cresce linearmente com o número de colunas?"""
        columns = [f"Cól_unA {i}!*" for i in range(num_columns)]
        row_data = {col: f"val_{col}" for col in columns}
        df = spark.createDataFrame([row_data])
        start_time = time.time()
        result = normalize_column_names(df)
        end_time = time.time()
        execution_time = end_time - start_time
        print(f"normalize_column_names: {num_columns} colunas em {execution_time:.2f}s")
        assert execution_time < num_columns / 8  # Arbitrário, pode ajustar


@pytest.mark.stress
class TestStressTests:
    """Testes de stress para identificar limites."""

    @pytest.mark.skip(reason="Stress test - execute manualmente")
    def test_stress_normalize_strings_very_large(self, spark):
        """Stress: normalização de 50.000 linhas"""
        data = [Row(text=f"Stress linha {i}! ÁÇÚCAR!!!") for i in range(50000)]
        df = spark.createDataFrame(data)
        start_time = time.time()
        result = normalize_strings(df, columns=["text"])
        count = result.count()
        end_time = time.time()
        print(f"Stress test 50k: {end_time-start_time:.2f}s")
        assert count == 50000

    def test_stress_many_columns(self, spark):
        """Stress: DataFrame com 500 colunas para renomear"""
        columns = [f"Cól {i}! Áçúcar" for i in range(500)]
        row_data = {col: f"val_{col}" for col in columns}
        df = spark.createDataFrame([row_data])
        start_time = time.time()
        result = normalize_column_names(df)
        end_time = time.time()
        print(f"Stress test 500 colunas: {end_time-start_time:.2f}s")
        assert len(result.columns) == 500

if __name__ == "__main__":
    pytest.main([__file__, "-v"])
