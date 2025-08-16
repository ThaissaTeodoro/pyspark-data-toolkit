"""
Testes de performance para json_utils.
"""

import pytest
import time
import json
from unittest.mock import patch
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType
import pyspark.sql.functions as F

from json_utils import (
    extract_json_fields,
    flatten_json_columns,
    create_json_field_extractor_udf,
    infer_json_schema
)

@pytest.mark.slow
@pytest.mark.performance
class TestPerformance:
    """Testes de performance para operações com grandes datasets."""
    
    def test_extract_json_fields_large_dataset(self, large_dataset, json_mappings_basic):
        """Testa performance da extração em dataset grande."""
        start_time = time.time()
        
        result = extract_json_fields(large_dataset, json_mappings_basic)
        count = result.count()  # Força a execução lazy
        
        end_time = time.time()
        execution_time = end_time - start_time
        
        assert count == 1000
        assert execution_time < 30  # Deve completar em menos de 30 segundos
        print(f"Extração de 1000 registros: {execution_time:.2f}s")
    
    def test_flatten_performance_deep_nesting(self, spark):
        """Testa performance do flattening com estruturas profundamente aninhadas."""
        # Cria estrutura com 5 níveis de aninhamento
        data = []
        for i in range(100):
            nested_obj = {
                "level1": {
                    "level2": {
                        "level3": {
                            "level4": {
                                "level5": {
                                    "value": f"deep_value_{i}",
                                    "id": i
                                }
                            }
                        }
                    }
                }
            }
            data.append((json.dumps(nested_obj),))
        
        df = spark.createDataFrame(data, ["json_data"])
        df_struct = infer_json_schema(df, "json_data")
        
        start_time = time.time()
        result = flatten_json_columns(df_struct)
        count = result.count()
        end_time = time.time()
        
        execution_time = end_time - start_time
        assert count == 100
        assert execution_time < 15  # Deve completar em menos de 15 segundos
        print(f"Flattening de 100 registros aninhados: {execution_time:.2f}s")
    
    def test_udf_performance_large_lists(self, spark):
        """Testa performance da UDF com listas grandes."""
        # Cria listas grandes de JSONs
        data = []
        for i in range(100):
            json_list = [{"id": j, "name": f"item_{j}"} for j in range(100)]  # 100 itens por lista
            data.append((json_list,))
        
        df = spark.createDataFrame(data, ["json_list"])
        extractor_udf = create_json_field_extractor_udf("name")
        
        start_time = time.time()
        result = df.withColumn("names", extractor_udf(F.col("json_list")))
        count = result.count()
        end_time = time.time()
        
        execution_time = end_time - start_time
        assert count == 100
        assert execution_time < 20  # Deve completar em menos de 20 segundos
        print(f"UDF com 10000 itens JSON: {execution_time:.2f}s")
    
    def test_schema_inference_performance(self, spark):
        """Testa performance da inferência de schema."""
        # Cria JSONs com estruturas variadas
        data = []
        for i in range(500):
            json_obj = {
                "common_field": f"value_{i}",
                f"dynamic_field_{i % 10}": f"dynamic_value_{i}",
                "nested": {
                    "sub_field": i,
                    f"sub_dynamic_{i % 5}": f"sub_value_{i}"
                }
            }
            data.append((json.dumps(json_obj),))
        
        df = spark.createDataFrame(data, ["json_data"])
        
        start_time = time.time()
        result = infer_json_schema(df, "json_data")
        count = result.count()
        end_time = time.time()
        
        execution_time = end_time - start_time
        assert count == 500
        assert execution_time < 25  # Deve completar em menos de 25 segundos
        print(f"Inferência de schema para 500 registros: {execution_time:.2f}s")


@pytest.mark.benchmark
class TestMemoryUsage:
    """Testes para verificar uso de memória."""
    
    def test_memory_usage_large_extraction(self, spark):
        """Verifica se não há vazamentos de memória em extrações grandes."""
        import psutil
        import os
        
        process = psutil.Process(os.getpid())
        initial_memory = process.memory_info().rss / 1024 / 1024  # MB
        
        # Processa múltiplos batches
        for batch in range(5):
            data = []
            for i in range(200):
                json_obj = {"id": i + (batch * 200), "data": f"batch_{batch}_item_{i}"}
                data.append((json.dumps(json_obj),))
            
            df = spark.createDataFrame(data, ["json_data"])
            mappings = [{
                "column_origem": "json_data",
                "column_destinations": [
                    {"alias_name": "extracted_id", "path_key": "$.id", "data_type": "int"},
                    {"alias_name": "extracted_data", "path_key": "$.data", "data_type": "string"}
                ]
            }]
            
            result = extract_json_fields(df, mappings)
            result.count()  # Força execução
            
            # Força garbage collection
            import gc
            gc.collect()
        
        final_memory = process.memory_info().rss / 1024 / 1024  # MB
        memory_increase = final_memory - initial_memory
        
        print(f"Uso de memória - Inicial: {initial_memory:.1f}MB, Final: {final_memory:.1f}MB")
        print(f"Incremento: {memory_increase:.1f}MB")
        
        # Não deve aumentar mais que 200MB (ajuste conforme necessário)
        assert memory_increase < 200


@pytest.mark.slow
class TestScalability:
    """Testes de escalabilidade."""
    
    @pytest.mark.parametrize("num_records", [100, 500, 1000])
    def test_scalability_extraction(self, spark, num_records):
        """Testa como a performance escala com o número de registros."""
        data = []
        for i in range(num_records):
            json_obj = {
                "id": i,
                "name": f"Record_{i}",
                "value": i * 1.5,
                "active": i % 2 == 0
            }
            data.append((json.dumps(json_obj),))
        
        df = spark.createDataFrame(data, ["json_data"])
        mappings = [{
            "column_origem": "json_data",
            "column_destinations": [
                {"alias_name": "id", "path_key": "$.id", "data_type": "int"},
                {"alias_name": "name", "path_key": "$.name", "data_type": "string"},
                {"alias_name": "value", "path_key": "$.value", "data_type": "double"},
                {"alias_name": "active", "path_key": "$.active", "data_type": "boolean"}
            ]
        }]
        
        start_time = time.time()
        result = extract_json_fields(df, mappings)
        count = result.count()
        end_time = time.time()
        
        execution_time = end_time - start_time
        throughput = num_records / execution_time if execution_time > 0 else float('inf')
        
        assert count == num_records
        print(f"Registros: {num_records}, Tempo: {execution_time:.2f}s, Throughput: {throughput:.0f} rec/s")
        
        # Verifica se a throughput não degrada dramaticamente
        expected_min_throughput = 50  # registros por segundo mínimo
        assert throughput >= expected_min_throughput
    
    @pytest.mark.parametrize("nesting_levels", [2, 3, 4])
    def test_scalability_flattening(self, spark, nesting_levels):
        """Testa escalabilidade do flattening com diferentes níveis de aninhamento."""
        def create_nested_dict(levels, value):
            if levels == 1:
                return {"value": value}
            return {"level": create_nested_dict(levels - 1, value)}
        
        data = []
        for i in range(100):
            nested_obj = create_nested_dict(nesting_levels, f"value_{i}")
            data.append((json.dumps(nested_obj),))
        
        df = spark.createDataFrame(data, ["json_data"])
        df_struct = infer_json_schema(df, "json_data")
        
        start_time = time.time()
        result = flatten_json_columns(df_struct)
        count = result.count()
        end_time = time.time()
        
        execution_time = end_time - start_time
        
        assert count == 100
        print(f"Níveis: {nesting_levels}, Tempo: {execution_time:.2f}s")
        
        # Tempo deve ser razoável mesmo com mais níveis
        max_expected_time = nesting_levels * 5  # 5 segundos por nível máximo
        assert execution_time < max_expected_time


@pytest.mark.stress
class TestStressTests:
    """Testes de stress para identificar limites."""
    
    @pytest.mark.skip(reason="Teste muito pesado - executar manualmente quando necessário")
    def test_stress_very_large_dataset(self, spark):
        """Teste de stress com dataset muito grande."""
        # 10.000 registros - só execute se necessário
        data = []
        for i in range(10000):
            json_obj = {
                "id": i,
                "data": f"data_{i}" * 10,  # Strings maiores
                "metadata": {"created": f"2023-01-{(i % 28) + 1:02d}", "batch": i // 1000}
            }
            data.append((json.dumps(json_obj),))
        
        df = spark.createDataFrame(data, ["json_data"])
        mappings = [{
            "column_origem": "json_data",
            "column_destinations": [
                {"alias_name": "id", "path_key": "$.id", "data_type": "int"},
                {"alias_name": "data", "path_key": "$.data", "data_type": "string"},
                {"alias_name": "created", "path_key": "$.metadata.created", "data_type": "string"}
            ]
        }]
        
        start_time = time.time()
        result = extract_json_fields(df, mappings)
        count = result.count()
        end_time = time.time()
        
        assert count == 10000
        print(f"Stress test com 10k registros: {end_time - start_time:.2f}s")
    
    def test_stress_many_fields_extraction(self, spark):
        """Testa extração de muitos campos simultaneamente."""
        # JSON com muitos campos
        json_obj = {f"field_{i}": f"value_{i}" for i in range(50)}
        data = [(json.dumps(json_obj),)] * 100
        
        df = spark.createDataFrame(data, ["json_data"])
        
        # Mapeia todos os 50 campos
        mappings = [{
            "column_origem": "json_data",
            "column_destinations": [
                {"alias_name": f"extracted_field_{i}", "path_key": f"$.field_{i}", "data_type": "string"}
                for i in range(50)
            ]
        }]
        
        start_time = time.time()
        result = extract_json_fields(df, mappings)
        count = result.count()
        end_time = time.time()
        
        assert count == 100
        assert len(result.columns) == 51  # 50 extraídos + 1 original
        print(f"Extração de 50 campos: {end_time - start_time:.2f}s")