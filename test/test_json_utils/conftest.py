"""
Configurações compartilhadas para todos os testes do pytest.
"""

import pytest
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, BooleanType, DoubleType


def pytest_configure(config):
    """Configuração global do pytest."""
    # Configurações do Spark para testes
    os.environ.setdefault('PYSPARK_PYTHON', sys.executable)
    os.environ.setdefault('PYSPARK_DRIVER_PYTHON', sys.executable)
    
    # Configurações para evitar warnings desnecessários
    os.environ.setdefault('PYTHONWARNINGS', 'ignore::UserWarning')
    
    # Marcadores customizados
    config.addinivalue_line("markers", "unit: marca testes unitários")
    config.addinivalue_line("markers", "integration: marca testes de integração")
    config.addinivalue_line("markers", "slow: marca testes que demoram para executar")
    config.addinivalue_line("markers", "spark: marca testes que requerem SparkSession")


@pytest.fixture(scope="session")
def spark_session():
    """
    Fixture de sessão para SparkSession.
    Reutilizada em todos os testes para melhor performance.
    """
    spark = SparkSession.builder \
        .appName("JsonUtilsTestSuite") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "false") \
        .getOrCreate()
    
    # Configura nível de log para reduzir ruído nos testes
    spark.sparkContext.setLogLevel("WARN")
    
    yield spark
    
    spark.stop()


@pytest.fixture
def spark(spark_session):
    """Alias para spark_session para compatibilidade."""
    return spark_session


@pytest.fixture
def sample_data():
    """Dados de exemplo reutilizáveis."""
    return [
        ('{"name": "João", "age": 30, "active": true, "salary": 5000.50, "hire_date": "2020-01-15"}',),
        ('{"name": "Maria", "age": 25, "active": false, "salary": 4500.75, "hire_date": "2021-03-20"}',),
        ('{"name": "Pedro", "age": null, "active": true, "salary": null, "hire_date": "2019-12-01"}',),
        ('{"invalid": "json_missing_fields"}',),
        (None,),
        ('',)
    ]


@pytest.fixture
def complex_json_data():
    """Dados JSON complexos para testes avançados."""
    return [
        ('{"user": {"profile": {"name": "João", "age": 30}, "preferences": {"theme": "dark", "lang": "pt"}}}',),
        ('{"user": {"profile": {"name": "Maria", "age": 25}, "preferences": {"theme": "light", "lang": "en"}}}',),
        ('{"user": {"profile": {"name": "Pedro"}, "preferences": {"theme": "auto"}}}',),
    ]


@pytest.fixture 
def large_dataset(spark):
    """Dataset grande para testes de performance."""
    import json
    
    # Gera 1000 registros de teste
    data = []
    for i in range(1000):
        json_obj = {
            "id": i,
            "name": f"User_{i}",
            "age": 20 + (i % 50),
            "active": i % 2 == 0,
            "salary": 3000 + (i * 10),
            "department": f"Dept_{i % 10}",
            "hire_date": f"202{i % 5}-{(i % 12) + 1:02d}-{(i % 28) + 1:02d}",
            "metadata": {
                "created_by": f"admin_{i % 5}",
                "tags": [f"tag_{j}" for j in range(i % 5)],
                "score": round((i * 0.1) % 100, 2)
            }
        }
        data.append((json.dumps(json_obj),))
    
    schema = StructType([StructField("json_data", StringType(), True)])
    return spark.createDataFrame(data, schema)


@pytest.fixture
def nested_struct_schema():
    """Schema para estruturas aninhadas."""
    endereco_schema = StructType([
        StructField("rua", StringType(), True),
        StructField("numero", IntegerType(), True),
        StructField("cidade", StringType(), True)
    ])
    
    telefone_schema = StructType([
        StructField("fixo", StringType(), True),
        StructField("celular", StringType(), True)
    ])
    
    contato_schema = StructType([
        StructField("endereco", endereco_schema, True),
        StructField("telefone", telefone_schema, True)
    ])
    
    return StructType([
        StructField("nome", StringType(), True),
        StructField("idade", IntegerType(), True),
        StructField("contato", contato_schema, True)
    ])


@pytest.fixture
def json_mappings_basic():
    """Mapeamentos JSON básicos para testes."""
    return [{
        "column_origem": "json_data",
        "column_destinations": [
            {"alias_name": "nome", "path_key": "$.name", "data_type": "string"},
            {"alias_name": "idade", "path_key": "$.age", "data_type": "int"},
            {"alias_name": "ativo", "path_key": "$.active", "data_type": "boolean"},
            {"alias_name": "salario", "path_key": "$.salary", "data_type": "double"}
        ]
    }]


@pytest.fixture
def json_mappings_complex():
    """Mapeamentos JSON complexos para testes avançados."""
    return [{
        "column_origem": "json_data",
        "column_destinations": [
            {"alias_name": "user_name", "path_key": "$.user.profile.name", "data_type": "string"},
            {"alias_name": "user_age", "path_key": "$.user.profile.age", "data_type": "int"},
            {"alias_name": "theme", "path_key": "$.user.preferences.theme", "data_type": "string"},
            {"alias_name": "language", "path_key": "$.user.preferences.lang", "data_type": "string"}
        ]
    }]


def pytest_collection_modifyitems(config, items):
    """
    Modifica itens coletados para adicionar marcadores automaticamente.
    """
    for item in items:
        # Marca testes que usam SparkSession
        if "spark" in item.fixturenames:
            item.add_marker(pytest.mark.spark)
        
        # Marca testes de integração baseado no nome da classe
        if "Integration" in item.nodeid:
            item.add_marker(pytest.mark.integration)
        elif "Test" in item.nodeid and "Integration" not in item.nodeid:
            item.add_marker(pytest.mark.unit)
        
        # Marca testes lentos baseado no nome
        if any(keyword in item.name.lower() for keyword in ["large", "performance", "slow"]):
            item.add_marker(pytest.mark.slow)


@pytest.fixture(autouse=True)
def cleanup_spark_context():
    """
    Fixture que limpa automaticamente o contexto Spark após cada teste.
    """
    yield
    # Cleanup é feito automaticamente pelo garbage collector
    # mas podemos forçar se necessário
    import gc
    gc.collect()


class MockLogger:
    """Mock logger para testes que não precisam de logging real."""
    
    def __init__(self):
        self.debug_calls = []
        self.info_calls = []
        self.warning_calls = []
        self.error_calls = []
    
    def debug(self, msg):
        self.debug_calls.append(msg)
    
    def info(self, msg):
        self.info_calls.append(msg)
    
    def warning(self, msg):
        self.warning_calls.append(msg)
    
    def error(self, msg):
        self.error_calls.append(msg)


@pytest.fixture
def mock_logger():
    """Fixture que fornece um mock logger."""
    return MockLogger()


# Configurações para diferentes ambientes
@pytest.fixture(scope="session", autouse=True)
def configure_test_environment():
    """Configura o ambiente de teste automaticamente."""
    # Configurações específicas para testes
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    
    # Previne timeouts em ambientes lentos
    os.environ["SPARK_DRIVER_MEMORY"] = "1g"
    os.environ["SPARK_EXECUTOR_MEMORY"] = "1g"
    
    yield
    
    # Cleanup após todos os testes
    pass