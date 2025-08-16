"""
Configurações compartilhadas para todos os testes do datetime.
"""

import pytest
from pyspark.sql import Row
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, ArrayType

def pytest_configure(config):
    """Configuração global do pytest para datetime."""
    os.environ.setdefault('PYSPARK_PYTHON', sys.executable)
    os.environ.setdefault('PYSPARK_DRIVER_PYTHON', sys.executable)
    os.environ.setdefault('PYTHONWARNINGS', 'ignore::UserWarning')
    # Marcadores customizados
    config.addinivalue_line("markers", "unit: marca testes unitários")
    config.addinivalue_line("markers", "integration: marca testes de integração")
    config.addinivalue_line("markers", "performance: marca testes de performance")
    config.addinivalue_line("markers", "slow: marca testes lentos")
    config.addinivalue_line("markers", "spark: marca testes que requerem SparkSession")
    config.addinivalue_line("markers", "stress: marca testes de stress")

@pytest.fixture(scope="session")
def spark_session():
    """
    Fixture de sessão para SparkSession.
    Reutilizada em todos os testes para melhor performance.
    """
    spark = SparkSession.builder \
        .appName("datetimeTestSuite") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "false") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()

@pytest.fixture
def spark(spark_session):
    """Alias para spark_session."""
    return spark_session

# Fixtures para datetimes de uso recorrente nos testes
@pytest.fixture
def df_timestamps(spark):
    data = [
        Row(dt_str="2023-08-01 14:00:00", dt_eur="01/08/2023 18:00", dt_br="01/08/2023", txt="foo"),
        Row(dt_str="2023-07-15 02:30:00", dt_eur="15/07/2023 06:30", dt_br="15/07/2023", txt=None),
        Row(dt_str=None, dt_eur=None, dt_br=None, txt="bar"),
    ]
    return spark.createDataFrame(data)

@pytest.fixture
def df_strings_data(spark):
    data = [
        Row(data="2023-08-01"),
        Row(data="01/08/2023"),
        Row(data="15-07-2023"),
        Row(data=None),
        Row(data="texto_invalido")
    ]
    return spark.createDataFrame(data)

# Mock logger
class MockLogger:
    """Logger simulado para testes que não precisam de logging real."""
    def __init__(self):
        self.debug_calls, self.info_calls, self.warning_calls, self.error_calls = [], [], [], []
    def debug(self, msg): self.debug_calls.append(msg)
    def info(self, msg): self.info_calls.append(msg)
    def warning(self, msg): self.warning_calls.append(msg)
    def error(self, msg): self.error_calls.append(msg)

@pytest.fixture
def mock_logger():
    """Fixture que fornece um mock logger."""
    return MockLogger()

# Limpa SparkContext (reforça GC para não "vazar" memória em muitos testes)
@pytest.fixture(autouse=True)
def cleanup_spark_context():
    yield
    import gc
    gc.collect()

# Configurações para ambientes de teste/CI
@pytest.fixture(scope="session", autouse=True)
def configure_test_environment():
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["SPARK_DRIVER_MEMORY"] = "1g"
    os.environ["SPARK_EXECUTOR_MEMORY"] = "1g"
    yield

def pytest_collection_modifyitems(config, items):
    """
    Marca testes automaticamente conforme uso de fixtures ou nome.
    """
    for item in items:
        # Marca testes que usam SparkSession
        if "spark" in item.fixturenames:
            item.add_marker(pytest.mark.spark)
        # Marca performance, integração ou stress por nome ou classe
        if "Performance" in item.nodeid or "large" in item.name.lower():
            item.add_marker(pytest.mark.performance)
        if "Integration" in item.nodeid:
            item.add_marker(pytest.mark.integration)
        if "Stress" in item.nodeid:
            item.add_marker(pytest.mark.stress)
        # Marca unit por padrão
        if "Test" in item.nodeid and all(x not in item.nodeid for x in ["Performance", "Integration", "Stress"]):
            item.add_marker(pytest.mark.unit)
        # Marca slow se nome indicar
        if any(keyword in item.name.lower() for keyword in ["large", "performance", "slow"]):
            item.add_marker(pytest.mark.slow)
