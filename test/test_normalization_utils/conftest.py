"""
Configurações compartilhadas para todos os testes do normalization.
"""

import pytest
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

def pytest_configure(config):
    """Configuração global do pytest para normalization."""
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
        .appName("NormalizationTestSuite") \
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

# Fixtures para DataFrames de uso recorrente nos testes
@pytest.fixture
def df_normalization_basic(spark):
    """DataFrame simples de strings para testes de normalização."""
    from pyspark.sql import Row
    data = [
        Row(text=" João da Silva! "),
        Row(text="MÁRCIA  D'ÁVILA   "),
        Row(text="Núñez, José"),
        Row(text="Oliveira - Fernanda"),
        Row(text=None),
        Row(text=""),
    ]
    return spark.createDataFrame(data)

@pytest.fixture
def df_columns_special(spark):
    """DataFrame com nomes de colunas especiais para testar renomeação."""
    from pyspark.sql import Row
    data = [Row(**{"Áçúcar Preço": "2,50", "Qtd. Items!": "10", "Cliente-ID": "ABC-123"})]
    return spark.createDataFrame(data)

@pytest.fixture
def df_string_to_double(spark):
    """DataFrame para testar robustez de conversão string -> double."""
    from pyspark.sql import Row
    data = [
        Row(a="123,45", b="1.234,56", c="abc", d=None),
        Row(a="-45,7",  b="1.234",    c="0,01", d="123"),
        Row(a="10,00",  b="mil",      c="",      d="1,000.2"),
    ]
    return spark.createDataFrame(data)

@pytest.fixture
def large_df_strings(spark):
    """DataFrame grande para testes de performance."""
    from pyspark.sql import Row
    data = [Row(text=f"Café com açúcar! LINHA {i}") for i in range(2000)]
    return spark.createDataFrame(data)

@pytest.fixture
def wide_df_columns(spark):
    """DataFrame com muitas colunas para testes de performance de renomeação."""
    from pyspark.sql import Row
    columns = [f"CólunA {i} - Açúcar!" for i in range(150)]
    row_data = {col: f"valor_{col}" for col in columns}
    return spark.createDataFrame([row_data])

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
