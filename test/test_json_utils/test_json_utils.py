import pytest
import json
from unittest.mock import Mock, patch
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, BooleanType, DoubleType, DateType, TimestampType
import pyspark.sql.functions as F
from pyspark.testing import assertDataFrameEqual

# Assumindo que o módulo está disponível
from json_utils import (
    extract_json_fields,
    flatten_json_columns,
    create_json_field_extractor_udf,
    infer_json_schema,
    get_logger
)

@pytest.fixture(scope="session")
def spark():
    """Fixture para criar SparkSession para todos os testes."""
    spark = SparkSession.builder \
        .appName("JsonUtilsTests") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    
    yield spark
    spark.stop()


@pytest.fixture
def sample_json_df(spark):
    """DataFrame com dados JSON de exemplo."""
    data = [
        ('{"name": "João", "age": 30, "active": true, "salary": 5000.50, "hire_date": "2020-01-15"}',),
        ('{"name": "Maria", "age": 25, "active": false, "salary": 4500.75, "hire_date": "2021-03-20"}',),
        ('{"name": "Pedro", "age": null, "active": true, "salary": null, "hire_date": "2019-12-01"}',),
        ('{"invalid": "json_missing_fields"}',),
        (None,),
        ('',)
    ]
    schema = StructType([StructField("json_data", StringType(), True)])
    return spark.createDataFrame(data, schema)


@pytest.fixture
def nested_struct_df(spark):
    """DataFrame com estruturas aninhadas."""
    data = [
        ("João", {"endereco": {"rua": "Rua A", "numero": 123}, "telefone": {"fixo": "1111-1111", "celular": "9999-9999"}}),
        ("Maria", {"endereco": {"rua": "Rua B", "numero": 456}, "telefone": {"fixo": "2222-2222", "celular": "8888-8888"}})
    ]
    
    endereco_schema = StructType([
        StructField("rua", StringType(), True),
        StructField("numero", IntegerType(), True)
    ])
    
    telefone_schema = StructType([
        StructField("fixo", StringType(), True),
        StructField("celular", StringType(), True)
    ])
    
    contato_schema = StructType([
        StructField("endereco", endereco_schema, True),
        StructField("telefone", telefone_schema, True)
    ])
    
    schema = StructType([
        StructField("nome", StringType(), True),
        StructField("contato", contato_schema, True)
    ])
    
    return spark.createDataFrame(data, schema)


class TestExtractJsonFields:
    """Testes para a função extract_json_fields."""
    
    def test_extract_basic_fields(self, sample_json_df):
        """Testa extração básica de campos JSON."""
        mappings = [{
            "column_origem": "json_data",
            "column_destinations": [
                {"alias_name": "nome", "path_key": "$.name", "data_type": "string"},
                {"alias_name": "idade", "path_key": "$.age", "data_type": "int"},
                {"alias_name": "ativo", "path_key": "$.active", "data_type": "boolean"},
                {"alias_name": "salario", "path_key": "$.salary", "data_type": "double"},
                {"alias_name": "data_contratacao", "path_key": "$.hire_date", "data_type": "date"}
            ]
        }]
        
        result = extract_json_fields(sample_json_df, mappings)
        
        # Verifica se as colunas foram criadas
        expected_columns = ["json_data", "nome", "idade", "ativo", "salario", "data_contratacao"]
        assert set(result.columns) == set(expected_columns)
        
        # Verifica tipos de dados
        assert dict(result.dtypes)["idade"] == "int"
        assert dict(result.dtypes)["ativo"] == "boolean"
        assert dict(result.dtypes)["salario"] == "double"
        assert dict(result.dtypes)["data_contratacao"] == "date"
        
        # Verifica alguns valores
        first_row = result.filter(F.col("nome") == "João").collect()[0]
        assert first_row["nome"] == "João"
        assert first_row["idade"] == 30
        assert first_row["ativo"] is True
        assert abs(first_row["salario"] - 5000.50) < 0.01
    
    def test_extract_with_missing_column(self, sample_json_df):
        """Testa comportamento quando coluna de origem não existe."""
        mappings = [{
            "column_origem": "coluna_inexistente",
            "column_destinations": [
                {"alias_name": "campo", "path_key": "$.field", "data_type": "string"}
            ]
        }]
        
        with patch('json_utils.get_logger') as mock_logger:
            mock_log = Mock()
            mock_logger.return_value = mock_log
            
            result = extract_json_fields(sample_json_df, mappings, mock_log)
            
            # Deve manter DataFrame original
            assert result.columns == sample_json_df.columns
            mock_log.warning.assert_called_once()
    
    def test_extract_with_null_values(self, sample_json_df):
        """Testa extração com valores nulos."""
        mappings = [{
            "column_origem": "json_data",
            "column_destinations": [
                {"alias_name": "idade", "path_key": "$.age", "data_type": "int"}
            ]
        }]
        
        result = extract_json_fields(sample_json_df, mappings)
        
        # Verifica se valores nulos são tratados corretamente
        pedro_row = result.filter(F.col("json_data").contains("Pedro")).collect()[0]
        assert pedro_row["idade"] is None
    
    def test_extract_different_data_types(self, spark):
        """Testa diferentes tipos de dados."""
        data = [('{"timestamp": "2023-01-15 10:30:00", "price": "123.45", "count": "10"}',)]
        df = spark.createDataFrame(data, ["json_data"])
        
        mappings = [{
            "column_origem": "json_data",
            "column_destinations": [
                {"alias_name": "ts", "path_key": "$.timestamp", "data_type": "timestamp"},
                {"alias_name": "preco", "path_key": "$.price", "data_type": "decimal"},
                {"alias_name": "contador", "path_key": "$.count", "data_type": "integer"}
            ]
        }]
        
        result = extract_json_fields(df, mappings)
        
        assert dict(result.dtypes)["ts"] == "timestamp"
        assert dict(result.dtypes)["preco"] == "double"
        assert dict(result.dtypes)["contador"] == "int"
    
    def test_string_sanitization(self, spark):
        """Testa sanitização de strings (remoção de quebras de linha)."""
        data = [('{"text": "linha1\\nlinha2\\r\\nlinha3"}',)]
        df = spark.createDataFrame(data, ["json_data"])
        
        mappings = [{
            "column_origem": "json_data", 
            "column_destinations": [
                {"alias_name": "texto", "path_key": "$.text", "data_type": "string"}
            ]
        }]
        
        result = extract_json_fields(df, mappings)
        text_value = result.collect()[0]["texto"]
        
        assert "\\n" not in text_value
        assert "\\r" not in text_value
        assert "linha1 linha2 linha3" == text_value


class TestFlattenJsonColumns:
    """Testes para a função flatten_json_columns."""
    
    def test_flatten_nested_struct(self, nested_struct_df):
        """Testa flattening de estruturas aninhadas."""
        result = flatten_json_columns(nested_struct_df)
        
        expected_columns = [
            "nome", 
            "contato_endereco_rua", 
            "contato_endereco_numero",
            "contato_telefone_fixo", 
            "contato_telefone_celular"
        ]
        
        assert set(result.columns) == set(expected_columns)
        
        # Verifica valores
        joao_row = result.filter(F.col("nome") == "João").collect()[0]
        assert joao_row["contato_endereco_rua"] == "Rua A"
        assert joao_row["contato_endereco_numero"] == 123
        assert joao_row["contato_telefone_fixo"] == "1111-1111"
    
    def test_flatten_with_prefix(self, nested_struct_df):
        """Testa flattening com prefixo personalizado."""
        result = flatten_json_columns(nested_struct_df, parent="dados_")
        
        expected_columns = [
            "nome",
            "dados_contato_endereco_rua",
            "dados_contato_endereco_numero", 
            "dados_contato_telefone_fixo",
            "dados_contato_telefone_celular"
        ]
        
        assert set(result.columns) == set(expected_columns)
    
    def test_flatten_no_struct_columns(self, spark):
        """Testa flattening com DataFrame sem colunas struct."""
        data = [("João", 30), ("Maria", 25)]
        df = spark.createDataFrame(data, ["nome", "idade"])
        
        result = flatten_json_columns(df)
        
        # Deve retornar DataFrame inalterado
        assertDataFrameEqual(result, df)


class TestCreateJsonFieldExtractorUdf:
    """Testes para a função create_json_field_extractor_udf."""
    
    def test_udf_basic_extraction(self, spark):
        """Testa UDF básica para extração de campos."""
        extractor_udf = create_json_field_extractor_udf("name")
        
        data = [
            ([{"name": "João", "age": 30}, {"name": "Maria", "age": 25}],),
            ([{"name": "Pedro"}, {"name": "João"}],),  # Duplicado
            ([{"age": 30}],),  # Campo ausente
            (None,),  # Lista nula
            ([],)  # Lista vazia
        ]
        
        df = spark.createDataFrame(data, ["json_list"])
        result = df.withColumn("names", extractor_udf(F.col("json_list")))
        
        rows = result.collect()
        assert rows[0]["names"] == "João,Maria"
        assert rows[1]["names"] == "João,Pedro"  # Ordenado e único
        assert rows[2]["names"] is None
        assert rows[3]["names"] is None  
        assert rows[4]["names"] is None
    
    def test_udf_custom_delimiter(self, spark):
        """Testa UDF com delimitador customizado."""
        extractor_udf = create_json_field_extractor_udf("id", delimiter="|")
        
        data = [([{"id": "1"}, {"id": "2"}, {"id": "3"}],)]
        df = spark.createDataFrame(data, ["json_list"])
        result = df.withColumn("ids", extractor_udf(F.col("json_list")))
        
        assert result.collect()[0]["ids"] == "1|2|3"
    
    def test_udf_with_empty_values(self, spark):
        """Testa UDF com valores vazios."""
        extractor_udf = create_json_field_extractor_udf("value")
        
        data = [([{"value": ""}, {"value": "test"}, {"value": None}],)]
        df = spark.createDataFrame(data, ["json_list"])
        result = df.withColumn("values", extractor_udf(F.col("json_list")))
        
        # Deve ignorar valores vazios e None
        assert result.collect()[0]["values"] == "test"


class TestInferJsonSchema:
    """Testes para a função infer_json_schema."""
    
    def test_infer_simple_schema(self, spark):
        """Testa inferência de schema simples."""
        data = [
            ('{"name": "João", "age": 30, "active": true}',),
            ('{"name": "Maria", "age": 25, "active": false}',)
        ]
        df = spark.createDataFrame(data, ["json_col"])
        
        result = infer_json_schema(df, "json_col")
        
        # Verifica se a coluna foi convertida para struct
        json_col_type = dict(result.dtypes)["json_col"]
        assert "struct" in json_col_type.lower()
        
        # Verifica acesso aos campos
        expanded = result.select(
            F.col("json_col.name").alias("name"),
            F.col("json_col.age").alias("age"), 
            F.col("json_col.active").alias("active")
        )
        
        first_row = expanded.collect()[0]
        assert first_row["name"] == "João"
        assert first_row["age"] == 30
        assert first_row["active"] is True
    
    def test_infer_with_null_values(self, spark):
        """Testa inferência com valores nulos."""
        data = [
            ('{"name": "João"}',),
            (None,),
            ('',)
        ]
        df = spark.createDataFrame(data, ["json_col"])
        
        # Não deve gerar erro
        result = infer_json_schema(df, "json_col")
        assert "json_col" in result.columns


class TestGetLogger:
    """Testes para a função get_logger."""
    
    @patch('json_utils.configure_basic_logging')
    def test_get_logger_calls_configure(self, mock_configure):
        """Testa se get_logger chama configure_basic_logging."""
        mock_logger = Mock()
        mock_configure.return_value = mock_logger
        
        result = get_logger()
        
        mock_configure.assert_called_once()
        assert result == mock_logger


class TestIntegration:
    """Testes de integração combinando múltiplas funções."""
    
    def test_extract_and_flatten_workflow(self, spark):
        """Testa workflow completo: extração + flattening."""
        # Dados com JSON aninhado
        data = [('{"user": {"profile": {"name": "João", "settings": {"theme": "dark"}}}}',)]
        df = spark.createDataFrame(data, ["json_data"])
        
        # Primeiro: inferir schema
        df_with_struct = infer_json_schema(df, "json_data")
        
        # Segundo: flatten
        df_flat = flatten_json_columns(df_with_struct)
        
        # Verifica resultado
        expected_cols = ["json_data_user_profile_name", "json_data_user_profile_settings_theme"]
        assert all(col in df_flat.columns for col in expected_cols)
        
        row = df_flat.collect()[0]
        assert row["json_data_user_profile_name"] == "João"
        assert row["json_data_user_profile_settings_theme"] == "dark"


# Testes de Edge Cases e Tratamento de Erros
class TestEdgeCases:
    """Testes para casos extremos e tratamento de erros."""
    
    def test_extract_with_empty_mappings(self, sample_json_df):
        """Testa extração com lista de mappings vazia."""
        result = extract_json_fields(sample_json_df, [])
        assertDataFrameEqual(result, sample_json_df)
    
    def test_extract_with_invalid_json_path(self, sample_json_df):
        """Testa extração com JSONPath inválido."""
        mappings = [{
            "column_origem": "json_data",
            "column_destinations": [
                {"alias_name": "campo", "path_key": "$.campo.inexistente.muito.profundo", "data_type": "string"}
            ]
        }]
        
        result = extract_json_fields(sample_json_df, mappings)
        
        # Deve criar a coluna mas com valores nulos
        assert "campo" in result.columns
        null_count = result.filter(F.col("campo").isNull()).count()
        assert null_count > 0
    
    def test_flatten_deeply_nested_structure(self, spark):
        """Testa flattening com estrutura muito aninhada."""
        from pyspark.sql.types import StructType, StructField, StringType
        
        # Estrutura com 4 níveis de aninhamento
        level3 = StructType([StructField("value", StringType(), True)])
        level2 = StructType([StructField("level3", level3, True)])
        level1 = StructType([StructField("level2", level2, True)])
        root = StructType([StructField("level1", level1, True)])
        
        data = [{"level1": {"level2": {"level3": {"value": "deep_value"}}}}]
        df = spark.createDataFrame(data, root)
        
        result = flatten_json_columns(df)

        print(result.columns)
        print(result.collect())
        
        assert "level1_level2_level3_value" in result.columns
        assert result.collect()[0]["level1_level2_level3_value"] == "deep_value"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])