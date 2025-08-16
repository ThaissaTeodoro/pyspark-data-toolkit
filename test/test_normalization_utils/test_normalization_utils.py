import pytest
from unittest.mock import Mock, patch
from pyspark.sql import Row, SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import pyspark.sql.functions as F
from pyspark.testing import assertDataFrameEqual

# Biblioteca sob teste:
from normalization_utils import (
    normalize_strings,
    normalize_column_names,
    safe_string_to_double_spark,
    get_logger,
)

@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder \
        .appName("NormalizationTests") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    yield spark
    spark.stop()

@pytest.fixture
def df_str_variados(spark):
    """DataFrame com strings de exemplo para normalização"""
    data = [
        Row(txt=" João da Silva! "),
        Row(txt="MÁRCIA  D'ÁVILA   "),
        Row(txt="Núñez, José"),
        Row(txt="Oliveira - Fernanda"),
        Row(txt=None),
        Row(txt="")
    ]
    return spark.createDataFrame(data)

@pytest.fixture
def df_nomes_invalidos(spark):
    """DataFrame com nomes de colunas variados e caracteres especiais"""
    data = [Row(**{"Áçúcar Preço": "2,50", "Qtd. Items!": "10", "Cliente-ID": "ABC-123"})]
    return spark.createDataFrame(data)

@pytest.fixture
def df_string_para_double(spark):
    """DataFrame para testes de conversão robusta string->double"""
    data = [
        Row(a="123,45", b="1.234,56", c="abc", d=None),
        Row(a="-45,7",  b="1.234",    c="0,01", d="123"),
        Row(a="10,00",  b="mil",      c="",      d="1,000.2")
    ]
    return spark.createDataFrame(data)

class TestNormalizeStrings:
    def test_normaliza_acento_pontuacao_maiuscula(self, df_str_variados):
        """Remove acento, pontuação, duplicidade de espaço e baixa tudo para minúscula"""
        df2 = normalize_strings(df_str_variados, columns=["txt"])
        valores = [r.txt_norm for r in df2.orderBy("txt").collect()]
        assert "joao da silva" in valores
        assert "marcia davila" in valores
        assert "nunez jose" in valores
        assert "oliveira fernanda" in valores
        # nulos e vazios permanecem nulos/vazios
        idx_none = [i for i, r in enumerate(df2.collect()) if r.txt is None][0]
        assert df2.collect()[idx_none].txt_norm is None or df2.collect()[idx_none].txt_norm == ""
        
    def test_normaliza_coluna_inexistente_erro(self, df_str_variados):
        """Deve lançar ValueError se coluna não existe"""
        with pytest.raises(ValueError):
            normalize_strings(df_str_variados, columns=["naoexiste"])
            
    def test_normaliza_varios_ao_mesmo_tempo(self, spark):
        df = spark.createDataFrame([Row(a=" João", b="AVENIDA SÃO PAULO!")])
        df2 = normalize_strings(df, columns=["a", "b"], new_suffix="_n")
        row = df2.first()
        assert row.a_n == "joao"
        assert row.b_n == "avenida sao paulo"

class TestNormalizeColumnNames:
    def test_normaliza_nomes_simples(self, df_nomes_invalidos):
        """Troca espaços, pontuação e acentos por '_' e lowercase"""
        df2 = normalize_column_names(df_nomes_invalidos)
        esperado = {"acucar_preco", "qtd__items_", "cliente_id"}
        assert set(df2.columns) == esperado

    def test_renomeia_colunas_com_sufixo_duplicado(self, spark):
        """Testa nomes que podem resultar iguais após normalização"""
        data = [Row(**{"Custo": 1, "CUSTO": 2})]
        df = spark.createDataFrame(data)
        print(df.columns)
        df2 = normalize_column_names(df)
        print(df2.columns)
        assert len(set(df2.columns)) == len(df2.columns)  # nomes devem continuar únicos

class TestSafeStringToDoubleSpark:
    def test_converte_numeros_varios_formatos(self, df_string_para_double):
        """Converte string com números, vírgula, ponto, texto e nulos para double"""
        df2 = safe_string_to_double_spark(df_string_para_double, columns=["a", "b", "c", "d"])
        resultados = df2.collect()
        print(resultados[0])
        # a: "123,45" -> 123.45
        assert abs(resultados[0].a - 123.45) < 0.01
        # b: "1.234,56" -> 1234.56
        assert abs(resultados[0].b - 1234.56) < 0.01
        # c: "abc" -> None
        assert resultados[0].c is None
        # d: None -> None
        assert resultados[0].d is None

    def test_converte_para_zero_quando_return_none_if_error_false(self, df_string_para_double):
        df2 = safe_string_to_double_spark(df_string_para_double, columns=["c"], return_none_if_error=False)
        resultados = [row.c for row in df2.collect()]
        assert abs(resultados[0] - 0.0) < 1e-8  # "abc" vira 0.0
        assert abs(resultados[1] - 0.01) < 1e-8 # "0,01" vira 0.01
        assert abs(resultados[2] - 0.0) < 1e-8  # "" vira 0.0

    def test_converte_todas_colunas_padrao(self, df_string_para_double):
        """Se columns=None, converte todas as colunas possíveis"""
        df2 = safe_string_to_double_spark(df_string_para_double)
        for col in ["a", "b", "c", "d"]:
            assert col in df2.columns

    def test_coluna_nao_existe(self, df_string_para_double):
        """Se coluna não existe, ignora"""
        df2 = safe_string_to_double_spark(df_string_para_double, columns=["xyz"])
        assert set(df2.columns) == set(df_string_para_double.columns)

class TestLogger:
    @patch('normalization_utils.configure_basic_logging')
    def test_get_logger_usa_configure_basic_logging(self, mock_configure):
        """Testa se get_logger chama configure_basic_logging"""
        mock_logger = Mock()
        mock_configure.return_value = mock_logger
        result = get_logger()
        mock_configure.assert_called_once()
        assert result == mock_logger

class TestIntegration:
    def test_normaliza_e_converte_workflow(self, spark):
        """Pipeline: normaliza coluna e converte para double em seguida"""
        df = spark.createDataFrame([Row(prod="Café", preco="2,99")])
        df2 = normalize_strings(df, columns=["prod"])
        df3 = safe_string_to_double_spark(df2, columns=["preco"])
        row = df3.first()
        print(df3.printSchema())
        print(row.preco)
        assert row.prod_norm == "cafe"
        assert abs(row.preco - 2.99) < 1e-6

    def test_normaliza_e_renomeia(self, spark):
        df = spark.createDataFrame([Row(**{"Endereço Cliente": "Rua 1"})])
        df2 = normalize_column_names(df)
        assert "endereco_cliente" in df2.columns

class TestEdgeCases:
    def test_df_vazio(self, spark):
        """Testa DataFrame vazio (sem linhas)"""
        schema = StructType([StructField("texto", StringType(), True)])
        df = spark.createDataFrame([], schema)
        df2 = normalize_strings(df, columns=["texto"])
        assert df2.count() == 0

    def test_df_sem_colunas(self, spark):
        """Testa DataFrame sem colunas (improvável mas possível)"""
        df = spark.createDataFrame([tuple()], StructType([]))
        df2 = normalize_column_names(df)
        assert df2.columns == []

    def test_normaliza_coluna_nao_string(self, spark):
        """Coluna numérica é ignorada ao tentar normalizar como string (deve processar sem erro)"""
        df = spark.createDataFrame([Row(a=1, b="Teste")])
        # Se tentar normalizar 'a', deve apenas converter pra string e aplicar lower e regex
        df2 = normalize_strings(df, columns=["a"])
        # Deve existir 'a_norm' no resultado, convertido pra string e lower
        assert "a_norm" in df2.columns
        assert df2.first().a_norm == "1"

    def test_safe_string_to_double_spark_em_coluna_nao_string(self, spark):
        """Se coluna já for double/int, não deve alterar valor"""
        df = spark.createDataFrame([Row(a=3.14, b=2)])
        df2 = safe_string_to_double_spark(df, columns=["a", "b"])
        row = df2.first()
        assert abs(row.a - 3.14) < 1e-8
        assert row.b == 2
from normalization_utils import fill_null_values, fill_null_values_advanced

class TestFillNullValues:
    def test_substitui_null_e_na_string(self, spark):
        """Substitui null, NaN e strings especiais por valor específico"""
        data = [
            Row(a=None, b="NaN", c="N/A"),
            Row(a="",   b="null", c=" "),
            Row(a="10", b="2",    c=None)
        ]
        df = spark.createDataFrame(data)
        df2 = fill_null_values(df, columns=["a", "b", "c"], fill_value="X")
        resultado = df2.collect()
        # Linhas 0 e 1, todas as colunas substituídas
        assert resultado[0].a == "X"
        assert resultado[0].b == "X"
        assert resultado[0].c == "X"
        assert resultado[1].a == "X"
        assert resultado[1].b == "X"
        assert resultado[1].c == "X"
        # Linha 2, nada deve ser substituído
        assert resultado[2].a == "10"
        assert resultado[2].b == "2"
        assert resultado[2].c == "X"

    def test_substitui_nulls_por_zero(self, spark):
        """Substitui nulls em coluna numérica por zero"""
        data = [Row(a=None, b=1), Row(a=5, b=None)]
        df = spark.createDataFrame(data)
        df2 = fill_null_values(df, columns=["a", "b"], fill_value=0)
        resultado = df2.collect()
        assert resultado[0].a == 0
        assert resultado[0].b == 1
        assert resultado[1].a == 5
        assert resultado[1].b == 0

    def test_erro_coluna_inexistente(self, spark):
        """Deve lançar ValueError para coluna inexistente"""
        data = [Row(a=1)]
        df = spark.createDataFrame(data)
        with pytest.raises(ValueError):
            fill_null_values(df, columns=["b"], fill_value=0)

class TestFillNullValuesAdvanced:
    def test_substitui_valores_diferentes_por_coluna(self, spark):
        """Cada coluna recebe um fill_value diferente"""
        schema = StructType([
            StructField("a", IntegerType(), True),
            StructField("b", StringType(), True),
            StructField("c", StringType(), True),
        ])
        data = [
            (None, None, None),
            (10, None, "N/A"),
        ]
        fill_map = {"a": 0, "b": "NULO", "c": "Vazio"}
        df = spark.createDataFrame(data, schema)
        df2 = fill_null_values_advanced(df, fill_map)
        resultado = df2.collect()
        assert resultado[0].a == 0
        assert resultado[0].b == "NULO"
        assert resultado[0].c == "Vazio"
        assert resultado[1].a == 10
        assert resultado[1].b == "NULO"
        assert resultado[1].c == "Vazio"

    def test_erro_coluna_inexistente_advanced(self, spark):
        """Deve lançar ValueError para coluna inexistente"""
        data = [Row(a=1)]
        df = spark.createDataFrame(data)
        with pytest.raises(ValueError):
            fill_null_values_advanced(df, {"a": 0, "b": 1})

# Teste de performance simples (opcional)
@pytest.mark.slow
def test_normalize_strings_performance(spark):
    """Testa normalização em DataFrame grande (10 mil linhas)"""
    data = [Row(txt=f"Exemplo {i}! Açúcar") for i in range(10000)]
    df = spark.createDataFrame(data)
    df2 = normalize_strings(df, columns=["txt"])
    assert df2.count() == 10000

if __name__ == "__main__":
    pytest.main([__file__, "-v"])
