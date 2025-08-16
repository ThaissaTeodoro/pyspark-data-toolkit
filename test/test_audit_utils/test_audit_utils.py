import pytest
from unittest.mock import Mock, patch
from pyspark.sql import Row, SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import pyspark.sql.functions as F
from pyspark.testing import assertDataFrameEqual

from audit_utils import (
    add_control_columns,
    add_audit_trail_columns,
    validate_control_columns,
    check_row_duplicates,
    add_metadata_columns
)
from pyspark.sql import Row

class TestAddControlColumns:
    def test_add_basic_audit_columns(self, df_basico_auditoria):
        """Testa inclusão das colunas básicas de auditoria"""
        df2 = add_control_columns(df_basico_auditoria, source_system="ERP", add_hash=True)
        for col in ["sys_load_date", "sys_load_timestamp", "sys_file_path", "sys_batch_id", "sys_user", "sys_hash_row"]:
            assert col in df2.columns
        assert df2.filter(df2.sys_source_system == "ERP").count() == df2.count()

    def test_add_execution_metadata(self, df_basico_auditoria):
        """Testa adição de metadados customizados"""
        df2 = add_control_columns(
            df_basico_auditoria,
            execution_metadata={"pipeline": "pipeline1", "job_id": 99}
        )
        assert "sys_exec_pipeline" in df2.columns
        assert "sys_exec_job_id" in df2.columns

class TestAddAuditTrailColumns:
    def test_add_audit_trail_columns(self, df_basico_auditoria):
        """Testa trilha de update"""
        df2 = add_audit_trail_columns(df_basico_auditoria, updated_by="tester")
        assert "sys_updated_at" in df2.columns
        assert "sys_updated_by" in df2.columns
        # Valor correto
        assert df2.select("sys_updated_by").distinct().collect()[0][0] == "tester"

class TestValidateControlColumns:
    def test_valida_colunas_presentes(self, df_basico_auditoria):
        """Testa sucesso se colunas existem"""
        df2 = add_control_columns(df_basico_auditoria)
        assert validate_control_columns(df2)

    def test_valida_colunas_faltando(self, df_basico_auditoria):
        """Testa erro se faltar coluna"""
        with pytest.raises(ValueError):
            validate_control_columns(df_basico_auditoria, required_columns=["sys_load_date", "faltando"])

class TestCheckRowDuplicates:
    def test_detecta_duplicidade_hash(self, spark):
        data = [Row(id=1, valor="A"), Row(id=2, valor="B"), Row(id=3, valor="A")]
        df = spark.createDataFrame(data)
        df2 = add_control_columns(df, add_hash=True, lst_hash_columns=["valor"])
        dups = check_row_duplicates(df2, hash_column="sys_hash_row").collect()
        assert any(row["count"] > 1 for row in dups)
    
    def test_sem_duplicidade(self, df_basico_auditoria):
        df2 = add_control_columns(df_basico_auditoria, add_hash=True, lst_hash_columns=["id"])
        dups = check_row_duplicates(df2, hash_column="sys_hash_row").collect()
        assert len(dups) == 0

class TestAddMetadataColumns:
    def test_add_metadata_columns(self, df_basico_auditoria):
        """Testa inclusão de colunas meta"""
        meta = {"versao": "v2", "data": "2025-08-01"}
        df2 = add_metadata_columns(df_basico_auditoria, meta)
        assert "meta_versao" in df2.columns
        assert "meta_data" in df2.columns
        assert df2.select("meta_versao").first()[0] == "v2"

class TestAuditUtilsEdgeCases:
    def test_df_vazio(self, spark):
        """DataFrame vazio (sem linhas)"""
        schema = "id INT, nome STRING, valor DOUBLE"
        df = spark.createDataFrame([], schema)
        df2 = add_control_columns(df)
        assert df2.count() == 0
        # Não deve lançar erro em funções de auditoria
        df2 = add_audit_trail_columns(df2)
        assert df2.count() == 0

    def test_df_sem_colunas(self, spark):
        """DataFrame sem colunas"""
        df = spark.createDataFrame([tuple()], schema=[])
        df2 = add_control_columns(df)
        assert df2.columns != []
        # Só colunas de auditoria devem existir
        audit_cols = set(df2.columns)
        assert audit_cols.issuperset({"sys_load_date", "sys_load_timestamp", "sys_file_path", "sys_batch_id", "sys_user"})

    def test_add_control_columns_colunas_nome_duplicado(self, spark):
        """Testa que erro é lançado se DF tem nomes ambíguos"""
        data = [Row(A=1, a=1)]
        df = spark.createDataFrame(data)
        with pytest.raises(Exception):
            add_control_columns(df, add_hash=True)

    def test_add_metadata_columns_com_dados_nulos(self, spark):
        """Adiciona metadados onde alguns valores são None"""
        data = [Row(a=1)]
        df = spark.createDataFrame(data)
        meta = {"processo": None, "env": "dev"}
        df2 = add_metadata_columns(df, meta)
        assert df2.select("meta_processo").first()[0] is None
        assert df2.select("meta_env").first()[0] == "dev"

    def test_check_row_duplicates_coluna_inexistente(self, df_basico_auditoria):
        """Erro se coluna de hash não existir"""
        with pytest.raises(Exception):
            check_row_duplicates(df_basico_auditoria, hash_column="nao_existe")

    def test_validate_control_columns_sem_colunas(self, spark):
        """Erro se DataFrame não tiver colunas obrigatórias"""
        df = spark.createDataFrame([tuple()], schema=[])
        with pytest.raises(ValueError):
            validate_control_columns(df, required_columns=["sys_load_date"])

class TestAuditUtilsIntegration:
    def test_workflow_auditoria_completa(self, spark):
        """Pipeline: adiciona auditoria, metadados e trilha de alteração"""
        data = [Row(id=1, nome="João"), Row(id=2, nome="Maria")]
        df = spark.createDataFrame(data)
        df2 = add_control_columns(df, source_system="ERP", add_hash=True)
        df3 = add_metadata_columns(df2, {"pipeline": "load_user"})
        df4 = add_audit_trail_columns(df3, updated_by="etl_user")
        # Validação das colunas finais
        for col in [
            "sys_load_date", "sys_load_timestamp", "sys_batch_id", "sys_user",
            "sys_hash_row", "sys_source_system", "meta_pipeline", "sys_updated_by", "sys_updated_at"
        ]:
            assert col in df4.columns
        assert df4.filter(df4.sys_source_system == "ERP").count() == 2
        assert df4.filter(df4.meta_pipeline == "load_user").count() == 2
        assert df4.filter(df4.sys_updated_by == "etl_user").count() == 2

    def test_pipeline_integra_valida_duplicidade(self, spark):
        """Pipeline: adiciona auditoria e checa duplicidades"""
        data = [Row(valor="A"), Row(valor="B"), Row(valor="A")]
        df = spark.createDataFrame(data)
        df2 = add_control_columns(df, add_hash=True, lst_hash_columns=["valor"])
        dups = check_row_duplicates(df2)
        assert dups.count() == 1
        row = dups.first()
        assert row["count"] == 2

    def test_workflow_falha_valida_colunas(self, spark):
        """Pipeline: Validação falha se faltar coluna obrigatória após vários passos"""
        df = spark.createDataFrame([Row(x=1)])
        df2 = add_control_columns(df)
        # Remove coluna obrigatória
        df2 = df2.drop("sys_batch_id")
        with pytest.raises(ValueError):
            validate_control_columns(df2)

