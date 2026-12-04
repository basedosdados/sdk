"""
Tests for `read_table_with_labels`. BigQuery calls are mocked, so these tests
run offline.
"""

import importlib

import pandas as pd
import pytest
from pandas_gbq.gbq import GenericGBQException

from basedosdados import read_table_with_labels

download_module = importlib.import_module("basedosdados.download.download")

TABLE = pd.DataFrame(
    {
        "ano": [2020, 2020, 2021, 2021],
        "sexo": ["1", "2", "1", None],
        "raca_cor": [1.0, 2.0, 9.0, None],
        "tipo_vinculo": ["10", "15", "10", "99"],
    }
)

DICTIONARY = pd.DataFrame(
    {
        "nome_coluna": [
            "sexo",
            "sexo",
            "raca_cor",
            "raca_cor",
            "tipo_vinculo",
            "tipo_vinculo",
            "tipo_vinculo",
            "coluna_fora_da_tabela",
        ],
        "chave": ["1", "2", "1", "2", "10", "15", "15", "1"],
        "valor": [
            "Masculino",
            "Feminino",
            "Branca",
            "Preta",
            "CLT",
            "Estatutário",
            "Estatutário (até 2010)",
            "Não usado",
        ],
    }
)


@pytest.fixture
def mock_bigquery(monkeypatch):
    """Mock `read_table` and `read_sql` and record the queries."""

    calls = {"read_table": [], "read_sql": []}

    def fake_read_table(**kwargs):
        calls["read_table"].append(kwargs)
        return TABLE.copy()

    def fake_read_sql(query, **kwargs):
        calls["read_sql"].append(query)
        return DICTIONARY.copy()

    monkeypatch.setattr(download_module, "read_table", fake_read_table)
    monkeypatch.setattr(download_module, "read_sql", fake_read_sql)

    return calls


def test_replaces_codes_with_labels(mock_bigquery):
    df = read_table_with_labels(
        "br_me_rais", "microdados_vinculos", billing_project_id="test"
    )

    assert df["sexo"].tolist()[:3] == ["Masculino", "Feminino", "Masculino"]
    assert pd.isna(df["sexo"].iloc[3])


def test_matches_float_codes(mock_bigquery):
    df = read_table_with_labels(
        "br_me_rais", "microdados_vinculos", billing_project_id="test"
    )

    assert df["raca_cor"].tolist()[:2] == ["Branca", "Preta"]


def test_keeps_values_without_entry(mock_bigquery):
    df = read_table_with_labels(
        "br_me_rais", "microdados_vinculos", billing_project_id="test"
    )

    assert df["raca_cor"].iloc[2] == 9.0
    assert df["tipo_vinculo"].iloc[3] == "99"


def test_does_not_replace_ambiguous_keys(mock_bigquery):
    df = read_table_with_labels(
        "br_me_rais", "microdados_vinculos", billing_project_id="test"
    )

    assert df["tipo_vinculo"].tolist()[:3] == ["CLT", "15", "CLT"]


def test_keeps_columns_without_dictionary(mock_bigquery):
    df = read_table_with_labels(
        "br_me_rais", "microdados_vinculos", billing_project_id="test"
    )

    assert df["ano"].tolist() == TABLE["ano"].tolist()
    assert list(df.columns) == list(TABLE.columns)


def test_reads_dictionary_of_the_table(mock_bigquery):
    read_table_with_labels(
        "br_me_rais",
        "microdados_vinculos",
        billing_project_id="test",
        limit=10,
    )

    assert mock_bigquery["read_table"][0]["limit"] == 10
    query = mock_bigquery["read_sql"][0]
    assert "`basedosdados.br_me_rais.dicionario`" in query
    assert "id_tabela = 'microdados_vinculos'" in query


def test_returns_table_when_dataset_has_no_dictionary(monkeypatch):
    def fake_read_table(**kwargs):
        return TABLE.copy()

    def fake_read_sql(query, **kwargs):
        raise GenericGBQException("Reason: 404 Not found: Table dicionario")

    monkeypatch.setattr(download_module, "read_table", fake_read_table)
    monkeypatch.setattr(download_module, "read_sql", fake_read_sql)

    df = read_table_with_labels(
        "br_ibge_pib", "municipio", billing_project_id="test"
    )

    pd.testing.assert_frame_equal(df, TABLE)


def test_raises_other_bigquery_errors(monkeypatch):
    def fake_read_table(**kwargs):
        return TABLE.copy()

    def fake_read_sql(query, **kwargs):
        raise GenericGBQException("Reason: 500 Internal error")

    monkeypatch.setattr(download_module, "read_table", fake_read_table)
    monkeypatch.setattr(download_module, "read_sql", fake_read_sql)

    with pytest.raises(GenericGBQException):
        read_table_with_labels(
            "br_ibge_pib", "municipio", billing_project_id="test"
        )
