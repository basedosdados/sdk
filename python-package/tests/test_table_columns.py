"""
Tests for the column checks that keep files with divergent headers out of a
staging table. They run without Google Cloud credentials: the BigQuery and
Storage calls are mocked.
"""

from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pytest

from basedosdados.exceptions import BaseDosDadosException
from basedosdados.upload import table as table_module
from basedosdados.upload.datatypes import parse_csv_header, read_columns
from basedosdados.upload.storage import Storage
from basedosdados.upload.table import Table

COLUMNS = ["id_municipio", "sigla_uf", "taxa_aprovacao"]


def make_table(staging_columns=None):
    """
    A Table that needs no credentials. `staging_columns=None` means the
    staging table does not exist.
    """
    table = Table.__new__(Table)
    table.dataset_id = "dataset"
    table.table_id = "table"
    table.mode = "staging"
    table.bucket_name = "bucket"
    table.billing_project_id = "project"
    table.config_path = Path("config")
    table.table_exists = mock.Mock(return_value=staging_columns is not None)
    table._get_columns_from_bq = mock.Mock(
        return_value={
            "columns": [{"name": c} for c in staging_columns or []],
            "partition_columns": [],
        }
    )
    return table


def make_storage():
    storage = Storage.__new__(Storage)
    storage.dataset_id = "dataset"
    storage.table_id = "table"
    storage.bucket_name = "bucket"
    storage.billing_project_id = "project"
    storage.config_path = Path("config")
    storage.bucket = mock.MagicMock()
    storage.bucket.blob.return_value.exists.return_value = False
    return storage


def write_csv(path: Path, header, rows=(("3550308", "SP", "91.2"),)):
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [",".join(header)] + [",".join(row) for row in rows]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def partitioned_dir(tmp_path, headers):
    """One CSV per `ano=<year>` partition, with the given headers."""
    root = tmp_path / "table"
    for year, header in headers.items():
        write_csv(root / f"ano={year}" / "data.csv", header)
    return root


# Reading headers


def test_parse_csv_header_drops_bom_and_line_break():
    assert parse_csv_header(b"\xef\xbb\xbfano,sigla_uf\r\n") == [
        "ano",
        "sigla_uf",
    ]


def test_parse_csv_header_tolerates_other_encodings():
    assert parse_csv_header("ano;município\n".encode("latin-1"), ";")[0] == (
        "ano"
    )


def test_read_columns_reads_only_the_header(tmp_path):
    path = write_csv(tmp_path / "data.csv", COLUMNS)
    assert read_columns(path) == COLUMNS


def test_read_columns_parquet(tmp_path):
    path = tmp_path / "data.parquet"
    pd.DataFrame({c: ["x"] for c in COLUMNS}).to_parquet(path, index=False)
    assert read_columns(path, source_format="parquet") == COLUMNS


# Files must agree among themselves


def test_files_with_same_header_pass(tmp_path):
    root = partitioned_dir(tmp_path, {y: COLUMNS for y in range(2019, 2024)})
    make_table()._validate_columns(Table._list_data_files(root))


@pytest.mark.parametrize(
    "divergent",
    [
        ["sigla_uf", "id_municipio", "taxa_aprovacao"],  # other order
        ["id_municipio", "sigla_uf", "tx_aprovacao"],  # other names
        ["id_municipio", "sigla_uf"],  # other number of columns
    ],
)
def test_divergent_file_fails_even_if_it_is_not_the_first(tmp_path, divergent):
    root = partitioned_dir(
        tmp_path, {2019: COLUMNS, 2020: COLUMNS, 2021: divergent}
    )
    with pytest.raises(BaseDosDadosException, match="same header") as exc:
        make_table()._validate_columns(Table._list_data_files(root))
    assert "ano=2021" in str(exc.value)


def test_parquet_files_only_need_the_same_names(tmp_path):
    for i, columns in enumerate([COLUMNS, list(reversed(COLUMNS))]):
        pd.DataFrame({c: ["x"] for c in columns}).to_parquet(
            tmp_path / f"{i}.parquet", index=False
        )
    files = Table._list_data_files(tmp_path, source_format="parquet")
    make_table(staging_columns=COLUMNS)._validate_columns(
        files, source_format="parquet"
    )


def test_parquet_files_with_other_names_fail(tmp_path):
    for i, columns in enumerate(
        [COLUMNS, ["id_municipio", "sigla_uf", "outra"]]
    ):
        pd.DataFrame({c: ["x"] for c in columns}).to_parquet(
            tmp_path / f"{i}.parquet", index=False
        )
    files = Table._list_data_files(tmp_path, source_format="parquet")
    with pytest.raises(BaseDosDadosException, match="same header"):
        make_table()._validate_columns(files, source_format="parquet")


def test_folder_without_files_of_the_format_fails(tmp_path):
    write_csv(tmp_path / "data.txt", COLUMNS)
    with pytest.raises(BaseDosDadosException, match="No .csv files"):
        Table._list_data_files(tmp_path)


# Files must match the existing staging table


def test_matching_staging_table_passes(tmp_path):
    root = partitioned_dir(tmp_path, {2023: COLUMNS})
    make_table(staging_columns=COLUMNS)._validate_columns(
        Table._list_data_files(root)
    )


def test_staging_table_with_other_order_fails(tmp_path):
    root = partitioned_dir(tmp_path, {2023: COLUMNS})
    table = make_table(
        staging_columns=["sigla_uf", "id_municipio", "taxa_aprovacao"]
    )
    with pytest.raises(BaseDosDadosException) as exc:
        table._validate_columns(Table._list_data_files(root))

    message = str(exc.value)
    assert "do not match the existing table" in message
    # Deleting only the BigQuery table would keep the old files in Storage.
    assert "delete_table(mode='staging')" in message


def test_partition_columns_are_not_part_of_the_header(tmp_path):
    root = partitioned_dir(tmp_path, {2023: COLUMNS})
    # The staging table lists `ano` when no blob tells it is a partition.
    make_table(staging_columns=["ano", *COLUMNS])._validate_columns(
        Table._list_data_files(root)
    )


# Table.create, Table.append and Storage.upload


def test_create_fails_before_uploading_anything(tmp_path):
    root = partitioned_dir(
        tmp_path,
        {2019: COLUMNS, 2020: ["sigla_uf", "id_municipio", "taxa_aprovacao"]},
    )
    with mock.patch.object(table_module, "Storage") as storage:
        with pytest.raises(BaseDosDadosException):
            make_table().create(path=root)
    storage.assert_not_called()


class StopAfterUpload(Exception):
    pass


def test_create_does_not_validate_twice(tmp_path):
    root = partitioned_dir(tmp_path, {2023: COLUMNS})
    table = make_table()
    with mock.patch.object(table_module, "Storage") as storage:
        with mock.patch.object(
            table_module, "Dataset", side_effect=StopAfterUpload
        ):
            with pytest.raises(StopAfterUpload):
                table.create(path=root)
    assert (
        storage.return_value.upload.call_args.kwargs["validate_columns"]
        is False
    )


def test_storage_upload_to_staging_validates_before_uploading(tmp_path):
    path = write_csv(
        tmp_path / "data.csv", ["sigla_uf", "id_municipio", "taxa_aprovacao"]
    )
    storage = make_storage()
    with mock.patch.object(
        table_module, "Table", return_value=make_table(staging_columns=COLUMNS)
    ):
        with pytest.raises(BaseDosDadosException):
            storage.upload(path, mode="staging", partitions="ano=2023")
    storage.bucket.blob.assert_not_called()


def test_storage_upload_with_partitions_ignores_partition_columns(tmp_path):
    path = write_csv(tmp_path / "data.csv", COLUMNS)
    storage = make_storage()
    with mock.patch.object(
        table_module,
        "Table",
        return_value=make_table(staging_columns=["ano", *COLUMNS]),
    ):
        storage.upload(path, mode="staging", partitions={"ano": "2023"})
    storage.bucket.blob.return_value.upload_from_filename.assert_called_once()


def test_storage_upload_to_raw_is_not_validated(tmp_path):
    path = write_csv(tmp_path / "data.csv", ["qualquer", "coisa"])
    storage = make_storage()
    with mock.patch.object(table_module, "Table") as table:
        storage.upload(path, mode="raw")
    table.assert_not_called()


def test_append_validates_through_storage(tmp_path):
    path = write_csv(
        tmp_path / "data.csv", ["sigla_uf", "id_municipio", "taxa_aprovacao"]
    )
    storage = make_storage()
    with mock.patch.object(table_module, "Storage", return_value=storage):
        with mock.patch.object(
            table_module,
            "Table",
            return_value=make_table(staging_columns=COLUMNS),
        ):
            with pytest.raises(BaseDosDadosException):
                make_table(staging_columns=COLUMNS).append(path)
    storage.bucket.blob.assert_not_called()


# Auditing files already in the bucket


class FakeBlob:
    def __init__(self, name, content: bytes):
        self.name = name
        self.content = content
        self.size = len(content)
        self.ranges = []

    def download_as_bytes(self, start, end):
        self.ranges.append((start, end))
        return self.content[start : end + 1]


def make_audited_table(blobs, source_format="CSV"):
    table = make_table(staging_columns=COLUMNS)
    external_config = SimpleNamespace(
        source_format=source_format,
        source_uris=["gs://bucket/staging/dataset/table/*"],
        options=SimpleNamespace(field_delimiter=","),
    )
    table._get_table_obj = mock.Mock(
        return_value=SimpleNamespace(
            external_data_configuration=external_config
        )
    )
    client = mock.MagicMock()
    client.bucket.return_value.list_blobs.return_value = blobs
    table.__dict__["client"] = {"storage_staging": client}
    return table, client


def test_check_staging_headers_reports_divergent_files():
    good = FakeBlob(
        "staging/dataset/table/ano=2022/a.csv",
        b"id_municipio,sigla_uf,taxa_aprovacao\n1,SP,1\n",
    )
    bad = FakeBlob(
        "staging/dataset/table/ano=2023/a.csv",
        b"sigla_uf,id_municipio,taxa_aprovacao\nSP,1,1\n",
    )
    folder = FakeBlob("staging/dataset/table/", b"")
    table, client = make_audited_table([good, bad, folder])

    assert table.check_staging_headers() == [
        {
            "blob": bad.name,
            "columns": ["sigla_uf", "id_municipio", "taxa_aprovacao"],
        }
    ]
    client.bucket.return_value.list_blobs.assert_called_once_with(
        prefix="staging/dataset/table/"
    )
    with pytest.raises(BaseDosDadosException, match="1 of 2 files"):
        table.check_staging_headers(raise_on_mismatch=True)


def test_check_staging_headers_reads_only_the_first_line():
    blob = FakeBlob(
        "staging/dataset/table/a.csv",
        b"id_municipio,sigla_uf,taxa_aprovacao\n" + b"1,SP,1\n" * 100_000,
    )
    table, _ = make_audited_table([blob])
    assert table.check_staging_headers() == []
    assert blob.ranges == [(0, 64 * 1024 - 1)]


def test_check_staging_headers_skips_parquet_tables():
    table, client = make_audited_table([], source_format="PARQUET")
    assert table.check_staging_headers() == []
    client.bucket.assert_not_called()
