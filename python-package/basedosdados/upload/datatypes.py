"""
Class for define external and partiton configs for each datatype
"""

import csv
from pathlib import Path
from typing import Union

import pandas as pd
from google.cloud import bigquery

from basedosdados.exceptions import BaseDosDadosMissingDependencyException

try:
    import pandavro

    _avro_dependencies = True
except ImportError:
    _avro_dependencies = False

try:
    import pyarrow.parquet as pq

    _parquet_metadata = True
except ImportError:
    _parquet_metadata = False


def parse_csv_header(first_line: bytes, csv_delimiter: str = ",") -> list[str]:
    """
    Parse the header of a CSV file from the raw bytes of its first line.

    A UTF-8 byte order mark is dropped, and bytes that are not valid UTF-8 are
    replaced, so a file in another encoding still yields its (ASCII) column
    names.
    """
    line = first_line.decode("utf-8-sig", errors="replace").rstrip("\r\n")
    return next(csv.reader([line], delimiter=csv_delimiter), [])


def read_columns(
    path: Union[str, Path],
    source_format: str = "csv",
    csv_delimiter: str = ",",
) -> list[str]:
    """
    Read the column names of a data file without loading its rows.

    For CSV only the first line is read. For parquet only the file metadata is
    read, when pyarrow is available.
    """
    if source_format == "csv":
        with open(path, "rb") as file:
            return parse_csv_header(file.readline(), csv_delimiter)

    if source_format == "parquet" and _parquet_metadata:
        return list(pq.read_schema(str(path)).names)

    return Datatype(source_format=source_format).header(
        data_sample_path=path, csv_delimiter=csv_delimiter
    )


class Datatype:
    """
    Manage external and partition config
    """

    def __init__(
        self,
        dataset_id="",
        table_id="",
        schema=None,
        source_format="csv",
        csv_skip_leading_rows=1,
        csv_delimiter=",",
        csv_allow_jagged_rows=False,
        mode="staging",
        bucket_name=None,
        partitioned=False,
        biglake_connection_id=None,
    ):
        self.dataset_id = dataset_id.replace("_staging", "")
        self.schema = schema
        self.source_format = source_format
        self.csv_delimiter = csv_delimiter
        self.csv_skip_leading_rows = csv_skip_leading_rows
        self.csv_allow_jagged_rows = csv_allow_jagged_rows
        self.mode = mode
        self.uri = (
            f"gs://{bucket_name}/{self.mode}/{self.dataset_id}/{table_id}/*"
        )
        self.partitioned = partitioned
        self.biglake_connection_id = biglake_connection_id

    def header(self, data_sample_path, csv_delimiter: str = ","):
        """
        Retrieve the header of the data sample
        """

        if self.source_format == "csv":
            # Replace 'data_sample_path' with your actual file path
            with open(data_sample_path, "r", encoding="utf-8") as csv_file:
                csv_reader = csv.reader(csv_file, delimiter=csv_delimiter)
                return next(csv_reader)

        if self.source_format == "avro":
            if not _avro_dependencies:
                raise BaseDosDadosMissingDependencyException(
                    "Optional dependencies for handling AVRO files are not installed. "
                    'Please install basedosdados with the "avro" extra'
                )
            dataframe = pandavro.read_avro(str(data_sample_path))
            return list(dataframe.columns.values)
        if self.source_format == "parquet":
            dataframe = pd.read_parquet(str(data_sample_path))
            return list(dataframe.columns.values)
        raise NotImplementedError(
            "Base dos Dados just supports comma separated csv, avro and parquet files"
        )

    def partition(self):
        """
        Configure the partitioning of the table
        """
        hive_partitioning = bigquery.external_config.HivePartitioningOptions()
        hive_partitioning.mode = "STRINGS"
        hive_partitioning.source_uri_prefix = self.uri.replace("*", "")

        return hive_partitioning

    @property
    def external_config(self):
        """
        Configure the external table
        """
        if self.source_format == "csv":
            _external_config = bigquery.ExternalConfig("CSV")
            _external_config.options.skip_leading_rows = (
                self.csv_skip_leading_rows
            )
            _external_config.options.allow_quoted_newlines = True
            _external_config.options.allow_jagged_rows = True
            _external_config.autodetect = False
            _external_config.schema = self.schema
            _external_config.options.field_delimiter = self.csv_delimiter
        elif self.source_format == "avro":
            _external_config = bigquery.ExternalConfig("AVRO")
        elif self.source_format == "parquet":
            _external_config = bigquery.ExternalConfig("PARQUET")
        else:
            raise NotImplementedError(
                "Base dos Dados just supports csv, avro and parquet files"
            )
        _external_config.source_uris = self.uri
        if self.partitioned:
            _external_config.hive_partitioning = self.partition()

        if self.biglake_connection_id:
            _external_config.connection_id = self.biglake_connection_id
            # When using BigLake tables, schema must be provided to the `Table` object, not the
            # `ExternalConfig` object.
            _external_config.schema = None

        return _external_config
