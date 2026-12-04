"""
Importing the module will automatically import the submodules.
"""

from basedosdados._version import __version__
from basedosdados.backend import Backend
from basedosdados.constants import config, constants
from basedosdados.core.base import Base
from basedosdados.download.download import (
    download,
    read_sql,
    read_table,
    read_table_with_labels,
)
from basedosdados.download.metadata import (
    get_columns,
    get_datasets,
    get_tables,
    search,
)
from basedosdados.upload.connection import Connection
from basedosdados.upload.dataset import Dataset
from basedosdados.upload.storage import Storage
from basedosdados.upload.table import Table

__all__ = [
    "__version__",
    "Backend",
    "config",
    "constants",
    "Base",
    "download",
    "read_sql",
    "read_table",
    "read_table_with_labels",
    "get_columns",
    "get_datasets",
    "get_tables",
    "search",
    "Connection",
    "Dataset",
    "Storage",
    "Table",
]
