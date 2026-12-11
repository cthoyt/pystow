"""Utilities."""

from __future__ import annotations

import contextlib
import csv
import gzip
import io
import logging
import lzma
import os
import pickle
import shutil
import tarfile
import tempfile
import typing
import warnings
import zipfile
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from io import BytesIO, StringIO
from pathlib import Path, PurePath, PurePosixPath
from subprocess import check_output
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Literal,
    Protocol,
    TypeAlias,
    TypeVar,
    cast,
    overload,
)
from urllib.parse import urlparse
from uuid import uuid4

from tqdm.auto import tqdm

from .download import (
    DownloadBackend,
    DownloadError,
    DownloadKwargs,
    UnexpectedDirectoryError,
    download,
    download_from_google,
    download_from_s3,
)
from .env import (
    get_base,
    get_home,
    get_name,
    getenv_path,
    mkdir,
    mock_envvar,
    mock_home,
    use_appdirs,
)
from .hashing import (
    Hash,
    HexDigestError,
    HexDigestMismatch,
    get_hash_hexdigest,
    get_hashes,
    get_hexdigests_remote,
    get_offending_hexdigests,
    raise_on_digest_mismatch,
)
from .io_typing import (
    _OPERATION_TO_UNQUALIFIED_MODE,
    MODE_MAP,
    OPERATION_VALUES,
    REPRESENTATION_VALUES,
    REVERSE_MODE_MAP,
    InvalidOperationError,
    InvalidRepresentationError,
    Operation,
    Reader,
    Representation,
    Writer,
    ensure_sensible_default_encoding,
    ensure_sensible_newline,
    get_mode_pair,
)
from .iter import reyield
from .misc import tabulate_counter
from .pydantic_utils import (
    ModelValidateFailureAction,
    iter_pydantic_jsonl,
    iter_pydantic_tsv,
    model_dump_yaml,
    read_pydantic_json,
    read_pydantic_json_list,
    read_pydantic_jsonl,
    read_pydantic_tsv,
    read_pydantic_yaml,
    stream_write_pydantic_jsonl,
    write_pydantic_json,
    write_pydantic_json_list,
    write_pydantic_jsonl,
    write_pydantic_yaml,
)
from .safe_open import (
    OpenKwargs,
    Source,
    _wrap_binary_if_needed,
    is_url,
    open_inner_zipfile,
    open_url,
    safe_open,
    safe_open_dict_reader,
    safe_open_json,
    safe_open_yaml,
    safe_read_text,
    safe_write_text,
    write_json,
    write_yaml,
)
from .testing import requires_package
from ..constants import README_TEXT, TimeoutHint

if TYPE_CHECKING:
    import bs4
    import lxml.etree
    import numpy.typing
    import pandas
    import rdflib

__all__ = [
    "MODE_MAP",
    "OPERATION_VALUES",
    "REPRESENTATION_VALUES",
    "REVERSE_MODE_MAP",
    "ArchiveType",
    "DownloadBackend",
    "DownloadError",
    "DownloadKwargs",
    "Hash",
    "HeaderMismatchError",
    "HexDigestError",
    "HexDigestMismatch",
    "InvalidOperationError",
    "InvalidRepresentationError",
    "ModelValidateFailureAction",
    "Operation",
    "Reader",
    "Representation",
    "Source",
    "UnexpectedDirectory",
    "UnexpectedDirectoryError",
    "Writer",
    "download",
    "download_from_google",
    "download_from_s3",
    "get_base",
    "get_commit",
    "get_df_io",
    "get_hash_hexdigest",
    "get_hashes",
    "get_hexdigests_remote",
    "get_home",
    "get_mode_pair",
    "get_name",
    "get_np_io",
    "get_offending_hexdigests",
    "get_soup",
    "get_xml_root",
    "getenv_path",
    "gunzip",
    "gzip_compress",
    "is_url",
    "iter_pydantic_jsonl",
    "iter_pydantic_tsv",
    "iter_tarred_csvs",
    "iter_tarred_files",
    "iter_zipped_csvs",
    "iter_zipped_files",
    "iterparse_xml",
    "mkdir",
    "mock_envvar",
    "mock_home",
    "model_dump_yaml",
    "n",
    "name_from_s3_key",
    "name_from_url",
    "open_archive",
    "open_inner_tarfile",
    "open_inner_zipfile",
    "open_tarfile",
    "open_url",
    "open_zip_dict_reader",
    "open_zip_reader",
    "open_zip_writer",
    "open_zipfile",
    "path_to_sqlite",
    "raise_on_digest_mismatch",
    "read_lzma_csv",
    "read_pydantic_json",
    "read_pydantic_json_list",
    "read_pydantic_jsonl",
    "read_pydantic_tsv",
    "read_pydantic_yaml",
    "read_rdf",
    "read_rdflib",
    "read_tarfile_csv",
    "read_tarfile_xml",
    "read_xml",
    "read_zip_np",
    "read_zipfile_csv",
    "read_zipfile_rdf",
    "read_zipfile_xml",
    "requires_package",
    "reyield",
    "safe_open",
    "safe_open_dict_reader",
    "safe_open_dict_writer",
    "safe_open_json",
    "safe_open_reader",
    "safe_open_writer",
    "safe_open_yaml",
    "safe_read_text",
    "safe_tarfile_open",
    "safe_write_text",
    "safe_zipfile_open",
    "stream_write_pydantic_jsonl",
    "tabulate_counter",
    "tarfile_writestr",
    "use_appdirs",
    "write_json",
    "write_lzma_csv",
    "write_pickle_gz",
    "write_pydantic_json",
    "write_pydantic_json_list",
    "write_pydantic_jsonl",
    "write_pydantic_yaml",
    "write_rdflib",
    "write_tarfile_csv",
    "write_tarfile_xml",
    "write_yaml",
    "write_zipfile_csv",
    "write_zipfile_np",
    "write_zipfile_rdf",
    "write_zipfile_xml",
]

logger = logging.getLogger(__name__)

#: Backwards compatible name
UnexpectedDirectory = UnexpectedDirectoryError


def name_from_url(url: str) -> str:
    """Get the filename from the end of the URL.

    :param url: A URL

    :returns: The name of the file at the end of the URL
    """
    parse_result = urlparse(url)
    path = PurePosixPath(parse_result.path)
    name = path.name
    return name


def base_from_gzip_name(name: str) -> str:
    """Get the base name for a file after stripping the gz ending.

    :param name: The name of the gz file

    :returns: The cleaned name of the file, with no gz ending

    :raises ValueError: if the file does not end with ".gz"
    """
    if not name.endswith(".gz"):
        raise ValueError(f"Name does not end with .gz: {name}")
    return name[: -len(".gz")]


def name_from_s3_key(key: str) -> str:
    """Get the filename from the S3 key.

    :param key: A S3 path

    :returns: The name of the file
    """
    return key.split("/")[-1]


def n() -> str:
    """Get a random string for testing.

    :returns: A random string for testing purposes.
    """
    return str(uuid4())


def get_df_io(df: pandas.DataFrame, sep: str = "\t", index: bool = False, **kwargs: Any) -> BytesIO:
    """Get the dataframe as bytes.

    :param df: A dataframe
    :param sep: The separator in the dataframe. Overrides Pandas default to use a tab.
    :param index: Should the index be output? Overrides the Pandas default to be false.
    :param kwargs: Additional kwargs to pass to :func:`pandas.DataFrame.to_csv`.

    :returns: A bytes object that can be used as a file.
    """
    return io.BytesIO(df.to_csv(sep=sep, index=index, **kwargs).encode("utf-8"))


def get_np_io(arr: numpy.typing.ArrayLike, **kwargs: Any) -> BytesIO:
    """Get the numpy object as bytes.

    :param arr: Array-like
    :param kwargs: Additional kwargs to pass to :func:`numpy.save`.

    :returns: A bytes object that can be used as a file.
    """
    import numpy as np

    bio = BytesIO()
    np.save(bio, arr, **kwargs)
    bio.seek(0)
    return bio


def write_pickle_gz(
    obj: Any,
    path: str | Path,
    **kwargs: Any,
) -> None:
    """Write an object to a gzipped pickle.

    :param obj: The object to write
    :param path: The path of the file to write to
    :param kwargs: Additional kwargs to pass to :func:`pickle.dump`
    """
    with safe_open(path, representation="binary", operation="write") as file:
        pickle.dump(obj, file, **kwargs)


def write_lzma_csv(
    df: pandas.DataFrame,
    path: str | Path,
    sep: str = "\t",
    index: bool = False,
    **kwargs: Any,
) -> None:
    """Write a dataframe as an lzma-compressed file.

    :param df: A dataframe
    :param path: The path to the resulting LZMA compressed dataframe file
    :param sep: The separator in the dataframe. Overrides Pandas default to use a tab.
    :param index: Should the index be output? Overrides the Pandas default to be false.
    :param kwargs: Additional kwargs to pass to :func:`get_df_io` and transitively to
        :func:`pandas.DataFrame.to_csv`.
    """
    with lzma.open(path, "wb") as file:
        df.to_csv(file, sep=sep, index=index, **kwargs)


def read_lzma_csv(
    path: str | Path,
    sep: str = "\t",
    **kwargs: Any,
) -> pandas.DataFrame:
    """Read a dataframe from a lzma-compressed file.

    :param path: The path to the resulting LZMA compressed dataframe file
    :param sep: The separator in the dataframe. Overrides Pandas default to use a tab.
    :param kwargs: Additional kwargs to pass to :func:`get_df_io` and transitively to
        :func:`pandas.DataFrame.to_csv`.
    """
    import pandas as pd

    with lzma.open(path, "rb") as file:
        return pd.read_csv(file, sep=sep, **kwargs)


def write_zipfile_csv(
    df: pandas.DataFrame,
    path: str | Path,
    inner_path: str | PurePath,
    sep: str = "\t",
    index: bool = False,
    **kwargs: Any,
) -> None:
    """Write a dataframe to an inner CSV file to a zip archive.

    :param df: A dataframe
    :param path: The path to the resulting zip archive
    :param inner_path: The path inside the zip archive to write the dataframe
    :param sep: The separator in the dataframe. Overrides Pandas default to use a tab.
    :param index: Should the index be output? Overrides the Pandas default to be false.
    :param kwargs: Additional kwargs to pass to :func:`get_df_io` and transitively to
        :func:`pandas.DataFrame.to_csv`.
    """
    with open_zipfile(path, inner_path, operation="write", representation="binary") as file:
        df.to_csv(file, sep=sep, index=index, **kwargs)


def read_zipfile_csv(
    path: str | Path, inner_path: str | PurePath, sep: str = "\t", **kwargs: Any
) -> pandas.DataFrame:
    """Read an inner CSV file from a zip archive.

    :param path: The path to the zip archive
    :param inner_path: The path inside the zip archive to the dataframe
    :param sep: The separator in the dataframe. Overrides Pandas default to use a tab.
    :param kwargs: Additional kwargs to pass to :func:`pandas.read_csv`.

    :returns: A dataframe
    """
    import pandas as pd

    with open_zipfile(path, inner_path, representation="text", operation="read") as file:
        return pd.read_csv(file, sep=sep, **kwargs)


# docstr-coverage:excused `overload`
@typing.overload
@contextlib.contextmanager
def open_zipfile(
    path: str | Path,
    inner_path: str | PurePath,
    *,
    operation: Operation = ...,
    representation: Literal["text"] = ...,
    zipfile_kwargs: Mapping[str, Any] | None = ...,
    open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Generator[IO[str]]: ...


# docstr-coverage:excused `overload`
@typing.overload
@contextlib.contextmanager
def open_zipfile(
    path: str | Path,
    inner_path: str | PurePath,
    *,
    operation: Operation = ...,
    representation: Literal["binary"],
    zipfile_kwargs: Mapping[str, Any] | None = ...,
    open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Generator[IO[bytes]]: ...


@contextlib.contextmanager
def open_zipfile(
    path: str | Path,
    inner_path: str | PurePath,
    *,
    operation: Operation = "read",
    representation: Representation = "text",
    zipfile_kwargs: Mapping[str, Any] | None = None,
    open_kwargs: Mapping[str, Any] | None = None,
    encoding: str | None = None,
    newline: str | None = None,
) -> Generator[IO[str]] | Generator[IO[bytes]]:
    """Open a zipfile."""
    mode = _OPERATION_TO_UNQUALIFIED_MODE[operation]
    with (
        zipfile.ZipFile(file=path, mode=mode, **(zipfile_kwargs or {})) as zip_file,
        open_inner_zipfile(
            zip_file,
            inner_path,
            operation=operation,
            representation=representation,
            open_kwargs=open_kwargs,
            encoding=encoding,
            newline=newline,
        ) as file,
    ):
        yield file


# docstr-coverage:excused `overload`
@overload
@contextlib.contextmanager
def open_tarfile(
    path: str | Path,
    inner_path: str | PurePath,
    *,
    operation: Operation = ...,
    representation: Literal["binary"] = ...,
    open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Generator[IO[bytes]]: ...


# docstr-coverage:excused `overload`
@overload
@contextlib.contextmanager
def open_tarfile(
    path: str | Path,
    inner_path: str | PurePath,
    *,
    operation: Operation = ...,
    representation: Literal["text"],
    open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Generator[IO[str]]: ...


@contextlib.contextmanager
def open_tarfile(
    path: str | Path,
    inner_path: str | PurePath,
    *,
    operation: Operation = "read",
    representation: Representation = "binary",
    open_kwargs: Mapping[str, Any] | None = None,
    encoding: str | None = None,
    newline: str | None = None,
) -> Generator[IO[bytes]] | Generator[IO[str]]:
    """Open a tar file."""
    mode = _OPERATION_TO_UNQUALIFIED_MODE[operation]
    with (
        tarfile.open(path, mode, **(open_kwargs or {})) as tar_file,
        open_inner_tarfile(
            tar_file,
            inner_path,
            operation=operation,
            representation=representation,
            encoding=encoding,
            newline=newline,
        ) as file,
    ):
        yield file


# docstr-coverage:excused `overload`
@overload
@contextlib.contextmanager
def open_inner_tarfile(
    tar_file: tarfile.TarFile,
    inner_path: str | PurePath,
    *,
    operation: Operation = ...,
    representation: Literal["text"] = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Generator[IO[str]]: ...


# docstr-coverage:excused `overload`
@overload
@contextlib.contextmanager
def open_inner_tarfile(
    tar_file: tarfile.TarFile,
    inner_path: str | PurePath,
    *,
    operation: Operation = ...,
    representation: Literal["binary"],
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Generator[IO[bytes]]: ...


@contextlib.contextmanager
def open_inner_tarfile(
    tar_file: tarfile.TarFile,
    inner_path: str | PurePath,
    *,
    operation: Operation = "read",
    representation: Representation = "text",
    encoding: str | None = None,
    newline: str | None = None,
) -> Generator[IO[str]] | Generator[IO[bytes]]:
    """Open an inner tar file."""
    # by convention, paths inside tar files are POSIX-style, even on Windows
    inner_path = str(PurePosixPath(inner_path))
    encoding = ensure_sensible_default_encoding(encoding, representation=representation)
    newline = ensure_sensible_newline(newline, representation=representation)
    if operation == "read":
        member = tar_file.getmember(inner_path)
        file = tar_file.extractfile(member)
        if file is None:
            raise FileNotFoundError(f"could not find {inner_path} in tarfile {tar_file}")
        with _wrap_binary_if_needed(file, representation, encoding=encoding, newline=newline) as yf:
            yield yf
    elif operation == "write":
        if representation == "binary":
            file = BytesIO()
            yield file
            file.seek(0)
        elif representation == "text":
            sio = StringIO(newline=newline)
            yield sio
            sio.seek(0)
            file = BytesIO(sio.getvalue().encode(cast(str, encoding)))
        else:
            raise InvalidRepresentationError(representation)

        tarinfo = tarfile.TarInfo(name=inner_path)
        tarinfo.size = len(file.getbuffer())
        tar_file.addfile(tarinfo, file)
    else:
        raise InvalidOperationError(operation)


@contextlib.contextmanager
def open_zip_reader(
    path: str | Path, inner_path: str | PurePath, delimiter: str = "\t", **kwargs: Any
) -> Generator[Reader]:
    """Read an inner CSV file from a zip archive.

    :param path: The path to the zip archive
    :param inner_path: The path inside the zip archive to the CSV
    :param delimiter: The separator in the CSV. Defaults to tab.
    :param kwargs: Additional kwargs to pass to :func:`csv.reader`.

    :yields: A reader over the file (use as a context manager with ``with``)
    """
    with open_zipfile(path, inner_path, representation="text") as file:
        yield csv.reader(file, delimiter=delimiter, **kwargs)


@contextlib.contextmanager
def open_zip_dict_reader(
    path: str | Path, inner_path: str | PurePath, delimiter: str = "\t", **kwargs: Any
) -> Generator[csv.DictReader[str]]:
    """Read an inner CSV file from a zip archive.

    :param path: The path to the zip archive
    :param inner_path: The path inside the zip archive to the CSV
    :param delimiter: The separator in the CSV. Defaults to tab.
    :param kwargs: Additional kwargs to pass to :class:`csv.DictReader`.

    :yields: A dictionary reader over the file (use as a context manager with ``with``)
    """
    with open_zipfile(path, inner_path, representation="text") as file:
        yield csv.DictReader(file, delimiter=delimiter, **kwargs)


@contextlib.contextmanager
def open_zip_writer(
    path: str | Path, inner_path: str | PurePath, delimiter: str = "\t", **kwargs: Any
) -> Generator[Writer]:
    """Open a writer for an inner CSV file from a zip archive.

    :param path: The path to the zip archive
    :param inner_path: The path inside the zip archive to the CSV
    :param delimiter: The separator in the CSV. Defaults to tab.
    :param kwargs: Additional kwargs to pass to :func:`csv.writer`.

    :yields: A writer over the file (use as a context manager with ``with``)
    """
    with open_zipfile(path, inner_path, operation="write", representation="text") as file:
        yield csv.writer(file, delimiter=delimiter, **kwargs)


def write_zipfile_xml(
    element_tree: lxml.etree.ElementTree,
    path: str | Path,
    inner_path: str | PurePath,
    **kwargs: Any,
) -> None:
    """Write an XML element tree to an inner XML file to a zip archive.

    :param element_tree: An XML element tree
    :param path: The path to the resulting zip archive
    :param inner_path: The path inside the zip archive to write the XML element
    :param kwargs: Additional kwargs to pass to :func:`lxml.etree.tostring`
    """
    from lxml import etree

    kwargs.setdefault("pretty_print", True)
    with open_zipfile(path, inner_path, operation="write", representation="binary") as file:
        file.write(etree.tostring(element_tree, **kwargs))


def read_xml(
    source: Source, /, *, open_kwargs: dict[str, Any] | None = None, **kwargs: Any
) -> lxml.etree.ElementTree:
    """Read an XML element tree.

    :param source: The path to or a file-like object representing an XML file
    :param kwargs: Additional kwargs to pass to :func:`lxml.etree.parse`.

    :returns: An element tree
    """
    from lxml import etree

    with safe_open(source, representation="binary") as file:
        return etree.parse(file, **kwargs)


def get_xml_root(source: Source, /, **kwargs: Any) -> lxml.etree.Element:
    """Read an XML element tree then get the root element.

    :param source: The path to or a file-like object representing an XML file
    :param kwargs: Additional kwargs to pass to :func:`lxml.etree.parse`.

    :returns: The root element from the element tree
    """
    return read_xml(source, **kwargs).getroot()


def iterparse_xml(source: Source, /, tag: str | tuple[str, ...], **kwargs: Any) -> Iterable[Any]:
    """Parse the given tags, iteratively."""
    from lxml import etree

    with safe_open(source, representation="binary") as file:
        yield from etree.iterparse(file, tag=tag, **kwargs)


def read_zipfile_xml(
    path: str | Path, inner_path: str | PurePath, **kwargs: Any
) -> lxml.etree.ElementTree:
    """Read an inner XML file from a zip archive.

    :param path: The path to the zip archive
    :param inner_path: The path inside the zip archive to the xml file
    :param kwargs: Additional kwargs to pass to :func:`lxml.etree.parse`

    :returns: An XML element tree
    """
    from lxml import etree

    with open_zipfile(path, inner_path, operation="read", representation="binary") as file:
        return etree.parse(file, **kwargs)


def write_zipfile_np(
    arr: numpy.typing.ArrayLike,
    path: str | Path,
    inner_path: str | PurePath,
    **kwargs: Any,
) -> None:
    """Write a dataframe to an inner CSV file to a zip archive.

    :param arr: Array-like
    :param path: The path to the resulting zip archive
    :param inner_path: The path inside the zip archive to write the dataframe
    :param kwargs: Additional kwargs to pass to :func:`get_np_io` and transitively to
        :func:`numpy.save`.
    """
    import numpy as np

    with open_zipfile(path, inner_path, operation="write", representation="binary") as file:
        np.save(file, arr, **kwargs)


def read_zip_np(
    path: str | Path, inner_path: str | PurePath, **kwargs: Any
) -> numpy.typing.ArrayLike:
    """Read an inner numpy array-like from a zip archive.

    :param path: The path to the zip archive
    :param inner_path: The path inside the zip archive to the dataframe
    :param kwargs: Additional kwargs to pass to :func:`numpy.load`.

    :returns: A numpy array or other object
    """
    import numpy as np

    with open_zipfile(path, inner_path, operation="read", representation="binary") as file:
        return cast(np.typing.ArrayLike, np.load(file, **kwargs))


def read_zipfile_rdf(path: str | Path, inner_path: str | PurePath, **kwargs: Any) -> rdflib.Graph:
    """Read an inner RDF file from a zip archive.

    :param path: The path to the zip archive
    :param inner_path: The path inside the zip archive to the dataframe
    :param kwargs: Additional kwargs to pass to :meth:`rdflib.Graph.parse`.

    :returns: A graph
    """
    with open_zipfile(path, inner_path, operation="read", representation="binary") as file:
        return read_rdflib(file, **kwargs)


def write_zipfile_rdf(
    graph: rdflib.Graph, path: str | Path, inner_path: str | PurePath, **kwargs: Any
) -> None:
    """Read an inner RDF file from a zip archive.

    :param graph: The graph to write
    :param path: The path to the zip archive
    :param inner_path: The path inside the zip archive to the dataframe
    :param kwargs: Additional kwargs to pass to :meth:`rdflib.Graph.parse`.
    """
    with open_zipfile(path, inner_path, operation="write", representation="binary") as file:
        graph.serialize(file, **kwargs)


def write_tarfile_csv(
    df: pandas.DataFrame,
    path: str | Path,
    inner_path: str | PurePath,
    sep: str = "\t",
    index: bool = False,
    **kwargs: Any,
) -> None:
    """Write a dataframe to an inner CSV file from a tar archive.

    :param df: A dataframe
    :param path: The path to the resulting tar archive
    :param inner_path: The path inside the tar archive to write the dataframe
    :param sep: The separator in the dataframe. Overrides Pandas default to use a tab.
    :param index: Should the index be output? Overrides the Pandas default to be false.
    :param kwargs: Additional kwargs to pass to :func:`get_df_io` and transitively to
        :func:`pandas.DataFrame.to_csv`.
    """
    with open_tarfile(path, inner_path, operation="write") as file:
        df.to_csv(file, sep=sep, index=index, **kwargs)


def write_tarfile_xml(
    element_tree: lxml.etree.ElementTree,
    path: str | Path,
    inner_path: str | PurePath,
    **kwargs: Any,
) -> None:
    """Write an XML document a tar archive.

    :param element_tree: An element
    :param path: The path to the resulting tar archive
    :param inner_path: The path inside the tar archive to write the dataframe
    :param kwargs: Additional kwargs to pass to :func:`lxml.etree.tostring`
    """
    from lxml import etree

    kwargs.setdefault("pretty_print", True)

    with open_tarfile(path, inner_path, operation="write") as file:
        file.write(etree.tostring(element_tree, **kwargs))


def read_tarfile_csv(
    path: str | Path, inner_path: str | PurePath, sep: str = "\t", **kwargs: Any
) -> pandas.DataFrame:
    """Read an inner CSV file from a tar archive.

    :param path: The path to the tar archive
    :param inner_path: The path inside the tar archive to the dataframe
    :param sep: The separator in the dataframe. Overrides Pandas default to use a tab.
    :param kwargs: Additional kwargs to pass to :func:`pandas.read_csv`.

    :returns: A dataframe
    """
    import pandas as pd

    with open_tarfile(path, inner_path) as file:
        return pd.read_csv(file, sep=sep, **kwargs)


def read_tarfile_xml(
    path: str | Path, inner_path: str | PurePath, **kwargs: Any
) -> lxml.etree.ElementTree:
    """Read an inner XML file from a tar archive.

    :param path: The path to the tar archive
    :param inner_path: The path inside the tar archive to the xml file
    :param kwargs: Additional kwargs to pass to :func:`lxml.etree.parse`

    :returns: An XML element tree
    """
    from lxml import etree

    with open_tarfile(path, inner_path) as file:
        return etree.parse(file, **kwargs)


def read_rdf(source: Source, /, **kwargs: Any) -> rdflib.Graph:
    """Read an RDF file with :mod:`rdflib` via :func:`read_rdflib`."""
    warnings.warn(
        "use read_rdflib() instead - this new function has a more precise name",
        DeprecationWarning,
        stacklevel=2,
    )
    return read_rdflib(source, **kwargs)


def read_rdflib(
    source: Source, /, open_kwargs: OpenKwargs | None = None, **kwargs: Any
) -> rdflib.Graph:
    """Read an RDF file with :mod:`rdflib`.

    :param source: The path to the RDF file or file-like object
    :param open_kwargs: keyword arguments to pass to :func:`safe_open`
    :param kwargs: keyword arguments to pass to :func:`rdflib.Graph.parse`

    :returns: A parsed RDF graph
    """
    import rdflib

    graph = rdflib.Graph()
    with safe_open(
        source, representation="binary", operation="read", **(open_kwargs or {})
    ) as file:
        graph.parse(file, **kwargs)
    return graph


def write_rdflib(
    graph: rdflib.Graph,
    path: Source,
    *,
    format: str | None = None,
    base: str | None = None,
    **kwargs: Any,
) -> None:
    """Write an RDF file with :mod:`rdflib`.

    :param graph: The RDF graph
    :param path: The path to the RDF file
    :param format: The format to write the RDF to. Defaults to ttl
    :param base: The base IRI for formats that support it
    :param kwargs: Additional keyword arguments to pass to :func:`rdflib.Graph.serialize`
    """
    with safe_open(path, representation="binary", operation="write") as file:
        graph.serialize(file, format=format or "ttl", base=base, **kwargs)


def write_sql(df: pandas.DataFrame, name: str, path: str | Path, **kwargs: Any) -> None:
    """Write a dataframe as a SQL table.

    :param df: A dataframe
    :param name: The table the database to write to
    :param path: The path to the resulting tar archive
    :param kwargs: Additional keyword arguments to pass to
        :meth:`pandas.DataFrame.to_sql`
    """
    import sqlite3

    with contextlib.closing(sqlite3.connect(path)) as conn:
        df.to_sql(name, conn, **kwargs)


def get_commit(org: str, repo: str, provider: str = "git") -> str:
    """Get last commit hash for the given repo.

    :param org: The GitHub organization or owner
    :param repo: The GitHub repository name
    :param provider: The method for getting the most recent commit

    :returns: A commit hash's hex digest as a string

    :raises ValueError: if an invalid provider is given
    """
    if provider == "git":
        output = check_output(["git", "ls-remote", f"https://github.com/{org}/{repo}"])  # noqa
        lines = (line.strip().split("\t") for line in output.decode("utf8").splitlines())
        rv = next(line[0] for line in lines if line[1] == "HEAD")
    elif provider == "github":
        url = f"https://api.github.com/repos/{org}/{repo}/branches/master"
        res_json = safe_open_json(url)
        rv = res_json["commit"]["sha"]
    else:
        raise ValueError(f"invalid implementation: {provider}")
    return rv


def ensure_readme() -> None:
    """Ensure there's a README in the PyStow data directory.

    :raises PermissionError: If the script calling this function does not have adequate
        permissions to write a file into the PyStow home directory.
    """
    try:
        readme_path = get_home(ensure_exists=True).joinpath("README.md")
    except PermissionError as e:
        raise PermissionError(
            "PyStow was not able to create its home directory in due to a lack of "
            "permissions. This can happen, e.g., if you're working on a server where you don't "
            "have full rights. See https://pystow.readthedocs.io/en/latest/installation.html#"
            "configuration for instructions on choosing a different home folder location for "
            "PyStow to somewhere where you have write permissions."
        ) from e
    if readme_path.is_file():
        return
    with readme_path.open("w", encoding="utf8") as file:
        print(README_TEXT, file=file)


def path_to_sqlite(path: str | Path) -> str:
    """Convert a path to a SQLite connection string.

    :param path: A path to a SQLite database file

    :returns: A standard connection string to the database
    """
    path = Path(path).expanduser().resolve()
    return f"sqlite:///{path.as_posix()}"


def gunzip(source: str | Path, target: str | Path | None = None, *, cleanup: bool = False) -> Path:
    """Unzip a file in the source to the target.

    :param source: The path to an input file
    :param target: The path to an output file
    :param cleanup: Whether to clean the output file
    """
    source = Path(source).expanduser().resolve()
    if target is None:
        raise NotImplementedError
    else:
        target = Path(target).expanduser().resolve()
    with tempfile.TemporaryDirectory() as tmpdir:
        target_tmp = Path(tmpdir).joinpath(target.name)
        try:
            with gzip.open(source, "rb") as in_file, target_tmp.open("wb") as out_file:
                shutil.copyfileobj(in_file, out_file)
            os.replace(target_tmp, target)
        finally:
            if cleanup:
                source.unlink()
    return target


def gzip_compress(
    source: str | Path, *, target: str | Path | None = None, cleanup: bool = False
) -> Path:
    """Compress a file, then delete the original."""
    source = Path(source).expanduser().resolve()
    if target is None:
        target = source.with_suffix(source.suffix + ".gz")
    else:
        target = Path(target).expanduser().resolve()
    with open(source, "rb") as in_file, gzip.open(target, "wb") as out_file:
        shutil.copyfileobj(in_file, out_file)
    if cleanup:
        source.unlink()
    return target


class BatchedWriter:
    """Wrap a writer for batching."""

    writer: Writer
    batch_size: int
    batch: list[Iterable[Any]]

    def __init__(self, writer: Writer, batch_size: int) -> None:
        """Initialize the batched writer."""
        self.writer = writer
        self.batch_size = batch_size
        self.batch = []

    def writerow(self, row: Iterable[Any], /) -> None:
        """Write a single row to the batch."""
        self.batch.append(row)
        if len(self.batch) >= self.batch_size:
            self.flush()

    def writerows(self, rows: Iterable[Iterable[Any]], /) -> None:
        """Write multiple rows to the batch."""
        # TODO get fancy and only fill up the batch
        #  then batch on the rows themselves
        self.batch.extend(rows)
        if len(self.batch) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        """Write the rest of the remaining batch."""
        self.writer.writerows(self.batch)
        self.batch.clear()


@contextlib.contextmanager
def safe_open_writer(
    source: Source,
    /,
    *,
    delimiter: str = "\t",
    buffering: int | None = None,
    batch_size: int | None = None,
    **kwargs: Any,
) -> Generator[Writer]:
    """Open a CSV writer, wrapping :func:`csv.writer`.

    :param source: A path to a file, or an already open IO object
    :param delimiter: The delimiter for writing to CSV
    :param buffering: The buffer size for the file. If not given, defaults to -1, which
        opens in unbuffered mode
    :param batch_size: The number of rows to write in each batch. If you're using this,
        it's probably also good to add ``buffering=1024*1024`` to the file opener
    :param kwargs: Keyword arguments to pass to :func:`csv.writer`

    :yields: A CSV writer object, constructed from :func:`csv.writer`
    """
    with safe_open(source, operation="write", representation="text", buffering=buffering) as file:
        writer = csv.writer(file, delimiter=delimiter, **kwargs)
        if batch_size is not None:
            batched_writer = BatchedWriter(writer, batch_size)
            # cast because the batched writer object is a duck
            yield cast(Writer, batched_writer)
            # make sure there's a final flush of any remaining rows
            batched_writer.flush()
        else:
            yield writer


@contextlib.contextmanager
def safe_open_dict_writer(
    source: Source,
    /,
    fieldnames: typing.Sequence[str],
    *,
    delimiter: str = "\t",
    **kwargs: Any,
) -> Generator[csv.DictWriter[str]]:
    """Open a CSV dictionary writer, wrapping :func:`csv.DictWriter`.

    :param source: A path to a file, or an already open text-based IO object
    :param fieldnames: A path to a file, or an already open text-based IO object
    :param delimiter: The delimiter for writing to CSV
    :param kwargs: Keyword arguments to pass to :func:`csv.DictWriter`

    :yields: A CSV dictionary writer object, constructed from :func:`csv.DictWriter`
    """
    with safe_open(source, operation="write", representation="text", newline="") as file:
        yield csv.DictWriter(file, fieldnames, delimiter=delimiter, **kwargs)


@contextlib.contextmanager
def safe_open_reader(
    source: Source, /, *, delimiter: str = "\t", **kwargs: Any
) -> Generator[Reader]:
    """Open a CSV reader, wrapping :func:`csv.reader`.

    :param source: A path to a file, or an already open IO object
    :param delimiter: The delimiter for writing to CSV
    :param kwargs: Keyword arguments to pass to :func:`csv.reader`

    :yields: A CSV reader object, constructed from :func:`csv.reader`
    """
    with safe_open(source, operation="read", representation="text", newline="") as file:
        yield csv.reader(file, delimiter=delimiter, **kwargs)


def get_soup(
    url: str,
    *,
    verify: bool = True,
    timeout: TimeoutHint | None = None,
    user_agent: str | None = None,
) -> bs4.BeautifulSoup:
    """Get a beautiful soup parsed version of the given web page.

    :param url: The URL to download and parse with BeautifulSoup
    :param verify: Should SSL be used? This is almost always true, except for Ensembl,
        which makes a big pain
    :param timeout: How many integer seconds to wait for a response? Defaults to 15 if
        none given.
    :param user_agent: A custom user-agent to set, e.g., to avoid anti-crawling
        mechanisms

    :returns: A BeautifulSoup object
    """
    import requests
    from bs4 import BeautifulSoup

    headers = {}
    if user_agent:
        headers["User-Agent"] = user_agent
    res = requests.get(url, verify=verify, timeout=timeout or 15, headers=headers)
    soup = BeautifulSoup(res.text, features="html.parser")
    return soup


ArchiveType_contra = TypeVar("ArchiveType_contra", contravariant=True)
ArchiveInfo_co = TypeVar("ArchiveInfo_co", covariant=True)
Predicate: TypeAlias = Callable[[ArchiveInfo_co], bool]


class ArchivedFileIterator(Protocol[ArchiveType_contra, ArchiveInfo_co]):
    """A protocol for opening files in an archive."""

    # docstr-coverage:excused `overload`
    @overload
    def __call__(
        self,
        path: str | Path | ArchiveType_contra,
        *,
        representation: Literal["binary"] = ...,
        progress: bool = ...,
        tqdm_kwargs: Mapping[str, Any] | None = ...,
        keep: Predicate[ArchiveInfo_co] | None = ...,
        open_kwargs: Mapping[str, Any] | None = ...,
        encoding: str | None = ...,
        newline: str | None = ...,
    ) -> Iterable[IO[bytes]]: ...

    # docstr-coverage:excused `overload`
    @overload
    def __call__(
        self,
        path: str | Path | ArchiveType_contra,
        *,
        representation: Literal["text"] = ...,
        progress: bool = ...,
        tqdm_kwargs: Mapping[str, Any] | None = ...,
        keep: Predicate[ArchiveInfo_co] | None = ...,
        open_kwargs: Mapping[str, Any] | None = ...,
        encoding: str | None = ...,
        newline: str | None = ...,
    ) -> Iterable[IO[str]]: ...

    def __call__(
        self,
        path: str | Path | ArchiveType_contra,
        *,
        representation: Representation = ...,
        progress: bool = True,
        tqdm_kwargs: Mapping[str, Any] | None = ...,
        keep: Predicate[ArchiveInfo_co] | None = ...,
        open_kwargs: Mapping[str, Any] | None = None,
        encoding: str | None = ...,
        newline: str | None = ...,
    ) -> Iterable[IO[str]] | Iterable[IO[bytes]]: ...


# docstr-coverage:excused `overload`
@overload
def iter_tarred_files(
    path: str | Path | tarfile.TarFile,
    *,
    representation: Literal["binary"] = ...,
    progress: bool = ...,
    tqdm_kwargs: Mapping[str, Any] | None = ...,
    keep: Predicate[tarfile.TarInfo] | None = ...,
    open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Iterable[IO[bytes]]: ...


# docstr-coverage:excused `overload`
@overload
def iter_tarred_files(
    path: str | Path | tarfile.TarFile,
    *,
    representation: Literal["text"] = ...,
    progress: bool = ...,
    tqdm_kwargs: Mapping[str, Any] | None = ...,
    keep: Predicate[tarfile.TarInfo] | None = ...,
    open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Iterable[IO[str]]: ...


def iter_tarred_files(
    path: str | Path | tarfile.TarFile,
    *,
    representation: Representation = "text",
    progress: bool = True,
    tqdm_kwargs: Mapping[str, Any] | None = None,
    keep: Predicate[tarfile.TarInfo] | None = None,
    open_kwargs: Mapping[str, Any] | None = None,
    encoding: str | None = None,
    newline: str | None = None,
) -> Iterable[IO[str]] | Iterable[IO[bytes]]:
    """Iterate over opened files in a tar archive in read mode."""
    encoding = ensure_sensible_default_encoding(encoding, representation=representation)
    newline = ensure_sensible_newline(newline, representation=representation)
    with safe_tarfile_open(path) as tar_file:
        _tqdm_kwargs: dict[str, Any] = {
            "unit": "file",
            "unit_scale": True,
        }
        if isinstance(tar_file.name, str | Path):
            _tqdm_kwargs["desc"] = f"reading {Path(tar_file.name).name}"
        if tqdm_kwargs is not None:
            _tqdm_kwargs.update(tqdm_kwargs)
        for member in tqdm(tar_file.getmembers(), disable=not progress, **_tqdm_kwargs):
            if keep is not None and not keep(member):
                continue
            match tar_file.extractfile(member, **(open_kwargs or {})):
                case None:
                    continue
                case io.BufferedReader() as reader:
                    if representation == "text":
                        yield io.TextIOWrapper(reader, encoding=encoding, newline=newline)
                    else:
                        yield reader


@contextlib.contextmanager
def safe_tarfile_open(
    tar_file: str | Path | tarfile.TarFile,
) -> Generator[tarfile.TarFile]:
    """Open a tar archive safely."""
    if isinstance(tar_file, str | Path):
        with tarfile.open(Path(tar_file).expanduser().resolve(), mode="r") as yv:
            yield yv
    else:
        yield tar_file


ReturnType: TypeAlias = Literal["sequence", "record"]


# docstr-coverage:excused `overload`
@overload
def iter_tarred_csvs(
    path: str | Path | tarfile.TarFile,
    *,
    progress: bool = ...,
    return_type: Literal["sequence"] = ...,
    max_line_length: int | None = ...,
) -> Iterable[Sequence[str]]: ...


# docstr-coverage:excused `overload`
@overload
def iter_tarred_csvs(
    path: str | Path | tarfile.TarFile,
    *,
    progress: bool = ...,
    return_type: Literal["record"] = ...,
    max_line_length: int | None = ...,
) -> Iterable[dict[str, Any]]: ...


def iter_tarred_csvs(
    path: str | Path | tarfile.TarFile,
    *,
    progress: bool = True,
    return_type: ReturnType = "sequence",
    tqdm_kwargs: Mapping[str, Any] | None = None,
    max_line_length: int | None = None,
    encoding: str | None = None,
) -> Iterable[Sequence[str]] | Iterable[dict[str, Any]]:
    """Iterate over the lines from tarred CSV files."""
    yield from _iter_archived_csvs(
        path,
        progress=progress,
        return_type=return_type,
        iter_files=iter_tarred_files,
        keep=_keep_tar_info_csv,
        tqdm_kwargs=tqdm_kwargs,
        max_line_length=max_line_length,
        encoding=encoding,
    )


def _keep_tar_info_csv(tar_info: tarfile.TarInfo) -> bool:
    return tar_info.name.endswith(".csv")


# docstr-coverage:excused `overload`
@overload
def iter_zipped_files(
    path: str | Path | zipfile.ZipFile,
    *,
    representation: Literal["binary"] = ...,
    progress: bool = ...,
    tqdm_kwargs: Mapping[str, Any] | None = ...,
    keep: Predicate[zipfile.ZipInfo] | None = ...,
    open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Iterable[IO[bytes]]: ...


# docstr-coverage:excused `overload`
@overload
def iter_zipped_files(
    path: str | Path | zipfile.ZipFile,
    *,
    representation: Literal["text"] = ...,
    progress: bool = ...,
    tqdm_kwargs: Mapping[str, Any] | None = ...,
    keep: Predicate[zipfile.ZipInfo] | None = ...,
    open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Iterable[IO[str]]: ...


def iter_zipped_files(
    path: str | Path | zipfile.ZipFile,
    *,
    representation: Representation = "text",
    progress: bool = True,
    tqdm_kwargs: Mapping[str, Any] | None = None,
    keep: Predicate[zipfile.ZipInfo] | None = None,
    open_kwargs: Mapping[str, Any] | None = None,
    encoding: str | None = None,
    newline: str | None = None,
) -> Iterable[IO[str]] | Iterable[IO[bytes]]:
    """Iterate over opened files in a zip file in read mode."""
    with safe_zipfile_open(path) as zip_file:
        _tqdm_kwargs = {
            "desc": f"reading {zip_file.filename}",
            "unit": "file",
            "unit_scale": True,
        }
        if tqdm_kwargs is not None:
            _tqdm_kwargs.update(tqdm_kwargs)
        for info in tqdm(zip_file.infolist(), disable=not progress, **_tqdm_kwargs):
            if keep is not None and not keep(info):
                continue
            with open_inner_zipfile(
                zip_file,
                info.filename,
                operation="read",
                representation=representation,
                open_kwargs=open_kwargs,
                encoding=encoding,
                newline=newline,
            ) as file:
                yield file


@contextlib.contextmanager
def safe_zipfile_open(
    zip_file: str | Path | zipfile.ZipFile,
) -> Generator[zipfile.ZipFile]:
    """Open a zip archive safely."""
    if isinstance(zip_file, str | Path):
        with zipfile.ZipFile(Path(zip_file).expanduser().resolve(), mode="r") as yv:
            yield yv
    else:
        yield zip_file


# docstr-coverage:excused `overload`
@overload
def iter_zipped_csvs(
    path: str | Path | zipfile.ZipFile,
    *,
    progress: bool = ...,
    return_type: Literal["sequence"] = ...,
    tqdm_kwargs: Mapping[str, Any] | None = ...,
    max_line_length: int | None = ...,
) -> Iterable[Sequence[str]]: ...


# docstr-coverage:excused `overload`
@overload
def iter_zipped_csvs(
    path: str | Path | zipfile.ZipFile,
    *,
    progress: bool = ...,
    return_type: Literal["record"] = ...,
    tqdm_kwargs: Mapping[str, Any] | None = ...,
    max_line_length: int | None = ...,
) -> Iterable[dict[str, Any]]: ...


def iter_zipped_csvs(
    path: str | Path | zipfile.ZipFile,
    *,
    progress: bool = True,
    return_type: ReturnType = "sequence",
    tqdm_kwargs: Mapping[str, Any] | None = None,
    max_line_length: int | None = None,
    encoding: str | None = None,
) -> Iterable[Sequence[str]] | Iterable[dict[str, Any]]:
    """Iterate over the lines from zipped CSV files."""
    yield from _iter_archived_csvs(
        path,
        progress=progress,
        return_type=return_type,
        iter_files=iter_zipped_files,
        keep=_keep_zip_info_csv,
        tqdm_kwargs=tqdm_kwargs,
        max_line_length=max_line_length,
        encoding=encoding,
    )


def _keep_zip_info_csv(zip_info: zipfile.ZipInfo) -> bool:
    return zip_info.filename.endswith(".csv")


def _iter_archived_csvs(
    path: str | Path | ArchiveType_contra,
    *,
    progress: bool = True,
    tqdm_kwargs: Mapping[str, Any] | None = None,
    keep: Predicate[ArchiveInfo_co] | None = None,
    return_type: ReturnType = "sequence",
    iter_files: ArchivedFileIterator[ArchiveType_contra, ArchiveInfo_co],
    max_line_length: int | None = None,
    encoding: str | None = None,
) -> Iterable[Sequence[str]] | Iterable[dict[str, Any]]:
    """Iterate over the lines from zipped CSV files."""
    header: Sequence[str] | None = None
    for file in iter_files(
        path,
        representation="text",
        progress=progress,
        tqdm_kwargs=tqdm_kwargs,
        keep=keep,
        encoding=encoding,
        newline="",
    ):
        filename = file.name
        if max_line_length is not None:
            # this will break everything if there's an issue in the
            # header, but we aren't going to consider that case
            it = _cut_long_lines(file, max_line_length, filename)
        else:
            it = file

        reader: csv.DictReader[str] | Reader
        match return_type:
            case "sequence":
                reader = csv.reader(it)
            case "record":
                reader = csv.DictReader(it)
            case _:
                raise ValueError(f"unrecognized return type {return_type}")
        if header is None:
            header = _get_header(reader)
        elif (current_header := _get_header(reader)) != header:
            raise HeaderMismatchError(header, current_header)
        rv = tqdm(
            reader,
            disable=not progress,
            leave=False,
            desc=f"reading {filename}",
            unit="row",
            unit_scale=True,
        )
        yield from rv


def _cut_long_lines(it: Iterable[str], max_length: int, name: str) -> Iterable[str]:
    for i, line in enumerate(it):
        if len(line) > max_length:
            tqdm.write(f"[{name}:{i:,}] line of length {len(line):,} is too long: {line[:100]}")
            continue
        yield line


def _get_header(reader: csv.DictReader[str] | Reader) -> Sequence[str]:
    if isinstance(reader, csv.DictReader):
        return cast(Sequence[str], reader.fieldnames)
    else:
        return next(reader)


class HeaderMismatchError(ValueError):
    """Raised when the current header in an archive of CSVs is different than the original."""

    def __init__(self, original: Sequence[str], current: Sequence[str]) -> None:
        """Instantiate the error."""
        self.original = original
        self.current = current

    def __str__(self) -> str:
        return (
            f"header mismatch. first header was {self.original} "
            f"and current header is {self.current}"
        )


def tarfile_writestr(tar_file: tarfile.TarFile, filename: str, data: str) -> None:
    """Write text to a tarfile."""
    # TODO later, combine with other tarfile writing
    tarfile_write_bytes(tar_file, filename, data.encode("utf-8"))


def tarfile_write_bytes(tar_file: tarfile.TarFile, filename: str, data: bytes) -> None:
    """Write bytes to a tarfile."""
    tar_info = tarfile.TarInfo(name=filename)
    tar_info.size = len(data)
    tar_file.addfile(tar_info, io.BytesIO(data))


#: The archive type
ArchiveType: TypeAlias = Literal["tar", "zip"]


# docstr-coverage:excused `overload`
@overload
@contextlib.contextmanager
def open_archive(
    path: str | Path,
    inner_path: str | PurePath,
    *,
    archive_type: ArchiveType,
    operation: Operation = ...,
    representation: Literal["text"] = ...,
    outer_open_kwargs: Mapping[str, Any] | None = ...,
    inner_open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Generator[IO[str]]: ...


# docstr-coverage:excused `overload`
@overload
@contextlib.contextmanager
def open_archive(
    path: str | Path,
    inner_path: str | PurePath,
    *,
    archive_type: ArchiveType,
    operation: Operation = ...,
    representation: Literal["binary"],
    outer_open_kwargs: Mapping[str, Any] | None = ...,
    inner_open_kwargs: Mapping[str, Any] | None = ...,
    encoding: str | None = ...,
    newline: str | None = ...,
) -> Generator[IO[bytes]]: ...


@contextlib.contextmanager
def open_archive(
    path: str | Path,
    inner_path: str | PurePath,
    *,
    archive_type: ArchiveType,
    operation: Operation = "read",
    representation: Representation = "text",
    outer_open_kwargs: Mapping[str, Any] | None = None,
    inner_open_kwargs: Mapping[str, Any] | None = None,
    encoding: str | None = None,
    newline: str | None = None,
) -> Generator[IO[str] | IO[bytes]]:
    """Open an archived file."""
    if archive_type == "tar":
        with open_tarfile(
            path,
            inner_path,
            operation=operation,
            representation=representation,
            open_kwargs=outer_open_kwargs,
            encoding=encoding,
            newline=newline,
        ) as file:
            yield file
    elif archive_type == "zip":
        with open_zipfile(
            path,
            inner_path,
            operation=operation,
            representation=representation,
            zipfile_kwargs=outer_open_kwargs,
            open_kwargs=inner_open_kwargs,
            encoding=encoding,
            newline=newline,
        ) as file:
            yield file
    else:
        raise ValueError(f"unrecognized archive type: {archive_type}")
