"""Tests for utilities."""

from __future__ import annotations

import gzip
import hashlib
import io
import itertools as itt
import os
import tarfile
import tempfile
import unittest
import zipfile
from collections import Counter
from collections.abc import Callable
from functools import wraps
from pathlib import Path
from typing import ParamSpec, TypeVar
from unittest.mock import patch

import numpy as np
import pandas as pd
import rdflib
import requests
import requests.exceptions
from lxml import etree
from requests_file import FileAdapter

from pystow import utils
from pystow.github import get_default_branch, get_repository
from pystow.utils import (
    DownloadError,
    HexDigestError,
    download,
    get_hash_hexdigest,
    get_hexdigests_remote,
    getenv_path,
    gunzip,
    gzip_compress,
    is_url,
    iter_tarred_csvs,
    iter_zipped_csvs,
    mkdir,
    mock_envvar,
    n,
    name_from_url,
    open_tarfile,
    open_url,
    open_zip_reader,
    open_zip_writer,
    open_zipfile,
    read_lzma_csv,
    read_tarfile_csv,
    read_tarfile_xml,
    read_zip_np,
    read_zipfile_csv,
    read_zipfile_rdf,
    read_zipfile_xml,
    safe_open,
    safe_open_dict_reader,
    safe_open_json,
    safe_open_reader,
    safe_open_writer,
    safe_open_yaml,
    safe_read_text,
    safe_write_text,
    tabulate_counter,
    tarfile_writestr,
    write_lzma_csv,
    write_tarfile_csv,
    write_tarfile_xml,
    write_zipfile_csv,
    write_zipfile_np,
    write_zipfile_rdf,
    write_zipfile_xml,
)
from pystow.utils.safe_open import COMPRESSION_EXTENSIONS
from pystow.utils.testing import skip_on_timeout_error
from tests.constants import RESOURCES

TEST_TXT = RESOURCES.joinpath("test.txt")
TEST_TXT_CONTENT = "this is a test file\n"
TEST_TXT_MD5 = RESOURCES.joinpath("test.txt.md5")
TEST_TXT_GZ = RESOURCES.joinpath("test.txt.gz")
TEST_TXT_BZ2 = RESOURCES.joinpath("test.txt.bz2")
TEST_TXT_LZMA = RESOURCES.joinpath("test.txt.xz")
TEST_TXT_ZSTD = RESOURCES.joinpath("test.txt.zst")
TEST_TXT_VERBOSE_MD5 = RESOURCES.joinpath("test_verbose.txt.md5")
TEST_TXT_WRONG_MD5 = RESOURCES.joinpath("test_wrong.txt.md5")
TEST_XML = RESOURCES.joinpath("test.xml")

TEST_PATHS = [TEST_TXT, TEST_TXT_GZ, TEST_TXT_BZ2, TEST_TXT_LZMA, TEST_TXT_ZSTD]


class _Session(requests.sessions.Session):
    """A mock session."""

    def __init__(self) -> None:
        """Instantiate the patched session with an additional file adapter."""
        super().__init__()
        self.mount("file://", FileAdapter())


requests.sessions.Session = _Session  # type: ignore

P = ParamSpec("P")
T = TypeVar("T")


def skip_on_timeout_error(text: str) -> Callable[[Callable[P, T]], Callable[P, T]]:
    """Skip the test if a timeout error occurs."""

    def _decorate(func: Callable[P, T]) -> Callable[P, T]:
        @wraps(func)
        def _wrapped(*args: P.args, **kwargs: P.kwargs) -> T:
            try:
                rv = func(*args, **kwargs)
            except TimeoutError:
                raise unittest.SkipTest(text) from None
            else:
                return rv

        return _wrapped

    return _decorate


class TestUtils(unittest.TestCase):
    """Test utility functions."""

    def test_name_from_url(self) -> None:
        """Test :func:`name_from_url`."""
        data = [
            ("test.tsv", "https://example.com/test.tsv"),
            ("test.tsv", "https://example.com/deeper/test.tsv"),
            ("test.tsv.gz", "https://example.com/deeper/test.tsv.gz"),
        ]
        for name, url in data:
            with self.subTest(name=name, url=url):
                self.assertEqual(name, name_from_url(url))

    def test_file_values(self) -> None:
        """Test encodings."""
        for url, value in [
            (TEST_TXT, TEST_TXT_CONTENT),  # `this is a test file\n`
            (TEST_TXT_MD5, "4221d002ceb5d3c9e9137e495ceaa647"),
            (TEST_TXT_VERBOSE_MD5, "MD5(text.txt)=4221d002ceb5d3c9e9137e495ceaa647"),
            (TEST_TXT_WRONG_MD5, "yolo"),
        ]:
            with self.subTest(name=url.name):
                self.assertEqual(value, requests.get(url.as_uri(), timeout=15).text)

    def test_get_hash(self) -> None:
        """Test directly calculating a hash digest."""
        self.assertEqual(
            TEST_TXT_MD5.read_text(encoding="utf-8"), get_hash_hexdigest(TEST_TXT, "md5")
        )

    def test_mkdir(self) -> None:
        """Test for ensuring a directory."""
        with tempfile.TemporaryDirectory() as directory:
            directory_ = Path(directory)
            subdirectory = directory_ / "sd1"
            self.assertFalse(subdirectory.exists())

            mkdir(subdirectory, ensure_exists=False)
            self.assertFalse(subdirectory.exists())

            mkdir(subdirectory, ensure_exists=True)
            self.assertTrue(subdirectory.exists())

    def test_mock_envvar(self) -> None:
        """Test that environment variables can be mocked properly."""
        name, value = n(), n()

        self.assertNotIn(name, os.environ)
        with mock_envvar(name, value):
            self.assertIn(name, os.environ)
            self.assertEqual(value, os.getenv(name))
        self.assertNotIn(name, os.environ)

    def test_getenv_path(self) -> None:
        """Test that :func:`getenv_path` works properly."""
        envvar = n()

        with tempfile.TemporaryDirectory() as directory:
            directory_ = Path(directory)
            value = directory_ / n()
            default = directory_ / n()

            self.assertEqual(default, getenv_path(envvar, default))
            with mock_envvar(envvar, value.as_posix()):
                self.assertEqual(value, getenv_path(envvar, default))
            # Check that it goes back
            self.assertEqual(default, getenv_path(envvar, default))

    def test_compressed_io(self) -> None:
        """Test that the read/write to compressed folder functions work."""
        rows = [[1, 2], [3, 4], [5, 6]]
        columns = ["A", "B"]
        df = pd.DataFrame(rows, columns=columns)
        inner_path = "okay.tsv"

        data = [
            ("test.zip", write_zipfile_csv, read_zipfile_csv),
            ("test.tar.gz", write_tarfile_csv, read_tarfile_csv),
        ]
        for name, writer, reader in data:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / name
                self.assertFalse(path.exists())
                writer(df, path=path, inner_path=inner_path)
                self.assertTrue(path.exists())
                new_df = reader(path=path, inner_path=inner_path)
                self.assertEqual(list(df.columns), list(new_df.columns))
                self.assertEqual(df.values.tolist(), new_df.values.tolist())

    def test_xml_io(self) -> None:
        """Test that read/write for XML element tree works."""
        root = etree.Element("Doc")
        level1 = etree.SubElement(root, "S")
        main = etree.SubElement(level1, "Text")
        main.text = "Thanks for contributing an answer to Stack Overflow!"
        second = etree.SubElement(level1, "Tokens")
        level2 = etree.SubElement(second, "Token", word="low")

        level3 = etree.SubElement(level2, "Morph")
        second1 = etree.SubElement(level3, "Lemma")
        second1.text = "sdfs"
        second1 = etree.SubElement(level3, "info")
        second1.text = "qw"

        level4 = etree.SubElement(level3, "Aff")
        second1 = etree.SubElement(level4, "Type")
        second1.text = "sdfs"
        second1 = etree.SubElement(level4, "Suf")
        second1.text = "qw"

        tree = etree.ElementTree(root)
        inner_path = "okay.tsv"
        data = [
            ("test.zip", write_zipfile_xml, read_zipfile_xml),
            ("test.tar.gz", write_tarfile_xml, read_tarfile_xml),
        ]
        for name, writer, reader in data:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / name
                self.assertFalse(path.exists())
                writer(tree, path=path, inner_path=inner_path)
                self.assertTrue(path.exists())
                new_tree = reader(path=path, inner_path=inner_path)
                self.assertEqual(
                    etree.tostring(tree, pretty_print=True),
                    etree.tostring(new_tree, pretty_print=True),
                )

    def test_read_xml(self) -> None:
        """Test reading XML."""
        root = utils.get_xml_root(TEST_XML)
        self.assertEqual(2, len(root), msg=f"elements: {list(root)}")

        elements = list(utils.iterparse_xml(TEST_XML, tag="element"))
        self.assertEqual(2, len(elements), msg=f"elements: {elements}")

    def test_numpy_io(self) -> None:
        """Test IO with numpy."""
        arr = np.array([[0, 1], [2, 3]])
        inner_path = "okay.npz"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test.zip"
            write_zipfile_np(arr, inner_path=inner_path, path=path)
            reloaded_arr = read_zip_np(path=path, inner_path=inner_path)
            self.assertTrue(np.array_equal(arr, reloaded_arr))

    def test_rdf(self) -> None:
        """Test reading and writing RDF."""
        t = (
            rdflib.URIRef("https://orcid.org/0000-0003-4423-4370"),
            rdflib.RDF.type,
            rdflib.URIRef("http://purl.obolibrary.org/obo/NCBITaxon_9606"),
        )
        graph = rdflib.Graph()
        graph.add(t)

        def _test_equal(gg: rdflib.Graph) -> None:
            records = list(gg.query("SELECT ?s ?p ?o WHERE {?s ?p ?o}"))
            self.assertEqual(1, len(records))
            self.assertEqual(t, records[0])

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test.zip"
            inner_path = "test_graph.ttl"
            write_zipfile_rdf(graph, path, inner_path)
            g2 = read_zipfile_rdf(path, inner_path)
            _test_equal(g2)

            for name in ["test.ttl", "test.ttl.gz"]:
                path = Path(directory) / name
                utils.write_rdflib(graph, path)
                g3 = utils.read_rdflib(path)
                _test_equal(g3)

            # test text mode works
            path = Path(directory) / "test-2.ttl"
            with path.open("wt") as file:
                utils.write_rdflib(graph, file)
            _test_equal(utils.read_rdflib(path))

            # test binary mode works
            path = Path(directory) / "test-3.ttl"
            with path.open("wb") as bfile:
                utils.write_rdflib(graph, bfile)
            _test_equal(utils.read_rdflib(path))

    def test_safe_writer(self) -> None:
        """Test writers."""
        bufferings: list[int | None] = [None, -1, 0, 1024 * 1024]
        batch_sizes: list[int | None] = [None, 1, 2, 3]

        for buffering, batch_size in itt.product(bufferings, batch_sizes):
            with (
                self.subTest(batch_size=batch_size, buffering=buffering),
                tempfile.TemporaryDirectory() as directory,
            ):
                path = Path(directory) / "test.tsv"
                with safe_open_writer(path, buffering=buffering, batch_size=batch_size) as writer:
                    writer.writerow(("c1", "c2"))
                    writer.writerow(("v1", "v2"))
                    writer.writerow(("v3", "v4"))

                self.assertEqual(
                    "c1\tc2\nv1\tv2\nv3\tv4\n",
                    path.read_text(),
                    msg=f"incorrectly written with {buffering=} and {batch_size=}",
                )

                df = pd.read_csv(path, sep="\t")
                self.assertEqual(["c1", "c2"], list(df.columns))
                self.assertEqual(2, len(df.index))

                with safe_open_reader(path) as reader:
                    self.assertEqual([["c1", "c2"], ["v1", "v2"], ["v3", "v4"]], list(reader))

                with safe_open_dict_reader(path) as reader2:
                    self.assertEqual(
                        [{"c1": "v1", "c2": "v2"}, {"c1": "v3", "c2": "v4"}], list(reader2)
                    )

    def test_zip_writer(self) -> None:
        """Test ZIP writers."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test.zip"
            inner = "test_inner.tsv"
            with open_zip_writer(path, inner) as writer:
                writer.writerow(("c1", "c2"))
                writer.writerow(("v1", "v2"))
                writer.writerow(("v3", "v4"))

            df = read_zipfile_csv(path, inner)
            self.assertEqual(["c1", "c2"], list(df.columns))
            self.assertEqual(2, len(df.index))

            with open_zip_reader(path, inner) as reader:
                self.assertEqual([["c1", "c2"], ["v1", "v2"], ["v3", "v4"]], list(reader))

    def test_zip_writer_exc(self) -> None:
        """Test throwing an exception."""
        with self.assertRaises(ValueError), tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.zip")
            with open_zipfile(path, "test.tsv", operation="write", representation="lolno"):  # type:ignore
                pass

    def test_tar_ope(self) -> None:
        """Test writing and reading a tar file."""
        inner = "test_inner.tsv"

        with self.subTest(representation="binary"), tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.tar.gz")

            # failure on invalid operation
            with self.assertRaises(KeyError), open_tarfile(path, inner, operation="nope"):  # type:ignore[call-overload]
                pass

            with open_tarfile(path, inner, operation="write", representation="binary") as file:
                file.write(b"c1\tc2\nv1\tv2")

            with open_tarfile(path, inner, operation="read", representation="binary") as file:
                self.assertEqual(b"c1\tc2\n", next(file))
                self.assertEqual(b"v1\tv2", next(file))

        with self.subTest(representation="text"), tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.tar.gz")

            with open_tarfile(path, inner, operation="write", representation="text") as file:
                file.write("c1\tc2\nv1\tv2")

            with open_tarfile(path, inner, operation="read", representation="text") as file:
                self.assertEqual("c1\tc2\n", next(file))
                self.assertEqual("v1\tv2", next(file))

    def test_open_inner_zip(self) -> None:
        """Test opening a file within a zip archive."""
        inner_path = "test-1.csv"
        data = "c1,c2\nv1,v2"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.zip")
            with zipfile.ZipFile(path, "w") as zip_file:
                zip_file.writestr(inner_path, data)

                # default
                with utils.open_inner_zipfile(zip_file, inner_path=inner_path) as file:
                    self.assertEqual(data, file.read())
                # explicit text mode
                with utils.open_inner_zipfile(
                    zip_file, inner_path=inner_path, representation="text"
                ) as file:
                    self.assertEqual("TextIOWrapper", file.__class__.__name__)
                    self.assertEqual(data, file.read())
                with utils.open_inner_zipfile(
                    zip_file, inner_path=inner_path, representation="binary"
                ) as file:
                    self.assertEqual("ZipExtFile", file.__class__.__name__)
                    self.assertEqual(data, file.read().decode("utf-8"))

    def test_zip_csvs(self) -> None:
        """Test reading many CSVs from inside a zip file."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.zip")
            with zipfile.ZipFile(path, "w") as zip_file:
                zip_file.writestr("test-1.csv", "c1,c2\nv1,v2")
                zip_file.writestr("test-2.csv", "c1,c2\nv3,v4")
                # this is a decoy file
                zip_file.writestr("test-3.xxx", "c1,c2\nv5,v6")

            rows = list(iter_zipped_csvs(path, progress=False))
            self.assertEqual([["v1", "v2"], ["v3", "v4"]], rows)

            records = list(iter_zipped_csvs(path, progress=False, return_type="record"))
            self.assertEqual([{"c1": "v1", "c2": "v2"}, {"c1": "v3", "c2": "v4"}], records)

    def test_zip_csvs_header_mismatch(self) -> None:
        """Test raising an exception when the headers don't match."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.zip")
            with zipfile.ZipFile(path, "w") as zip_file:
                zip_file.writestr("test-1.csv", "c1,c2\nv1,v2")
                zip_file.writestr("test-2.csv", "c3,c4\nv3,v4")
            with self.assertRaises(ValueError):
                list(iter_zipped_csvs(path, progress=False))

    def test_tarred_csvs(self) -> None:
        """Test reading many CSVs from inside a tar file."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.tar.gz")
            with tarfile.open(path, "w") as tar_file:
                tarfile_writestr(tar_file, "test-1.csv", "c1,c2\nv1,v2")
                tarfile_writestr(tar_file, "test-2.csv", "c1,c2\nv3,v4")
                # decoy, with wrong extension
                tarfile_writestr(tar_file, "test-3.xxx", "c1,c2\nv5,v6")

            rows = list(iter_tarred_csvs(path, progress=False))
            self.assertEqual([["v1", "v2"], ["v3", "v4"]], rows)

            records = list(iter_tarred_csvs(path, progress=False, return_type="record"))
            self.assertEqual([{"c1": "v1", "c2": "v2"}, {"c1": "v3", "c2": "v4"}], records)

    def test_tarred_csvs_mismatch(self) -> None:
        """Test reading many CSVs from inside a tar file."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.tar.gz")
            with tarfile.open(path, "w") as tar_file:
                tarfile_writestr(tar_file, "test-1.csv", "c1,c2\nv1,v2")
                tarfile_writestr(tar_file, "test-2.csv", "c3,c4\nv3,v4")
            with self.assertRaises(ValueError):
                list(iter_tarred_csvs(path, progress=False))

    def test_lzma(self) -> None:
        """Test LZMA."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.lzma")
            df = pd.DataFrame([("v1", "v2"), ("v3", "v4")], columns=["c1", "c2"])
            write_lzma_csv(df, path)
            new_df = read_lzma_csv(path)
            self.assertEqual(new_df.values.tolist(), df.values.tolist())

    def test_safe_open_exceptions(self) -> None:
        """Test exceptions raised by :func:`safe_open`."""
        with self.assertRaises(ValueError), safe_open(TEST_TXT, representation="nope") as _file:  # type:ignore
            pass
        with self.assertRaises(ValueError), safe_open(TEST_TXT, operation="nope") as _file:  # type:ignore
            pass
        with self.assertRaises(TypeError), safe_open(5) as _file:  # type:ignore
            pass
        with (
            self.assertRaises(ValueError),
            safe_open(TEST_TXT, representation="binary", encoding="utf-8") as _file,
        ):
            pass
        with (
            self.assertRaises(ValueError),
            safe_open(TEST_TXT, representation="binary", newline="") as _file_binary,
        ):
            pass

        url = "https://zenodo.org/records/15504009/files/startup.sh"
        with self.assertRaises(ValueError), safe_open(url, operation="write") as _file:
            pass

    def test_safe_open_binary(self) -> None:
        """Test safe open in binary mode."""
        for path in TEST_PATHS:
            with self.subTest(path=path):
                with safe_open(path, representation="binary") as file:
                    self.assertEqual(
                        TEST_TXT_CONTENT,
                        file.read().decode("utf-8"),
                        msg=f"failed to read bytes from {path}",
                    )

                with (
                    safe_open(path, representation="binary") as passthrough,
                    safe_open(passthrough, representation="binary") as file,
                ):
                    self.assertEqual(
                        TEST_TXT_CONTENT,
                        file.read().decode("utf-8"),
                        msg=f"failed to read bytes from {path} in a passthrough scenario",
                    )

                with (
                    safe_open(path, representation="binary") as passthrough,
                    safe_open(passthrough, representation="text") as file,
                ):
                    self.assertEqual(
                        TEST_TXT_CONTENT,
                        file.read(),
                        msg=f"failed to wrap bytes from {path} in a passthrough scenario",
                    )

    def test_safe_open_url_binary(self) -> None:
        """Test safe open in URL mode."""
        with safe_open(
            "https://zenodo.org/records/15504009/files/startup.sh", representation="binary"
        ) as file:
            self.assertIn("sleep 5", file.read().decode("utf-8"))

    def test_safe_open_text(self) -> None:
        """Test safe open in text mode."""
        for path, encoding, newline in itt.product(TEST_PATHS, [None, "utf-8"], [None, "\n"]):
            with self.subTest(path=path, encoding=encoding, newline=newline):
                with safe_open(
                    path, encoding=encoding, representation="text", newline=newline
                ) as file:
                    self.assertEqual(
                        TEST_TXT_CONTENT, file.read(), msg=f"failed to read text from {path}"
                    )

                with (
                    safe_open(
                        path, encoding=encoding, representation="text", newline=newline
                    ) as passthrough,
                    safe_open(passthrough) as file,
                ):
                    self.assertEqual(
                        TEST_TXT_CONTENT,
                        file.read(),
                        msg=f"failed to read text from {path} in a passthrough scenario",
                    )

                with (
                    safe_open(
                        path, encoding=encoding, representation="text", newline=newline
                    ) as passthrough,
                    safe_open(passthrough, representation="binary") as file,
                ):
                    self.assertEqual(
                        TEST_TXT_CONTENT,
                        file.read().decode("utf-8"),
                        msg=f"failed to buffer text from {path} in a passthrough scenario",
                    )

    def test_safe_open_url_text(self) -> None:
        """Test safe open in URL mode."""
        with safe_open(
            "https://zenodo.org/records/15504009/files/startup.sh", representation="text"
        ) as file:
            self.assertIn("sleep 5", file.read())

    def test_encodings(self) -> None:
        """Test I/O in different encodings."""
        encodings = [None, "ascii", "utf-16-be", "CP1252"]
        compressions = [None, *COMPRESSION_EXTENSIONS]
        bufferings = [None, 1024 * 1024]
        for encoding, compression, buffering in itt.product(encodings, compressions, bufferings):
            with (
                self.subTest(encoding=encoding, compression=compression, buffering=buffering),
                tempfile.TemporaryDirectory() as directory_name,
            ):
                directory = Path(directory_name)
                if compression is None:
                    path = directory.joinpath("test.txt")
                else:
                    path = directory.joinpath(f"test.txt.{compression}")
                with safe_open(
                    path, encoding=encoding, operation="write", buffering=buffering
                ) as file:
                    file.write(TEST_TXT_CONTENT)
                with safe_open(path, encoding=encoding, operation="read") as file:
                    self.assertEqual(TEST_TXT_CONTENT, file.read())

    def test_safe_write(self) -> None:
        """Test safe write."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).joinpath("test.txt")
            safe_write_text(TEST_TXT_CONTENT, path)
            self.assertEqual(TEST_TXT_CONTENT, safe_read_text(path))
            with path.open() as file:
                self.assertEqual(TEST_TXT_CONTENT, file.read())

    def test_gzip(self) -> None:
        """Test gzipping."""
        with tempfile.TemporaryDirectory() as tmpdir:
            directory = Path(tmpdir)

            path = directory.joinpath("test.txt")
            path_gz = directory.joinpath("test.txt.gz")
            path.write_text(TEST_TXT_CONTENT)
            self.assertTrue(path.is_file())
            self.assertFalse(path_gz.is_file())

            gzip_compress(path, cleanup=False)
            self.assertTrue(path.is_file())
            self.assertTrue(path_gz.is_file())

            path_gz.unlink()

            gzip_compress(path, cleanup=True)
            self.assertFalse(path.is_file())
            self.assertTrue(path_gz.is_file())

            path_new = directory.joinpath("test-new.txt")
            gunzip(path_gz, path_new, cleanup=False)
            self.assertTrue(path_gz.is_file())
            self.assertTrue(path_new.is_file())
            self.assertEqual(TEST_TXT_CONTENT, path_new.read_text(encoding="utf-8"))

            path_new.unlink()

            gunzip(path_gz, path_new, cleanup=True)
            self.assertFalse(path_gz.is_file())
            self.assertTrue(path_new.is_file())
            self.assertEqual(TEST_TXT_CONTENT, path_new.read_text(encoding="utf-8"))

    def test_gzip_failure_does_not_leave_empty_file(self) -> None:
        """Test that a failed gunzip does not leave an empty target file behind."""
        with tempfile.TemporaryDirectory() as tmpdir:
            directory = Path(tmpdir)
            path_src = directory.joinpath("test.txt.gz")
            path_src.write_text("not a valid gzip file")
            path_dst = directory.joinpath("test.txt")

            with self.assertRaises(gzip.BadGzipFile):
                gunzip(path_src, path_dst)
            self.assertFalse(path_dst.is_file())

    def test_is_url(self) -> None:
        """Test checking URL."""
        self.assertTrue(is_url("https://zenodo.org/records/15504009/files/startup.sh?download=1"))
        self.assertTrue(is_url("https://zenodo.org/records/15504009/files/startup.sh"))
        self.assertTrue(is_url("http://zenodo.org/records/15504009/files/startup.sh"))
        self.assertFalse(is_url("ftp://zenodo.org/records/15504009/files/startup.sh"))
        self.assertFalse(is_url("nope"))
        self.assertFalse(is_url(Path().cwd()))

    @skip_on_timeout_error("Zenodo is down")
    def test_open_url_text(self) -> None:
        """Test opening a URL in a text representation."""
        with open_url(
            "https://zenodo.org/records/15504009/files/startup.sh", representation="text", timeout=5
        ) as file:
            self.assertIn("sleep 5", file.read())

    @skip_on_timeout_error("Zenodo is down")
    def test_open_url_binary(self) -> None:
        """Test opening a URL in a binary representation."""
        with open_url(
            "https://zenodo.org/records/15504009/files/startup.sh",
            representation="binary",
            timeout=5,
        ) as file:
            self.assertIn("sleep 5", file.read().decode("utf-8"))

    @skip_on_timeout_error("Zenodo is down")
    def test_get_json(self) -> None:
        """Test getting JSON."""
        url = "https://zenodo.org/records/15826754/files/configuration.json?download=1"
        x = safe_open_json(url, timeout=5)
        self.assertIsInstance(x, dict)
        self.assertIn("name", x)

    @skip_on_timeout_error("GitHub is down")
    def test_safe_open_yaml(self) -> None:
        """Test getting YAML."""
        url = "https://github.com/biopragmatics/mapping-registry/raw/refs/heads/main/registry.yml"
        x = safe_open_yaml(url, timeout=5)
        self.assertIsInstance(x, dict)
        self.assertIn("mapping_registry_id", x)


class TestDownload(unittest.TestCase):
    """Tests for downloading."""

    def setUp(self) -> None:
        """Set up a test."""
        self.directory_obj = tempfile.TemporaryDirectory()
        self.directory = Path(self.directory_obj.name)
        self.bad_url = "https://nope.nope/nope.tsv"
        self.path_for_bad_url = self.directory.joinpath("nope.tsv")

    def tearDown(self) -> None:
        """Tear down a test."""
        self.directory_obj.cleanup()

    def test_bad_file_error(self) -> None:
        """Test that urllib errors are handled properly."""
        with self.assertRaises(DownloadError):
            download(
                url=self.bad_url,
                path=self.path_for_bad_url,
                backend="urllib",
            )
        self.assertFalse(self.path_for_bad_url.is_file())

    def test_requests_error_stream(self) -> None:
        """Test that requests errors are handled properly."""
        with self.assertRaises(DownloadError):
            download(
                url=self.bad_url,
                path=self.path_for_bad_url,
                backend="requests",
                stream=True,
            )
        self.assertFalse(self.path_for_bad_url.is_file())

    def test_requests_error_sync(self) -> None:
        """Test that requests errors are handled properly."""
        with self.assertRaises(DownloadError):
            download(
                url=self.bad_url,
                path=self.path_for_bad_url,
                backend="requests",
                stream=False,
            )
        self.assertFalse(self.path_for_bad_url.is_file())

    def test_requests_status_code_error(self) -> None:
        """Test that non-200 status codes are handled properly with requests."""
        url = "https://example.com/test.txt"
        response = requests.Response()
        response.status_code = 404
        response.reason = "Not Found"
        response.url = url
        response.raw = io.BytesIO(b"")

        with (
            patch("requests.get", return_value=response) as mock_get,
            self.assertRaises(DownloadError) as xx,
        ):
            download(url=url, path=self.path_for_bad_url, backend="requests")
        mock_get.assert_called_once()
        self.assertIsInstance(xx.exception.exc, requests.exceptions.HTTPError)
        self.assertFalse(self.path_for_bad_url.is_file())


class TestHashing(unittest.TestCase):
    """Tests for hexdigest checking."""

    def setUp(self) -> None:
        """Set up a test."""
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name).joinpath("test.tsv")

        md5 = hashlib.md5()  # noqa: S324
        with TEST_TXT.open("rb") as file:
            md5.update(file.read())
        self.expected_md5 = md5.hexdigest()
        self.mismatching_md5_hexdigest = "yolo"
        self.assertNotEqual(self.mismatching_md5_hexdigest, self.expected_md5)

    def tearDown(self) -> None:
        """Tear down a test."""
        self.directory.cleanup()

    def test_hash_success(self) -> None:
        """Test checking actually works."""
        self.assertFalse(self.path.exists())
        download(
            url=TEST_TXT.as_uri(),
            path=self.path,
            hexdigests={
                "md5": self.expected_md5,
            },
        )

    def test_hash_remote_success(self) -> None:
        """Test checking actually works."""
        self.assertFalse(self.path.exists())
        download(
            url=TEST_TXT.as_uri(),
            path=self.path,
            hexdigests_remote={
                "md5": TEST_TXT_MD5.as_uri(),
            },
            hexdigests_strict=True,
        )
        self.assertTrue(self.path.exists())

    def test_hash_remote_verbose_success(self) -> None:
        """Test checking actually works."""
        self.assertFalse(self.path.exists())
        download(
            url=TEST_TXT.as_uri(),
            path=self.path,
            hexdigests_remote={
                "md5": TEST_TXT_VERBOSE_MD5.as_uri(),
            },
            hexdigests_strict=False,
        )
        self.assertTrue(self.path.exists())

    def test_hash_remote_verbose_failure(self) -> None:
        """Test checking actually works."""
        self.assertFalse(self.path.exists())
        with self.assertRaises(HexDigestError):
            download(
                url=TEST_TXT.as_uri(),
                path=self.path,
                hexdigests_remote={
                    "md5": TEST_TXT_VERBOSE_MD5.as_uri(),
                },
                hexdigests_strict=True,
            )

    def test_hash_error(self) -> None:
        """Test hash error on download."""
        self.assertFalse(self.path.exists())
        with self.assertRaises(HexDigestError):
            download(
                url=TEST_TXT.as_uri(),
                path=self.path,
                hexdigests={
                    "md5": self.mismatching_md5_hexdigest,
                },
            )

    def test_hash_remote_error(self) -> None:
        """Test hash error on download."""
        self.assertFalse(self.path.exists())
        with self.assertRaises(HexDigestError):
            download(
                url=TEST_TXT.as_uri(),
                path=self.path,
                hexdigests_remote={
                    "md5": TEST_TXT_WRONG_MD5.as_uri(),
                },
                hexdigests_strict=True,
            )

    def test_override_hash_error(self) -> None:
        """Test hash error on download."""
        self.path.write_text("test file content")

        self.assertTrue(self.path.exists())
        with self.assertRaises(HexDigestError):
            download(
                url=TEST_TXT.as_uri(),
                path=self.path,
                hexdigests={
                    "md5": self.expected_md5,
                },
                force=False,
            )

    def test_override_hash_remote_error(self) -> None:
        """Test hash error on download."""
        self.path.write_text("test file content")

        self.assertTrue(self.path.exists())
        with self.assertRaises(HexDigestError):
            download(
                url=TEST_TXT.as_uri(),
                path=self.path,
                hexdigests_remote={
                    "md5": TEST_TXT_MD5.as_uri(),
                },
                hexdigests_strict=True,
                force=False,
            )

    def test_force(self) -> None:
        """Test overwriting wrong file."""
        # now if force=True it should not bother with the hash check
        self.path.write_text("test file content")

        self.assertTrue(self.path.exists())
        download(
            url=TEST_TXT.as_uri(),
            path=self.path,
            hexdigests={
                "md5": self.expected_md5,
            },
            force=True,
        )

    def test_remote_force(self) -> None:
        """Test overwriting wrong file."""
        # now if force=True it should not bother with the hash check
        self.path.write_text("test file content")

        self.assertTrue(self.path.exists())
        download(
            url=TEST_TXT.as_uri(),
            path=self.path,
            hexdigests_remote={
                "md5": TEST_TXT_MD5.as_uri(),
            },
            hexdigests_strict=True,
            force=True,
        )

    def test_hexdigest_urls(self) -> None:
        """Test getting hex digests from URLs."""
        for url, strict in [
            (TEST_TXT_MD5, True),
            (TEST_TXT_MD5, False),
            (TEST_TXT_VERBOSE_MD5, False),
        ]:
            hexdigests = get_hexdigests_remote(
                {"md5": url.as_uri()},
                hexdigests_strict=strict,
            )
            self.assertEqual(
                "4221d002ceb5d3c9e9137e495ceaa647",
                hexdigests["md5"],
            )

        hexdigests = get_hexdigests_remote(
            {"md5": TEST_TXT_VERBOSE_MD5.as_uri()}, hexdigests_strict=True
        )
        self.assertNotEqual(
            "4221d002ceb5d3c9e9137e495ceaa647",
            hexdigests["md5"],
        )

    @unittest.skip(reason="this test hits a live endpoint")
    def test_live(self) -> None:
        """Test live."""
        hexdigests = get_hexdigests_remote(
            {"md5": "https://ftp.ncbi.nlm.nih.gov/pubmed/baseline/pubmed22n0001.xml.gz.md5"},
            hexdigests_strict=False,
        )
        self.assertEqual(
            {
                "md5": "0f08d8f3947dde1f3bced5e1f450c0da",
            },
            hexdigests,
        )


class TestGitHub(unittest.TestCase):
    """Tests for GitHub."""

    def test_repository(self) -> None:
        """Test getting a repository."""
        data = get_repository("cthoyt", "pystow").json()
        self.assertEqual(318194121, data["id"])
        self.assertEqual("main", data["default_branch"])

    def test_default_branch(self) -> None:
        """Test getting the default branch."""
        self.assertEqual("main", get_default_branch("cthoyt", "pystow"))


class TestMisc(unittest.TestCase):
    """Tabulate tests."""

    def test_tabulate_counter(self) -> None:
        """Test tabulating a counter."""
        c1 = Counter({"a": 1, "b": 2})
        res = tabulate_counter(c1)
        self.assertEqual("-  -\nb  2\na  1\n-  -", res)

        c2 = Counter({0: 1, 1: 2})
        res2 = tabulate_counter(c2)
        self.assertEqual("-  -\n1  2\n0  1\n-  -", res2)

        c3 = Counter({("a", "0"): 1, ("b", "1"): 2})
        res3 = tabulate_counter(c3)
        self.assertEqual("-  -  -\nb  1  2\na  0  1\n-  -  -", res3)

        c4 = Counter({("a", 0): 1, ("b", 1): 2})
        res4 = tabulate_counter(c4)
        self.assertEqual("-  -  -\nb  1  2\na  0  1\n-  -  -", res4)

        c5 = Counter({("a", 0): 1, ("b", None): 2})
        res5 = tabulate_counter(c5)
        self.assertEqual("-  -  -\nb     2\na  0  1\n-  -  -", res5)
