"""Tests for PyStow."""

from __future__ import annotations

import bz2
import contextlib
import gzip
import itertools as itt
import json
import lzma
import os
import pickle
import shutil
import tempfile
import typing
import unittest
from collections.abc import Generator, Mapping
from pathlib import Path
from typing import IO, Any, assert_type
from unittest import mock

import pandas as pd
import yaml

import pystow
from pystow import join
from pystow.constants import PYSTOW_HOME_ENVVAR, PYSTOW_NAME_ENVVAR
from pystow.impl import Module
from pystow.utils import (
    get_home,
    get_name,
    mock_envvar,
    n,
    open_archive,
    write_pickle_gz,
    write_sql,
    write_tarfile_csv,
    write_zipfile_csv,
)

HERE = Path(__file__).parent.resolve()
RESOURCES = HERE.joinpath("resources")

TSV_NAME = "test_1.tsv"
TSV_URL = f"{n()}/{TSV_NAME}"

HTML_NAME = "test.html"
HTML_URL = f"{n()}/{HTML_NAME}"
HTML_PATH = RESOURCES / HTML_NAME

SQLITE_NAME = "test_1.db"
SQLITE_URL = f"{n()}/{SQLITE_NAME}"
SQLITE_PATH = RESOURCES / SQLITE_NAME
SQLITE_TABLE = "testtable"

JSON_NAME = "test_1.json"
JSON_URL = f"{n()}/{JSON_NAME}"
JSON_PATH = RESOURCES / JSON_NAME

YAML_NAME = "test_1.yaml"
YAML_URL = f"{n()}/{YAML_NAME}"
YAML_PATH = RESOURCES / YAML_NAME

PICKLE_NAME = "test_1.pkl"
PICKLE_URL = f"{n()}/{PICKLE_NAME}"
PICKLE_PATH = RESOURCES / PICKLE_NAME

PICKLE_GZ_NAME = "test_1.pkl.gz"
PICKLE_GZ_URL = f"{n()}/{PICKLE_GZ_NAME}"
PICKLE_GZ_PATH = RESOURCES / PICKLE_GZ_NAME

JSON_BZ2_NAME = "test_1.json.bz2"
JSON_BZ2_URL = f"{n()}/{JSON_BZ2_NAME}"
JSON_BZ2_PATH = RESOURCES / JSON_BZ2_NAME

MOCK_FILES: Mapping[str, Path] = {
    TSV_URL: RESOURCES / TSV_NAME,
    JSON_URL: JSON_PATH,
    YAML_URL: YAML_PATH,
    JSON_BZ2_URL: JSON_BZ2_PATH,
    PICKLE_URL: PICKLE_PATH,
    PICKLE_GZ_URL: PICKLE_GZ_PATH,
    SQLITE_URL: SQLITE_PATH,
    HTML_URL: HTML_PATH,
}

TEST_TSV_ROWS = [
    ("h1", "h2", "h3"),
    ("v1_1", "v1_2", "v1_3"),
    ("v2_1", "v2_2", "v2_3"),
]
TEST_DF = pd.DataFrame(TEST_TSV_ROWS)
TEST_JSON = TEST_YAML = {"key": "value"}

# Make the pickle file
if not PICKLE_PATH.is_file():
    PICKLE_PATH.write_bytes(pickle.dumps(TEST_TSV_ROWS))

if not SQLITE_PATH.is_file():
    write_sql(TEST_DF, name=SQLITE_TABLE, path=SQLITE_PATH, index=False)

if not JSON_PATH.is_file():
    JSON_PATH.write_text(json.dumps(TEST_JSON))

if not YAML_PATH.is_file():
    YAML_PATH.write_text(yaml.safe_dump(TEST_YAML))

if not JSON_BZ2_PATH.is_file():
    with bz2.open(JSON_BZ2_PATH, mode="wt") as file:
        json.dump(TEST_JSON, file, indent=2)


class TestMocks(unittest.TestCase):
    """Tests for :mod:`pystow` mocks and context managers."""

    def test_mock_home(self) -> None:
        """Test that home can be properly mocked."""
        name = n()

        with tempfile.TemporaryDirectory() as d:
            expected_path = Path(d) / name
            self.assertFalse(expected_path.exists())

            with mock_envvar(PYSTOW_HOME_ENVVAR, expected_path.as_posix()):
                self.assertFalse(expected_path.exists())
                self.assertEqual(expected_path, get_home(ensure_exists=False))
                self.assertFalse(expected_path.exists())

    def test_mock_name(self) -> None:
        """Test that the name can be properly mocked."""
        name = n()

        expected_path = Path.home() / name
        self.assertFalse(expected_path.exists())

        with mock_envvar(PYSTOW_NAME_ENVVAR, name):
            self.assertEqual(name, get_name())

            self.assertFalse(expected_path.exists())
            self.assertEqual(expected_path, get_home(ensure_exists=False))
            self.assertFalse(expected_path.exists())


class TestJoin(unittest.TestCase):
    """Tests for :mod:`pystow`."""

    def setUp(self) -> None:
        """Set up the test case."""
        self.directory = tempfile.TemporaryDirectory()

    def tearDown(self) -> None:
        """Tear down the test case."""
        self.directory.cleanup()

    @contextlib.contextmanager
    def mock_directory(self) -> Generator[Path, None, None]:
        """Use this test case's temporary directory as a mock environment variable.

        :yield: The mock directory's path
        """
        with mock_envvar(PYSTOW_HOME_ENVVAR, self.directory.name):
            yield Path(self.directory.name)

    @staticmethod
    def mock_download() -> Any:
        """Mock connection to the internet using local resource files.

        :returns: A patch object that can be applied to the pystow download function
        """

        def _mock_get_data(url: str, path: str | Path, **_kwargs: Any) -> Path:
            return Path(shutil.copy(MOCK_FILES[url], path))

        return mock.patch("pystow.utils.download", side_effect=_mock_get_data)

    @staticmethod
    def mock_download_once(local_path: str | Path) -> Any:
        """Mock connection to the internet using local resource files.

        :param local_path: the path to the file to mock

        :returns: A patch object that can be applied to the pystow download function
        """

        def _mock_get_data(path: str | Path, **_kwargs: Any) -> Path:
            return Path(shutil.copy(local_path, path))

        return mock.patch("pystow.utils.download", side_effect=_mock_get_data)

    def join(self, *parts: str) -> Path:
        """Help join the parts to this test case's temporary directory.

        :param parts: The file path parts that are joined with this test case's
            directory

        :returns: A path to the file
        """
        return Path(self.directory.name).joinpath(*parts)

    def test_mock(self) -> None:
        """Test that mocking the directory works properly for this test case."""
        with self.mock_directory():
            self.assertEqual(os.getenv(PYSTOW_HOME_ENVVAR), self.directory.name)

    def test_join(self) -> None:
        """Test the :func:`pystow.join` function."""
        parts_examples = [
            [n()],
            [n(), n()],
            [n(), n(), n()],
        ]
        with self.mock_directory():
            for parts in parts_examples:
                with self.subTest(parts=parts):
                    self.assertEqual(self.join(*parts), join(*parts))

    def test_join_with_version(self) -> None:
        """Test the join function when a version is present."""
        with self.mock_directory():
            key = "key"
            version = "v1"
            self.assertEqual(
                self.join(key, version),
                pystow.join(key, version=version),
            )

            parts = [n()]
            self.assertEqual(
                self.join(key, version, *parts), pystow.join(key, *parts, version=version)
            )

            parts = [n()]
            name = "yup.tsv"
            self.assertEqual(
                self.join(key, version, *parts, name),
                pystow.join(key, *parts, version=version, name=name),
            )

            def _version_getter() -> str:
                return "v2"

            parts = [n()]
            name = "yup.tsv"
            self.assertEqual(
                self.join(key, _version_getter(), *parts, name),
                pystow.join(key, *parts, version=_version_getter, name=name),
            )

            with self.assertRaises(ValueError):
                pystow.join(key, version="/")

    def test_ensure(self) -> None:
        """Test ensuring various files."""
        write_pickle_gz(TEST_TSV_ROWS, path=PICKLE_GZ_PATH)

        with self.mock_directory(), self.mock_download():
            with self.subTest(type="tsv"):
                df = pystow.ensure_csv("test", url=TSV_URL, download_kwargs={"backend": "urllib"})
                self.assertEqual(3, len(df.columns))

                df2 = pystow.load_df("test", name=TSV_NAME)
                self.assertEqual(df.values.tolist(), df2.values.tolist())

            with self.subTest(type="json"):
                j = pystow.ensure_json("test", url=JSON_URL)
                self.assertEqual(TEST_JSON, j)

                j2 = pystow.load_json("test", name=JSON_NAME)
                self.assertEqual(j, j2)

            with self.subTest(type="yaml"):
                j = pystow.ensure_yaml("test", url=YAML_URL)
                self.assertEqual(TEST_YAML, j)

                j2 = pystow.load_yaml("test", name=YAML_NAME)
                self.assertEqual(j, j2)

            with self.subTest(type="pickle"):
                p = pystow.ensure_pickle("test", url=PICKLE_URL)
                self.assertEqual(3, len(p))

                p2 = pystow.load_pickle("test", name=PICKLE_NAME)
                self.assertEqual(p, p2)

            with self.subTest(type="pickle_gz"):
                p = pystow.ensure_pickle_gz("test", url=PICKLE_GZ_URL)
                self.assertEqual(3, len(p))

                p2 = pystow.load_pickle_gz("test", name=PICKLE_GZ_NAME)
                self.assertEqual(p, p2)

            with self.subTest(type="json_bz2"):
                p = pystow.ensure_json_bz2("test", url=JSON_BZ2_URL)
                self.assertEqual(TEST_JSON, p)

            with self.subTest(type="html"):
                soup = pystow.ensure_soup("test", url=HTML_URL)
                self.assertEqual("test text", soup.text.strip())

    def test_open_fail(self) -> None:
        """Test opening a missing file."""
        with self.assertRaises(FileNotFoundError), pystow.open("nope", name="nope"):
            pass

        with self.assertRaises(FileNotFoundError):
            pystow.load_json("nope", name="nope")

    def test_ensure_open_lzma(self) -> None:
        """Test opening lzma-encoded files."""
        with tempfile.TemporaryDirectory() as directory, self.mock_directory():
            path = Path(directory) / n()
            with self.mock_download_once(path):
                with lzma.open(path, "wt") as file_1:
                    for row in TEST_TSV_ROWS:
                        print(*row, sep="\t", file=file_1)
                with pystow.ensure_open_lzma("test", url=n()) as file_2:
                    assert_type(file_2, IO[str])
                    df = pd.read_csv(file_2, sep="\t")
                    self.assertEqual(3, len(df.columns))
                with pystow.ensure_open_lzma("test", url=n(), mode="rb") as file_bin:
                    assert_type(file_bin, IO[bytes])
                    self.assertIsInstance(file_bin.read(), bytes)

    def test_ensure_open_zip(self) -> None:
        """Test opening zip-encoded files."""
        with tempfile.TemporaryDirectory() as directory, self.mock_directory():
            path = Path(directory) / n()
            inner_path = n()
            with self.mock_download_once(path):
                write_zipfile_csv(TEST_DF, path, inner_path)
                cm = pystow.ensure_open_zip("test", url=n(), inner_path=inner_path)
                self.assertIsInstance(cm, contextlib.AbstractContextManager)
                with cm as file_default:
                    assert_type(file_default, IO[bytes])
                    self.assertIsInstance(file_default.read(), bytes)
                # test many modes, luckily, because pandas can handle everything
                with pystow.ensure_open_zip(
                    "test", url=n(), inner_path=inner_path, mode="rb"
                ) as file:
                    assert_type(file, IO[bytes])
                    df = pd.read_csv(file, sep="\t")
                    self.assertEqual(3, len(df.columns))
                with pystow.ensure_open_zip(
                    "test", url=n(), inner_path=inner_path, mode="rt"
                ) as file_text:
                    assert_type(file_text, IO[str])
                    df = pd.read_csv(file_text, sep="\t")
                    self.assertEqual(3, len(df.columns))

    def test_ensure_open_tarfile(self) -> None:
        """Test opening tarfile-encoded files."""
        with tempfile.TemporaryDirectory() as directory, self.mock_directory():
            path = Path(directory) / n()
            inner_path = n()
            with self.mock_download_once(path):
                write_tarfile_csv(TEST_DF, path, inner_path)
                with pystow.ensure_open_tarfile("test", url=n(), inner_path=inner_path) as file:
                    assert_type(file, IO[bytes])
                    df = pd.read_csv(file, sep="\t")
                    self.assertEqual(3, len(df.columns))
                with pystow.ensure_open_tarfile(
                    "test", url=n(), inner_path=inner_path, mode="rt"
                ) as file_text:
                    assert_type(file_text, IO[str])
                    self.assertIsInstance(file_text.read(), str)

    def test_ensure_open_return_types(self) -> None:
        """Test return types and context-manager typing of open/ensure_open functions."""
        with tempfile.TemporaryDirectory() as directory, self.mock_directory():
            txt_path = Path(directory) / "sample.txt"
            txt_path.write_bytes(b"hello\n")
            with self.mock_download_once(txt_path):
                with pystow.ensure_open("test", url=n()) as f_txt:
                    assert_type(f_txt, IO[str])
                    self.assertEqual("hello\n", f_txt.read())
                with pystow.ensure_open("test", url=n(), mode="rb") as f_bin:
                    assert_type(f_bin, IO[bytes])
                    self.assertEqual(b"hello\n", f_bin.read())

            zip_path = Path(directory) / "sample.zip"
            write_zipfile_csv(TEST_DF, zip_path, "inner.tsv")
            with open_archive(zip_path, "inner.tsv", archive_type="zip") as f_arc_txt:
                assert_type(f_arc_txt, IO[str])
                self.assertIsInstance(f_arc_txt.read(), str)
            with open_archive(
                zip_path, "inner.tsv", archive_type="zip", representation="binary"
            ) as f_arc_bin:
                assert_type(f_arc_bin, IO[bytes])
                self.assertIsInstance(f_arc_bin.read(), bytes)

            gz_path = Path(directory) / "sample.txt.gz"
            with gzip.open(gz_path, "wb") as f_out:
                f_out.write(b"hello\n")
            with self.mock_download_once(gz_path):
                with pystow.ensure_open_gz("test", url=n()) as f_gz_bin:
                    assert_type(f_gz_bin, IO[bytes])
                    self.assertEqual(b"hello\n", f_gz_bin.read())
                with pystow.ensure_open_gz("test", url=n(), mode="r") as f_gz_r:
                    assert_type(f_gz_r, IO[bytes])
                    self.assertEqual(b"hello\n", f_gz_r.read())
                with pystow.ensure_open_gz("test", url=n(), mode="rt") as f_gz_txt:
                    assert_type(f_gz_txt, IO[str])
                    self.assertEqual("hello\n", f_gz_txt.read())

            bz2_path = Path(directory) / "sample.txt.bz2"
            with bz2.open(bz2_path, "wb") as f_out:
                f_out.write(b"hello\n")
            with self.mock_download_once(bz2_path):
                with pystow.ensure_open_bz2("test", url=n()) as f_bz2_bin:
                    assert_type(f_bz2_bin, IO[bytes])
                    self.assertEqual(b"hello\n", f_bz2_bin.read())
                with pystow.ensure_open_bz2("test", url=n(), mode="rt") as f_bz2_txt:
                    assert_type(f_bz2_txt, IO[str])
                    self.assertEqual("hello\n", f_bz2_txt.read())

            zst_path = RESOURCES / "test.txt.zst"
            with self.mock_download_once(zst_path):
                with pystow.ensure_open_zstd("test", url=n()) as f_zst_txt:
                    assert_type(f_zst_txt, IO[str])
                    self.assertIsInstance(f_zst_txt.read(), str)
                with pystow.ensure_open_zstd("test", url=n(), mode="rb") as f_zst_bin:
                    assert_type(f_zst_bin, IO[bytes])
                    self.assertIsInstance(f_zst_bin.read(), bytes)

            with pystow.open("test", name="local.txt", mode="w", ensure_exists=True) as f_w:
                assert_type(f_w, IO[str])
                f_w.write("local\n")
            with pystow.open("test", name="local.txt") as f_r:
                assert_type(f_r, IO[str])
                self.assertEqual("local\n", f_r.read())
            with pystow.open("test", name="local.txt", mode="rb") as f_rb:
                assert_type(f_rb, IO[bytes])
                self.assertIsInstance(f_rb.read(), bytes)

            with pystow.open_gz("test", name="local.gz", mode="wb", ensure_exists=True) as f_gw:
                assert_type(f_gw, IO[bytes])
                f_gw.write(b"local\n")
            with pystow.open_gz("test", name="local.gz") as f_gr:
                assert_type(f_gr, IO[bytes])
                self.assertEqual(b"local\n", f_gr.read())
            with pystow.open_gz("test", name="local.gz", mode="rt") as f_grt:
                assert_type(f_grt, IO[str])
                self.assertEqual("local\n", f_grt.read())

        for func_name in (
            "open",
            "open_gz",
            "ensure_open",
            "ensure_open_zip",
            "ensure_open_lzma",
            "ensure_open_zstd",
            "ensure_open_tarfile",
            "ensure_open_gz",
            "ensure_open_bz2",
        ):
            with self.subTest(func=func_name):
                hints = typing.get_type_hints(getattr(pystow, func_name))
                self.assertIn("return", hints)

    def test_ensure_module(self) -> None:
        """Test that the ``ensure_exist`` argument in :meth:`Module.from_key` works properly."""
        parts_examples = [
            [n()],
            [n(), n()],
            [n(), n(), n()],
        ]
        ensure_examples = [False, True]

        for ensure_exists, parts in itt.product(ensure_examples, parts_examples):
            with self.subTest(ensure_exists=ensure_exists, parts=parts), self.mock_directory():
                expected_directory = self.join(*parts)

                module = Module.from_key(*parts, ensure_exists=ensure_exists)

                self.assertEqual(expected_directory, module.base)
                self.assertIs(
                    expected_directory.exists(),
                    ensure_exists,
                    msg=f"{expected_directory} should{'' if ensure_exists else ' not'} exist.",
                )

    def test_ensure_custom(self) -> None:
        """Test ensure with custom provider."""
        with self.mock_directory():
            # create a minimal provider
            def touch_file(path: Path, **_kwargs: Any) -> None:
                """Create a file.

                :param path: the file path
                :param _kwargs: ignored keywords
                """
                path.touch()

            # wrap to record calls
            provider = mock.Mock(wraps=touch_file)

            # the keyword-based parameters for the provider
            kwargs: dict[str, Any] = {"a": 4, "c": {0: 1, 5: 7}}

            # call first time
            name = n()
            path = pystow.ensure_custom("test", name=name, provider=provider, **kwargs)
            self.assertTrue(path.is_file())
            # call a second time
            path = pystow.ensure_custom("test", name=name, provider=provider, **kwargs)
            # ensure that the provider was only called once with the given parameters
            provider.assert_called_once_with(path, **kwargs)

    def test_ensure_open_sqlite(self) -> None:
        """Test caching SQLite."""
        with (
            self.mock_directory(),
            self.mock_download(),
            pystow.ensure_open_sqlite("test", url=SQLITE_URL) as conn,
        ):
            df = pd.read_sql(f"SELECT * from {SQLITE_TABLE}", conn)  # noqa:S608
            self.assertEqual(3, len(df.columns))
