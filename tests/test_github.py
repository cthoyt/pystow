"""Tests for GitHub utilities."""

import unittest

from pystow.github import get_token, search_code


@unittest.skipUnless(get_token() is not None, "GitHub token not found")
class TestGitHub(unittest.TestCase):
    """Tests for GitHub utilities."""

    def test_search_code(self) -> None:
        """Test searching code."""
        results = search_code(
            '"from curies import Converter, get_flask_blueprint, get_obo_converter"'
        )
        self.assertNotEqual(0, len(results))
        self.assertIn("src/curies/resolver_service.py", {result.path for result in results})
