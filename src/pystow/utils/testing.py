"""Utilities for testing."""

import unittest
from collections.abc import Callable
from functools import wraps
from typing import Any, ParamSpec, TypeVar

__all__ = [
    "requires_package",
    "skip_on_timeout_error",
]

_FT = TypeVar("_FT", bound=Callable[..., Any])

P = ParamSpec("P")
T = TypeVar("T")


def requires_package(package: str) -> Callable[[_FT], _FT]:
    """Construct a decorator for a :class:`unittest.TestCase`."""
    import importlib.util
    import unittest

    return unittest.skipUnless(
        importlib.util.find_spec(package), f"packages is not installed: {package}"
    )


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
