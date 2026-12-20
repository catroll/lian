"""Function composition and currying helpers."""

from __future__ import annotations

import inspect
from collections.abc import Callable
from functools import wraps
from typing import Any


def compose(*funcs: Callable[..., Any]) -> Callable[..., Any]:
    """Compose functions right to left.

    ``toolz.compose`` is the reference implementation. The last function
    receives all arguments; each earlier function receives the previous
    result.

    >>> double = lambda x: x * 2
    >>> inc = lambda x: x + 1
    >>> compose(double, inc)(3)
    8
    """
    if not funcs:
        raise ValueError("compose requires at least one function")

    def composed(*args: Any, **kwargs: Any) -> Any:
        result = funcs[-1](*args, **kwargs)
        for func in reversed(funcs[:-1]):
            result = func(result)
        return result

    return composed


def curry(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Callable[..., Any]:
    """Return a callable that collects arguments until ``func`` can run.

    ``functools.partial`` handles fixed partial application; this helper
    keeps returning a callable while required arguments are still missing.
    ``toolz.curry`` is the reference implementation.

    >>> def add(a, b, c):
    ...     return a + b + c
    >>> curry(add)(1)(2)(3)
    6
    >>> curry(add, 1, 2)(3)
    6
    """
    signature = inspect.signature(func)
    required = [
        parameter.name
        for parameter in signature.parameters.values()
        if parameter.default is inspect.Parameter.empty
        and parameter.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    ]

    @wraps(func)
    def curried(*call_args: Any, **call_kwargs: Any) -> Any:
        new_args = args + call_args
        new_kwargs = {**kwargs, **call_kwargs}
        bound = signature.bind_partial(*new_args, **new_kwargs)
        if all(name in bound.arguments for name in required):
            return func(*new_args, **new_kwargs)
        return curry(func, *new_args, **new_kwargs)

    return curried
