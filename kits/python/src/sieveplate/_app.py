"""Declaring an app: cells, messages, outside functions."""

from __future__ import annotations

import contextvars
import copy
import inspect
import sys
import typing
from typing import Any, Callable, Iterable, TypeVar, Union

F = TypeVar("F", bound=Callable[..., Any])
C = TypeVar("C", bound="type[Cell]")

_call_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("call_id", default=None)
#: Set by the worker while a handler runs.
_in_handler: contextvars.ContextVar[bool] = contextvars.ContextVar("in_handler", default=False)


def call_id() -> str:
    """Inside an outside function: an id that stays the same if the call is
    repeated after a crash. Pass it on as an idempotency key."""
    cid = _call_id.get()
    if cid is None:
        raise RuntimeError("call_id() only works inside an outside function")
    return cid


def message(fn: F) -> F:
    """Mark a method as a message: clients and permitted cells may send it.
    Methods without it can only be reached by the cell itself."""
    fn.__sieve_message__ = True  # type: ignore[attr-defined]
    return fn


class Later:
    """The outcome of something a handler asked for. It starts only once this
    message is saved, and comes back as a new message.

    Return it from a handler to answer the caller with the outcome.
    """

    def __init__(self, cell: Cell, wish: dict[str, Any]) -> None:
        self._cell = cell
        self._wish = wish

    def and_then(self, handler: Callable[..., Any] | str, *args: Any) -> Later:
        """When it worked, call ``handler(result, *args)``."""
        self._wish["then"] = {"kind": _own_handler(self._cell, handler), "args": copy.deepcopy(list(args))}
        return self

    def or_else(self, handler: Callable[..., Any] | str, *args: Any) -> Later:
        """When it failed, call ``handler(reason, *args)``. Without this the
        caller, if one is waiting, gets the failure."""
        self._wish["failed"] = {"kind": _own_handler(self._cell, handler), "args": copy.deepcopy(list(args))}
        return self

    def __repr__(self) -> str:
        return f"<Later {self._wish['op']} {self._wish.get('to') or self._wish.get('kind')}>"


def _own_handler(cell: Cell, h: Callable[..., Any] | str) -> str:
    name = h if isinstance(h, str) else getattr(h, "__name__", "")
    if name not in type(cell)._messages and name not in type(cell)._internal:
        raise TypeError(f"{h!r} is not a method of {type(cell).__name__}: pass one, like self.answered")
    return name


class Outside:
    """A function that may touch the world: networks, files, clocks, models.
    Made by :meth:`App.outside`; a cell starts it with :meth:`Cell.run`."""

    def __init__(self, fn: Callable[..., Any], timeout: float) -> None:
        self.fn = fn
        self.timeout = timeout
        self.name = fn.__name__
        self.__doc__ = fn.__doc__
        self.__wrapped__ = fn

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        if _in_handler.get():
            raise RuntimeError(
                f"{self.name} runs outside the cell: use self.run({self.name}, ...) and handle the result with .and_then()"
            )
        return self.fn(*args, **kwargs)


class _Ref:
    """Another cell, seen from a handler: ``self.cell(Ledger, "main").add(5)``."""

    def __init__(self, cell: Cell, to: str) -> None:
        self._cell = cell
        self._to = to

    def __getattr__(self, kind: str) -> Callable[..., Later]:
        if kind.startswith("_"):
            raise AttributeError(kind)

        def send(*args: Any, **kwargs: Any) -> Later:
            return self._cell._wish(
                {"op": "message", "to": self._to, "kind": kind, "args": list(args), "kwargs": kwargs or None}
            )

        return send


class Cell:
    """Base class of every cell. Annotated attributes are its state; each
    needs a default, and all values must be plain JSON."""

    _fields: typing.ClassVar[dict[str, Any]] = {}
    _messages: typing.ClassVar[list[str]] = []
    _internal: typing.ClassVar[list[str]] = []

    #: The cell's own key, e.g. ``alice`` for ``Account/alice``.
    key: typing.ClassVar[str]
    #: Who sent this message: ``client``, ``Type/key`` or ``outside:<name>``.
    caller: typing.ClassVar[str]

    def __init_subclass__(cls, **kw: Any) -> None:
        super().__init_subclass__(**kw)
        fields: dict[str, Any] = {}
        for k in reversed(cls.__mro__):
            if k is object or k is Cell:
                continue
            for name, ann in _annotations(k).items():
                if name.startswith("_") or "ClassVar" in str(ann):
                    continue
                _free(cls, name)
                if name not in k.__dict__:
                    raise TypeError(f"{cls.__name__}.{name} needs a default, like `{name}: int = 0`")
                fields[name] = k.__dict__[name]
        cls._fields = fields
        cls._messages, cls._internal = [], []
        for name, fn in inspect.getmembers(cls, inspect.isfunction):
            if name.startswith("_") or fn is Cell.__dict__.get(name):
                continue
            _free(cls, name)
            if inspect.iscoroutinefunction(fn) or inspect.isgeneratorfunction(fn):
                raise TypeError(
                    f"{cls.__name__}.{name}: handlers are plain functions. Put slow work in an "
                    f"@app.outside function and start it with self.run()"
                )
            (cls._messages if getattr(fn, "__sieve_message__", False) else cls._internal).append(name)

    @classmethod
    def _make(cls, key: str, caller: str, state: dict[str, Any] | None) -> Cell:
        self = cls.__new__(cls)
        d = self.__dict__
        d["key"], d["caller"], d["_wishes"] = key, caller, []
        for name, default in cls._fields.items():
            d[name] = state[name] if state is not None and name in state else copy.deepcopy(default)
        return self

    def __setattr__(self, name: str, value: Any) -> None:
        if name not in self._fields:
            raise AttributeError(
                f"{type(self).__name__} has no state called '{name}': declare it on the class, like `{name}: int = 0`"
            )
        self.__dict__[name] = value

    def _state(self) -> dict[str, Any]:
        return {n: self.__dict__[n] for n in self._fields}

    def _wish(self, w: dict[str, Any]) -> Later:
        # A copy: what the handler does to its values next is not meant here.
        later = Later(self, copy.deepcopy(w))
        self.__dict__["_wishes"].append(later)
        return later

    def run(self, fn: Outside, *args: Any) -> Later:
        """Start an outside function once this message is saved."""
        if not isinstance(fn, Outside):
            raise TypeError(f"{getattr(fn, '__name__', fn)!r} is not an outside function: mark it with @app.outside")
        return self._wish({"op": "run", "to": fn.name, "args": list(args)})

    def cell(self, type_: Union[type[Cell], str], key: str) -> Any:
        """Another cell. Sending to it needs ``may_message`` on this cell."""
        return _Ref(self, f"{type_ if isinstance(type_, str) else type_.__name__}/{key}")

    def after(self, seconds: float, handler: Callable[..., Any] | str, *args: Any) -> Later:
        """Send this cell one of its own messages later, also after a restart."""
        if seconds < 0:
            raise ValueError("seconds must not be negative")
        return self._wish(
            {"op": "after", "kind": _own_handler(self, handler), "args": list(args), "ms": int(seconds * 1000)}
        )


def _free(cls: type[Cell], name: str) -> None:
    if name in ("key", "caller", "run", "cell", "after"):
        raise TypeError(f"{cls.__name__}.{name}: every cell already has a '{name}', pick another name")


def _annotations(k: type) -> dict[str, Any]:
    if sys.version_info >= (3, 14):
        import annotationlib

        return annotationlib.get_annotations(k, format=annotationlib.Format.FORWARDREF)
    return k.__dict__.get("__annotations__", {})


class App:
    """What ``sieveplate run`` runs: a name, its cells and outside functions."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.cells: dict[str, type[Cell]] = {}
        self.outsides: dict[str, Outside] = {}
        self._rules: dict[str, dict[str, Any]] = {}
        self._file = sys._getframe(1).f_code.co_filename

    def outside(self, fn: Any = None, *, timeout: float = 60) -> Any:
        """Declare a function that touches the world (sync or async).

        It runs in a separate process with your normal rights, after the
        message that asked for it is saved. ``timeout`` is in seconds.
        """

        def add(f: Callable[..., Any]) -> Outside:
            o = Outside(f, timeout)
            if o.name in self.outsides:
                raise TypeError(f"two outside functions are called {o.name}")
            self.outsides[o.name] = o
            return o

        return add(fn) if fn is not None else add

    def cell(
        self,
        cls: Any = None,
        *,
        may_message: Iterable[Union[type[Cell], str]] = (),
        may_run: Iterable[Outside] = (),
        sleep_after: float = 30,
    ) -> Any:
        """Declare a cell type. It can reach nothing but itself unless you
        list it: other cells in ``may_message`` (a class, ``"Type"`` or
        ``"Type/key"``), outside functions in ``may_run``."""

        def add(c: C) -> C:
            if not (isinstance(c, type) and issubclass(c, Cell)):
                raise TypeError(f"{c!r} must be a class that extends Cell")
            if c.__name__ in self.cells:
                raise TypeError(f"two cells are called {c.__name__}")
            runs = list(may_run)
            for r in runs:
                if not isinstance(r, Outside):
                    raise TypeError(f"may_run of {c.__name__}: {r!r} is not an outside function")
            self.cells[c.__name__] = c
            self._rules[c.__name__] = {
                "messages": c._messages,
                "internal": c._internal,
                "may_message": [m if isinstance(m, str) else m.__name__ for m in may_message],
                "may_run": [r.name for r in runs],
                "sleep_after_ms": int(sleep_after * 1000),
            }
            return c

        return add(cls) if cls is not None else add

    def manifest(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "cells": self._rules,
            "outside": {n: {"timeout_ms": int(o.timeout * 1000)} for n, o in self.outsides.items()},
        }

    def running(self, *options: str, data: str | None = None) -> Any:
        """Run this app in the background, for tests and scripts::

            with app.running() as client:
                assert client.cell(Account, "alice").deposit(5) == 5

        Without ``data`` everything is kept in a folder that is deleted at
        the end. ``options`` are passed to ``sieve kit run``.
        """
        from ._launch import running

        return running(self._file, list(options), data)
