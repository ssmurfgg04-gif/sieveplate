"""Calling cells from any Python program."""

from __future__ import annotations

import http.client
import json
import os
import ssl
from typing import Any, Callable, Union
from urllib.parse import quote, urlsplit

from ._app import Cell
from ._errors import CellError, Refused

DEFAULT_URL = "http://127.0.0.1:7790"


def connect(url: str | None = None, token: str | None = None, timeout: float = 130) -> Client:
    """A client for a running app. ``url`` defaults to ``SIEVEPLATE_URL`` or
    http://127.0.0.1:7790, ``token`` to ``SIEVE_API_TOKEN``. For an https
    address with a certificate of your own, SSL_CERT_FILE names the authority."""
    return Client(
        url or os.environ.get("SIEVEPLATE_URL") or DEFAULT_URL,
        token or os.environ.get("SIEVE_API_TOKEN"),
        timeout,
    )


class Client:
    def __init__(self, url: str, token: str | None = None, timeout: float = 130) -> None:
        u = urlsplit(url)
        if u.scheme not in ("http", "https") or not u.hostname:
            raise ValueError(f"{url!r} is not an http(s) address")
        self.url = url.rstrip("/")
        # Reading the authorities takes longer than a call: once is enough.
        self._tls = ssl.create_default_context() if u.scheme == "https" else None
        self._host, self._port, self._base = u.hostname, u.port, u.path.rstrip("/")
        self._token, self._timeout = token, timeout

    def cell(self, type_: Union[type[Cell], str], key: str, *, oneway: bool = False) -> CellRef:
        """One cell. Calling a method on it sends a message and returns the
        answer; with ``oneway`` it returns None as soon as the message is
        safely stored."""
        return CellRef(self, type_ if isinstance(type_, str) else type_.__name__, str(key), oneway)

    def call(
        self, type_: str, key: str, kind: str, args: list[Any], kwargs: dict[str, Any] | None = None, oneway: bool = False
    ) -> Any:
        path = "/".join(quote(p, safe="") for p in ("v1", "cells", type_, key, kind))
        body: Any = {"args": args, "kwargs": kwargs} if kwargs else args
        out = self._request("POST", f"/{path}{'?oneway=1' if oneway else ''}", json.dumps(body, allow_nan=False))
        return out.get("result")

    def app(self) -> dict[str, Any]:
        """What the running app declares."""
        return self._request("GET", "/v1/app")

    def _request(self, method: str, path: str, body: str | None = None) -> Any:
        headers = {"content-type": "application/json"}
        if self._token:
            headers["authorization"] = f"Bearer {self._token}"
        c: http.client.HTTPConnection
        if self._tls:
            c = http.client.HTTPSConnection(self._host, self._port, timeout=self._timeout, context=self._tls)
        else:
            c = http.client.HTTPConnection(self._host, self._port, timeout=self._timeout)
        try:
            c.request(method, self._base + path, body, headers)
            r = c.getresponse()
            data = r.read()
        except TimeoutError:
            raise CellError(f"no answer after {self._timeout} s; the work may go on", "timeout") from None
        except OSError as e:
            raise CellError(f"cannot reach {self.url}: {e}", "unavailable") from None
        finally:
            c.close()
        try:
            out = json.loads(data)
        except ValueError:
            raise CellError(f"{self.url} answered HTTP {r.status}, not a sieveplate app", "unavailable") from None
        if r.status >= 400:
            err = out.get("error") or {}
            if err.get("code") == "refused":
                raise Refused(err.get("message", ""))
            raise CellError(err.get("message", f"HTTP {r.status}"), err.get("code", "failed"))
        return out


class CellRef:
    """A cell seen from outside: ``client.cell(Account, "alice").deposit(5)``."""

    def __init__(self, client: Client, type_: str, key: str, oneway: bool) -> None:
        self._c, self._type, self._key, self._oneway = client, type_, key, oneway

    def __getattr__(self, kind: str) -> Callable[..., Any]:
        if kind.startswith("_"):
            raise AttributeError(kind)

        def send(*args: Any, **kwargs: Any) -> Any:
            return self._c.call(self._type, self._key, kind, list(args), kwargs, self._oneway)

        return send

    def __repr__(self) -> str:
        return f"<cell {self._type}/{self._key} at {self._c.url}>"
