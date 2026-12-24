"""The process that runs an app's code for the sieve host.

Speaks docs/kit-protocol.md on file descriptor 3. Started twice: once locked
down for handlers (role ``cells``), once with normal rights for outside
functions (role ``outside``).
"""

from __future__ import annotations

import asyncio
import contextvars
import importlib.util
import inspect
import json
import os
import socket
import sys
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from ._app import App, Later, _call_id, _in_handler
from ._errors import CellError

PROTOCOL = 1


def load_app(path: str) -> App:
    file = Path(path).resolve()
    sys.path.insert(0, str(file.parent))
    spec = importlib.util.spec_from_file_location(file.stem, file)
    if spec is None or spec.loader is None:
        raise SystemExit(f"{path} is not a Python file")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[file.stem] = mod
    spec.loader.exec_module(mod)
    apps = {id(v): v for v in vars(mod).values() if isinstance(v, App)}
    if len(apps) != 1:
        raise SystemExit(f"{file.name} must define one App, like `app = App(\"name\")`; it has {len(apps)}")
    return next(iter(apps.values()))


def check(v: Any, where: str) -> None:
    """Refuse what JSON would silently change or drop."""
    if v is None or isinstance(v, (str, bool, int, float)):
        return
    if isinstance(v, (list, tuple)):
        for i, x in enumerate(v):
            check(x, f"{where}[{i}]")
    elif isinstance(v, dict):
        for k, x in v.items():
            if not isinstance(k, str):
                raise TypeError(f"{where} has the key {k!r}: keys must be strings")
            check(x, f"{where}[{k!r}]")
    elif isinstance(v, Later):
        raise TypeError(f"{where} is something that has not happened yet: return it on its own, or use .and_then()")
    else:
        raise TypeError(f"{where} is a {type(v).__name__}: use plain values, lists and dicts with string keys")


def dumps(v: Any) -> str:
    return json.dumps(v, allow_nan=False, separators=(",", ":"))


def why(e: BaseException) -> str:
    """The error as the caller sees it: what, and where in the app."""
    app_dir = os.path.dirname(os.path.realpath(sys.argv[1])) + os.sep
    for f in reversed(traceback.extract_tb(e.__traceback__)):
        if f.filename.startswith(app_dir) and "site-packages" not in f.filename:
            return f"{type(e).__name__}: {e} ({os.path.basename(f.filename)}:{f.lineno})"
    return f"{type(e).__name__}: {e}"


def fits(fn: Any, args: list[Any], kwargs: dict[str, Any]) -> None:
    try:
        inspect.signature(fn).bind(*args, **kwargs)
    except TypeError as e:
        raise CellError(f"{fn.__name__}: {e}", "invalid") from None


def turn(app: App, m: dict[str, Any]) -> str:
    cls = app.cells[m["cell"]]
    cell = cls._make(m["key"], m["caller"], m["state"])
    handler = getattr(cell, m["kind"])
    args, kwargs = m["args"], m.get("kwargs") or {}
    fits(handler, args, kwargs)
    result = handler(*args, **kwargs)
    wishes = cell.__dict__["_wishes"]
    out: dict[str, Any] = {"t": "ok", "id": m["id"]}
    if isinstance(result, Later):
        if result not in wishes:
            raise TypeError(f"{m['kind']} returned something another message asked for")
        out["later"] = wishes.index(result)
    else:
        check(result, f"the result of {m['kind']}")
        out["result"] = result
    out["state"] = cell._state()
    for k, v in out["state"].items():
        check(v, f"self.{k}")
    out["effects"] = [w._wish for w in wishes]
    for w in out["effects"]:
        check(w["args"], "the arguments")
        check(w.get("kwargs"), "the arguments")
        for n in ("then", "failed"):
            check(w.get(n), "the arguments")
    return dumps(out)


def failure(mid: int, e: BaseException) -> str:
    if isinstance(e, CellError) and e.code in ("refused", "invalid"):
        return dumps({"t": "err", "id": mid, "error": str(e), "code": e.code})
    traceback.print_exception(type(e), e, e.__traceback__)
    return dumps({"t": "err", "id": mid, "error": why(e)})


def serve_cells(app: App, sock: socket.socket) -> None:
    for line in sock.makefile("rb"):
        m = json.loads(line)

        def one() -> str:
            _in_handler.set(True)
            try:
                return turn(app, m)
            except Exception as e:  # noqa: BLE001 - every failure is an answer
                return failure(m["id"], e)

        # A fresh context: nothing set in one message is seen by the next.
        sock.sendall(contextvars.copy_context().run(one).encode() + b"\n")


def serve_outside(app: App, sock: socket.socket) -> None:
    lock = threading.Lock()
    pool = ThreadPoolExecutor(64, thread_name_prefix="outside")
    loop = asyncio.new_event_loop()
    threading.Thread(target=loop.run_forever, daemon=True).start()

    def answer(m: dict[str, Any], result: Any, e: BaseException | None) -> None:
        try:
            if e is not None:
                raise e
            check(result, f"the result of {m['fn']}")
            out = dumps({"t": "ok", "id": m["id"], "result": result})
        except Exception as err:  # noqa: BLE001
            out = failure(m["id"], err)
        with lock:
            sock.sendall(out.encode() + b"\n")

    def run_sync(m: dict[str, Any], fn: Any) -> None:
        _call_id.set(m["call_id"])
        try:
            fits(fn, m["args"], {})
            r, e = fn(*m["args"]), None
        except Exception as err:  # noqa: BLE001
            r, e = None, err
        answer(m, r, e)

    async def run_async(m: dict[str, Any], fn: Any) -> None:
        _call_id.set(m["call_id"])
        try:
            fits(fn, m["args"], {})
            r, e = await fn(*m["args"]), None
        except Exception as err:  # noqa: BLE001
            r, e = None, err
        answer(m, r, e)

    for line in sock.makefile("rb"):
        m = json.loads(line)
        fn = app.outsides[m["fn"]].fn
        if inspect.iscoroutinefunction(fn):
            asyncio.run_coroutine_threadsafe(run_async(m, fn), loop)
        else:
            pool.submit(contextvars.Context().run, run_sync, m, fn)


def main() -> None:
    os.set_inheritable(3, False)
    sock = socket.socket(fileno=3)
    role = os.environ.get("SIEVEPLATE_ROLE", "cells")
    app = load_app(sys.argv[1])
    sock.sendall(dumps({"t": "app", "v": PROTOCOL, "app": app.manifest()}).encode() + b"\n")
    try:
        (serve_outside if role == "outside" else serve_cells)(app, sock)
    except OSError:
        pass
    # The host is gone: stop at once, also with outside calls under way.
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
