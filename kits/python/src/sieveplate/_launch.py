"""Finding the sieve program and starting it for an app."""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Iterator

from ._client import Client


def sieve_path() -> str:
    """The sieve program: ``SIEVE_BIN``, else the one in this package, else
    the one on PATH."""
    env = os.environ.get("SIEVE_BIN")
    if env:
        return env
    here = Path(__file__).parent / "_bin" / "sieve"
    if here.is_file():
        return str(here)
    found = shutil.which("sieve")
    if found:
        return found
    raise SystemExit(
        "sieveplate: no sieve program for this machine. Ready-made ones cover Linux and macOS on "
        "x86-64 and ARM; to build it yourself, see "
        "https://github.com/ssmurfgg04-gif/sieveplate/tree/main/kits/python#install (Windows is not supported)."
    )


def readable(file: Path) -> list[str]:
    """Folders a locked-down worker needs to read: the app and Python itself."""
    app_dir = file.parent
    # An app right in the home folder must not open all of it to handlers.
    app = file if app_dir in (Path.home().resolve(), Path(app_dir.anchor)) else app_dir
    dirs = [app, Path(sys.prefix), Path(sys.base_prefix), Path(sys.exec_prefix), Path(sys.executable).resolve().parent]
    dirs += [Path(p) for p in sys.path if p]
    dirs.append(Path(__file__).parent.parent)
    home = Path.home()
    seen: dict[str, None] = {}
    for d in dirs:
        if d.exists() and d not in (home, home.resolve(), Path("/")):
            seen.setdefault(str(d))
    return list(seen)


def command(file: str, options: list[str]) -> list[str]:
    path = Path(file).resolve()
    if not path.is_file():
        raise SystemExit(f"sieveplate: there is no file {file}")
    ro = [x for d in readable(path) for x in ("--ro", d)]
    return [
        sieve_path(), "kit", "run", *options, *ro,
        "--", sys.executable, "-m", "sieveplate._worker", str(path),
    ]


@contextlib.contextmanager
def running(file: str, options: list[str], data: str | None) -> Iterator[Client]:
    with tempfile.TemporaryDirectory(prefix="sieveplate-") as tmp:
        ready = Path(tmp) / "ready.json"
        listen = [] if "--listen" in options else ["--listen", "127.0.0.1:0"]
        cmd = command(file, [*options, *listen, "--data", data or f"{tmp}/data", "--ready-file", str(ready)])
        env = dict(os.environ)
        # The worker finds this package also when it is not installed.
        env["PYTHONPATH"] = os.pathsep.join([str(Path(__file__).parent.parent), env.get("PYTHONPATH", "")]).rstrip(os.pathsep)
        p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, env=env)
        try:
            while not ready.exists() or not ready.read_text():
                if p.poll() is not None:
                    raise RuntimeError(f"the app did not start (exit code {p.returncode}, reason above)")
                time.sleep(0.02)
            client = Client(json.loads(ready.read_text())["url"], os.environ.get("SIEVE_API_TOKEN"))
            client.process = p  # type: ignore[attr-defined]
            yield client
        finally:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
                try:
                    p.wait(30)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
