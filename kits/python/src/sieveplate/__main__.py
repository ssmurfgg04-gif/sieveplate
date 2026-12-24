"""``sieveplate run app.py`` and ``sieveplate call Type/key message args``."""

from __future__ import annotations

import json
import os
import sys

from ._client import connect
from ._errors import CellError
from ._launch import command, sieve_path

USAGE = """\
sieveplate run APP.py [options]                 run an app until Ctrl-C
sieveplate call TYPE/KEY MESSAGE [ARG...]       send a message, print the answer
sieveplate sieve [ARG...]                       the sieve program itself

Options of run: --listen ADDR:PORT (default 127.0.0.1:7790), --data DIR
(default ./.sieveplate), --workers N, --no-sandbox; `sieveplate sieve kit run
--help` lists all. ARGs of call are JSON, or plain text if they are not.
SIEVEPLATE_URL and SIEVE_API_TOKEN say where and how to call.
"""


def arg(s: str) -> object:
    try:
        return json.loads(s)
    except ValueError:
        return s


def main() -> None:
    a = sys.argv[1:]
    if len(a) >= 2 and a[0] == "run" and not a[1].startswith("-"):
        cmd = command(a[1], a[2:])
        os.execv(cmd[0], cmd)
    elif len(a) >= 3 and a[0] == "call" and "/" in a[1]:
        type_, key = a[1].split("/", 1)
        try:
            out = connect().call(type_, key, a[2], [arg(x) for x in a[3:]])
        except CellError as e:
            sys.exit(f"{e.code}: {e}")
        print(json.dumps(out, indent=2, ensure_ascii=False))
    elif a and a[0] == "sieve":
        s = sieve_path()
        os.execv(s, [s, *a[1:]])
    else:
        print(USAGE, end="")
        sys.exit(0 if a in (["--help"], ["-h"], ["help"]) else 2)


if __name__ == "__main__":
    main()
