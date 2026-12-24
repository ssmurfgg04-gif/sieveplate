"""Wheels carry a ready-made sieve program: SIEVE_BIN says which file,
SIEVE_WHEEL_PLATFORM for what machines (a wheel platform tag). Without them
the wheel is pure Python and looks for `sieve` on PATH."""

import os

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


class SieveProgram(BuildHookInterface):
    def initialize(self, version, build_data):
        platform = os.environ.get("SIEVE_WHEEL_PLATFORM")
        if platform and version == "standard":
            build_data["force_include"][os.environ["SIEVE_BIN"]] = "sieveplate/_bin/sieve"
            build_data["pure_python"] = False
            build_data["tag"] = f"py3-none-{platform}"
