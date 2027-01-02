# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT
import logging
import os
import re
import shlex
import shutil
import subprocess
from typing import Any
from typing import Sequence

from .backend import Backend

logger = logging.getLogger("hpc_connect.launch")

PLACEHOLDER = re.compile(r"%\((np|ranks|nodes|ranks_per_node)\)d")


class HPCLauncher:
    def __init__(self, adapter: "LaunchAdapter") -> None:
        self.backend = adapter.backend

    def __call__(
        self, args: list[str], echo: bool = False, **kwargs: Any
    ) -> subprocess.CompletedProcess:
        return self.submit(args, echo=echo, **kwargs)

    def submit(
        self, args: list[str], echo: bool = False, **kwargs: Any
    ) -> subprocess.CompletedProcess:
        argv = self.backend.build_launch_argv(args)
        if echo:
            print(f"Command line: {shlex.join(argv)}")
        return subprocess.run(argv, **kwargs)


class LaunchAdapter:
    name: str

    def __init__(self, *, backend: "Backend") -> None:
        self.backend = backend
        self.default_args = shlex.split(os.getenv("HPC_CONNECT_LAUNCH_ARGS", ""))

    def build_argv(self, args: list[str]) -> list[str]:
        specs = self.parse(args)
        return self.join_specs(specs)

    def join_specs(self, specs: list["LaunchSpec"]) -> list[str]:
        raise NotImplementedError

    def parse(self, args: list[str]) -> list["LaunchSpec"]:
        parser = ArgumentParser()
        return parser.parse_args(args)

    def expand(self, args: list[str], ranks: int | None) -> list[str]:
        """Replace placeholders such as ``%(np)d`` in *args* with the values for *ranks* processes."""
        args = [str(arg) for arg in args]
        if not any(PLACEHOLDER.search(arg) for arg in args):
            return args
        # resource_view() may query the scheduler
        view = self.backend.resource_view(ranks=ranks)
        return [PLACEHOLDER.sub(lambda m: str(view[m[1]]), arg) for arg in args]


class LaunchSpec:
    def __init__(self, args: list[str], processes: int | None = None) -> None:
        self.args = list(args)
        self.processes = processes

    def __repr__(self) -> str:
        return f"LaunchSpec({shlex.join(self.args)})"

    def partition(self) -> tuple[list[str], list[str]]:
        i = argp(self.args)
        if i == -1:
            return [], list(self.args)
        else:
            return self.args[:i], self.args[i:]


class ArgumentParser:
    def parse_args(self, args: Sequence[str]) -> list[LaunchSpec]:
        """Inspect arguments to launch to infer number of processors requested"""
        numproc_flags = {"-n", "-np", "--n", "--np"}
        launchspecs: list[LaunchSpec] = []
        spec: list[str] = []
        processes: int | None = None
        command_seen: bool = False
        iter_args = iter(args or [])
        while True:
            try:
                arg = next(iter_args)
            except StopIteration:
                break
            if shutil.which(arg):
                command_seen = True
            if not command_seen:
                if arg in numproc_flags:
                    s = next(iter_args)
                    processes = int(s)
                    spec.extend([arg, s])
                elif any(arg.startswith(f"{f}=") for f in numproc_flags):
                    i = len(arg.partition("=")[0]) + 1
                    processes = int(arg[i:])
                    spec.append(arg)
                else:
                    spec.append(arg)
            elif arg == ":":
                # MPMD: end of this segment
                launchspecs.append(LaunchSpec(spec, processes))
                spec = []
                command_seen, processes = False, None
            else:
                spec.append(arg)

        if spec:
            launchspecs.append(LaunchSpec(spec, processes))

        return launchspecs


def argp(args: list[str]) -> int:
    for i, arg in enumerate(args):
        if shutil.which(arg):
            return i
    return -1


def launch(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess:
    from . import get_backend

    backend = get_backend()
    launcher = backend.launcher()
    return launcher.submit(args, **kwargs)
