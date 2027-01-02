# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT
import os
import shlex
from typing import TYPE_CHECKING

from ..launch import argp

if TYPE_CHECKING:
    import argparse

description = "Wrapper to launch tool, such as mpiexec or srun"
add_help = False

USAGE = """\
usage: hpc-launch [-h] [--dryrun] [launch options] program [program options]

  -h        Show this message and exit.  For the launcher's help, use --help
  --dryrun  Print the command line, but do not run it
"""


def setup_parser(parser: "argparse.ArgumentParser") -> None:
    # argparse would take an option added here from mpiexec or the program: -host is read as -h
    pass


def execute(args: "argparse.Namespace") -> None:
    from .. import get_backend

    argv = args.extra_args
    program = argp(argv)
    options = argv if program == -1 else argv[:program]
    dryrun = "--dryrun" in options
    if dryrun:
        argv.remove("--dryrun")
    if not argv or argv[0] == "-h":
        print(USAGE, end="")
        return
    cmd = get_backend(args.backend).build_launch_argv(argv)
    if dryrun:
        print(shlex.join(cmd))
        return
    os.execvp(cmd[0], cmd)  # nosec B606
