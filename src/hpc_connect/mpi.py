# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import logging
import os
import shutil

from .launch import LaunchAdapter
from .launch import LaunchSpec

logger = logging.getLogger("hpc_connect.mpi.launch")


class MPIExecAdapter(LaunchAdapter):
    name: str = "mpiexec"

    def executable(self) -> str:
        # The first PATH directory with either launcher wins, so the MPI put first on PATH
        # is the one used; within a directory, mpirun is preferred
        for dir in os.get_exec_path():
            for name in ("mpirun", "mpiexec"):
                if (exec := shutil.which(name, path=dir)) is not None:
                    return os.fsdecode(exec)
        raise ValueError("mpirun: executable not found on PATH")

    def join_specs(self, specs: list["LaunchSpec"]) -> list[str]:
        exec = self.executable()
        if len(specs) > 1:
            return self._join_mpmd(exec, specs)
        return self._join_spmd(exec, specs[0])

    def _join_spmd(self, exec: str, spec: LaunchSpec) -> list[str]:
        return [
            exec,
            *self.expand(self.default_args, spec.processes),
            *self.expand(spec.args, spec.processes),
        ]

    def _join_mpmd(self, exec: str, specs: list["LaunchSpec"]) -> list[str]:
        np = sum(spec.processes for spec in specs if spec.processes)
        argv = [exec, *self.expand(self.default_args, np)]
        for i, spec in enumerate(specs):
            if i > 0:
                argv.append(":")
            argv.extend(self.expand(spec.args, spec.processes or 1))
        return argv
