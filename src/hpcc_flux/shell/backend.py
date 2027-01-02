# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import logging
import os
import shutil
from typing import Any

import hpc_connect
from hpc_connect.launch import LaunchAdapter
from hpc_connect.launch import LaunchSpec

from ..batch import FluxBatchAdapter
from ..discover import read_resource_info
from .process import FluxProcess

logger = logging.getLogger("hpc_connect.flux.shell.backend")


class FluxBackend(hpc_connect.Backend):
    type = "flux.sh"

    def __init__(self, **options: Any) -> None:
        flux = shutil.which("flux")
        if flux is None:
            raise ValueError("flux not found on PATH")
        self._resource_specs: list[dict] | None = None
        super().__init__(**options)

    @classmethod
    def matches(cls, arg: str) -> bool:
        return arg in ("flux-shell", "flux.sh", "flux:sh")

    @property
    def resource_specs(self) -> list[dict]:
        if self._resource_specs is None:
            if info := read_resource_info():
                self._resource_specs = info
            else:
                raise ValueError("Unable to determine system configuration from flux")
        assert self._resource_specs is not None
        return self._resource_specs

    def supports_dependencies(self) -> bool:
        return True

    def submission_manager(self) -> hpc_connect.HPCSubmissionManager:
        return hpc_connect.HPCSubmissionManager(adapter=FluxAdapter(backend=self))

    def launch_adapter(self) -> "FluxRunAdapter":
        return FluxRunAdapter(backend=self)

    def launcher(self) -> hpc_connect.HPCLauncher:
        return hpc_connect.HPCLauncher(adapter=self.launch_adapter())


class FluxAdapter(FluxBatchAdapter):
    polling_interval = 15.0

    def __init__(self, backend: FluxBackend) -> None:
        super().__init__(backend)
        flux = shutil.which("flux")
        if flux is None:
            raise ValueError("flux not found on PATH")

    def prepare(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> hpc_connect.JobSpec:
        script = self.write_script(spec, exclusive=exclusive)
        return spec.with_updates(commands=[str(script)], script_name=script.name)

    def submit(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> hpc_connect.HPCProcess:
        s = self.prepare(spec, exclusive=exclusive)
        return FluxProcess(s.commands[0], job_name=spec.name)


class FluxRunAdapter(LaunchAdapter):
    def executable(self) -> list[str]:
        exec = shutil.which("flux")
        if exec is None:
            raise ValueError("flux: executable not found on PATH")
        return [os.fsdecode(exec), "run"]

    def join_specs(self, specs: list["LaunchSpec"]) -> list[str]:
        if len(specs) > 1:
            raise ValueError("flux run launch does not support generic MPMD syntax")
        return self._join_spmd(specs[0])

    def _join_spmd(self, spec: LaunchSpec) -> list[str]:
        argv = self.executable()
        argv.extend(self.expand(self.default_args, spec.processes))
        argv.extend(self.expand(spec.args, spec.processes))
        return argv
