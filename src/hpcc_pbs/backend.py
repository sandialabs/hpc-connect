# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import logging
import math
import shutil
from typing import Any

import hpc_connect
from hpc_connect.mpi import MPIExecAdapter
from hpc_connect.submit import SubmissionAdapter
from hpc_connect.util import set_executable
from hpc_connect.util.time import hhmmss

from .discover import read_pbsnodes
from .process import PBSProcess

logger = logging.getLogger("hpc_connect.pbs.backend")


class PBSBackend(hpc_connect.Backend):
    type = "pbs"

    def __init__(self, cfg: dict[str, Any] | None = None) -> None:
        qsub = shutil.which("qsub")
        if qsub is None:
            raise ValueError("qsub not found on PATH")
        qstat = shutil.which("qstat")
        if qstat is None:
            raise ValueError("qstat not found on PATH")
        qdel = shutil.which("qdel")
        if qdel is None:
            raise ValueError("qdel not found on PATH")
        self._resource_specs: list[dict] | None = None
        super().__init__(cfg=cfg)

    @property
    def resource_specs(self) -> list[dict]:
        if self._resource_specs is None:
            if resources := read_pbsnodes():
                self._resource_specs = resources
            else:
                raise ValueError("Unable to determine system configuration from pbsnodes")
        assert self._resource_specs is not None
        return self._resource_specs

    @classmethod
    def default_config(cls) -> dict[str, Any]:
        return {
            "config": {},
            "type": cls.type,
            "launch": {
                "default_options": [],
                "pre_options": [],
                "mpmd": {"global_options": [], "local_options": []},
            },
            "submit": {"default_options": [], "polling_interval": 5.0},
        }

    def submission_manager(self) -> hpc_connect.HPCSubmissionManager:
        return hpc_connect.HPCSubmissionManager(
            adapter=QsubAdapter(backend=self, config=self.config["submit"])
        )

    def launch_adapter(self) -> MPIExecAdapter:
        return MPIExecAdapter(backend=self, config=self.config["launch"])

    def launcher(self) -> hpc_connect.HPCLauncher:
        return hpc_connect.HPCLauncher(adapter=self.launch_adapter())


class QsubAdapter(SubmissionAdapter):
    def __init__(self, backend: PBSBackend, config: dict[str, Any]) -> None:
        qsub = shutil.which("qsub")
        if qsub is None:
            raise ValueError("qsub not found on PATH")
        super().__init__(config=config)
        self.backend = backend

    def polling_interval(self) -> float:
        return super().polling_interval() or 5.0

    def cpus_per_node(self, spec: hpc_connect.JobSpec, exclusive: bool) -> int:
        """Number of CPUs to request on each node of the allocation.

        An exclusive job requests every CPU the node exposes; otherwise the job's
        ``cpus`` are spread over its nodes (``None`` means all of them).
        """
        per_node = self.backend.uniform_per_node("cpu")
        if exclusive or spec.cpus is None:
            return per_node
        return max(1, math.ceil(spec.cpus / (spec.nodes or 1)))

    def gpus_per_node(self, spec: hpc_connect.JobSpec, exclusive: bool) -> int:
        """Number of GPUs to request on each node of the allocation.

        An exclusive job that requests any GPUs at all gets every GPU the node
        exposes; otherwise the job's ``gpus`` are spread over its nodes.  Returns 0
        when the node has no GPUs or the job requested none, in which case no
        ``:gpus=`` resource is added to the ``-l nodes`` line (keeps CPU-only PBS
        targets unchanged).
        """
        per_node = self.backend.count_per_node("gpu", default=0)
        if per_node <= 0:
            return 0
        # gpus is None => request unknown; assume all of the node's GPUs.
        # gpus == 0 => explicitly no GPUs.
        if spec.gpus is None:
            return per_node
        if spec.gpus <= 0:
            return 0
        if exclusive:
            return per_node
        return math.ceil(spec.gpus / (spec.nodes or 1))

    def prepare(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> hpc_connect.JobSpec:
        sh = shutil.which("sh")
        script_name = spec.resolved_script_name()
        script = spec.workspace / script_name
        script.parent.mkdir(exist_ok=True)
        cpus_per_node = self.cpus_per_node(spec, exclusive=exclusive)
        gpus_per_node = self.gpus_per_node(spec, exclusive=exclusive)
        resource_line = f"nodes={spec.nodes}:ppn={cpus_per_node}"
        if gpus_per_node > 0:
            resource_line += f":gpus={gpus_per_node}"
        with open(script, "w") as fh:
            fh.write(f"#!{sh}\n")
            fh.write("#PBS -V\n")
            fh.write(f"#PBS -N {spec.name}\n")
            fh.write(f"#PBS -l {resource_line}\n")
            fh.write(f"#PBS -l walltime={hhmmss(spec.time_limit * 1.25, threshold=0)}\n")
            if spec.output:
                if spec.output == spec.error:
                    fh.write("#PBS -j oe\n")
                fh.write(f"#PBS -o {spec.output}\n")
            if spec.error:
                if spec.error != spec.output:
                    fh.write(f"#PBS -e {spec.error}\n")
            for arg in self.config["default_options"]:
                fh.write(f"#PBS {arg}\n")
            for arg in spec.submit_args:
                fh.write(f"#PBS {arg}\n")
            for var, val in spec.env.items():
                if val is None:
                    fh.write(f"unset {var}\n")
                else:
                    fh.write(f'export {var}="{val}"\n')
            for command in spec.commands:
                fh.write(f"{command}\n")
        set_executable(script)
        return spec.with_updates(commands=[str(script)], script_name=script_name)

    def submit(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> hpc_connect.HPCProcess:
        s = self.prepare(spec, exclusive=exclusive)
        return PBSProcess(s.commands[0])
