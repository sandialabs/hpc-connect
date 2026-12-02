# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import io
import logging
import os
import shutil
import sys
from typing import Any

import hpc_connect
from hpc_connect.submit import SubmissionAdapter
from hpc_connect.util import set_executable
from hpc_connect.util.time import hhmmss

from .discover import read_sinfo
from .launch import SrunAdapter
from .process import SlurmProcess

logger = logging.getLogger("hpc_connect.slurm.submit")


def _hpc_connect_version() -> str:
    try:
        from hpc_connect import version

        return str(version.version)
    except Exception:
        return "unknown"


class SlurmBackend(hpc_connect.Backend):
    type = "slurm"

    def __init__(self, cfg: dict[str, Any] | None = None) -> None:
        sbatch = shutil.which("sbatch")
        if sbatch is None:
            raise ValueError("sbatch not found on PATH")
        sacct = shutil.which("sacct")
        if sacct is None:
            raise ValueError("sacct not found on PATH")
        self._resource_specs: list[dict] | None = None
        super().__init__(cfg=cfg)

    @property
    def allow_hyperthreading(self) -> bool:
        """Count hardware threads as schedulable CPUs. Set via
        ``get_backend("slurm", allow_hyperthreading=True)``."""
        return bool(self.config.get("config", {}).get("allow_hyperthreading", False))

    @property
    def resource_specs(self) -> list[dict]:
        if self._resource_specs is None:
            if sinfo := read_sinfo(allow_hyperthreading=self.allow_hyperthreading):
                self._resource_specs = sinfo
            else:
                raise ValueError("Unable to determine system configuration from sinfo")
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
            "submit": {"default_options": [], "polling_interval": 15.0},
        }

    def supports_dependencies(self) -> bool:
        return True

    def submission_manager(self) -> hpc_connect.HPCSubmissionManager:
        return hpc_connect.HPCSubmissionManager(
            adapter=SbatchAdapter(backend=self, config=self.config["submit"])
        )

    def launch_adapter(self):
        return SrunAdapter(backend=self, config=self.config["launch"])

    def launcher(self) -> hpc_connect.HPCLauncher:
        return hpc_connect.HPCLauncher(adapter=self.launch_adapter())


class SbatchAdapter(SubmissionAdapter):
    def __init__(self, backend: SlurmBackend, config: dict[str, Any]) -> None:
        super().__init__(config=config)
        self.backend = backend
        sbatch = shutil.which("sbatch")
        if sbatch is None:
            raise ValueError("sbatch not found on PATH")

    def polling_interval(self) -> float:
        return super().polling_interval() or 15.0

    def prepare(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> hpc_connect.JobSpec:
        sh = shutil.which("sh")
        script_name = spec.resolved_script_name()
        script = spec.workspace / script_name
        script.parent.mkdir(exist_ok=True)
        logger.debug(
            "Writing Slurm batch script for job %r: hpc_connect %s from %s "
            "(python %s); nodes=%s cpus=%s gpus=%s",
            spec.name,
            _hpc_connect_version(),
            os.path.dirname(hpc_connect.__file__),
            sys.executable,
            spec.nodes,
            spec.cpus,
            spec.gpus,
        )
        s = io.StringIO()
        s.write(f"#!{sh}\n")
        s.write("#SBATCH --nodes=%(nodes)d\n")
        for option in self.resource_options(spec, exclusive=exclusive):
            s.write(f"#SBATCH {option}\n")
        s.write("#SBATCH --time=%(time_limit)s\n")
        s.write("#SBATCH --job-name=%(job_name)s\n")
        if spec.error:
            s.write(f"#SBATCH --error={spec.error}\n")
        if spec.output:
            s.write(f"#SBATCH --output={spec.output}\n")
        if spec.dependencies:
            s.write(f"#SBATCH --dependency=afterany:{':'.join(spec.dependencies)}\n")
        for arg in self.config["default_options"]:
            s.write(f"#SBATCH {arg}\n")
        for arg in spec.submit_args:
            s.write(f"#SBATCH {arg}\n")
        for var, val in spec.env.items():
            if val is None:
                s.write(f"unset {var}\n")
            else:
                s.write(f'export {var}="{val}"\n')
        for command in spec.commands:
            s.write(f"{command}\n")
        kwds = {
            "nodes": spec.nodes,
            "job_name": spec.name,
            "time_limit": hhmmss(spec.time_limit * 1.25, threshold=0),
            "cpus_per_node": self.backend.uniform_per_node("cpu"),
            "gpus_per_node": self.backend.uniform_per_node("gpu"),
        }
        with open(script, "w") as fh:
            fh.write(s.getvalue() % kwds)
        set_executable(script)
        return spec.with_updates(commands=[str(script)], script_name=script_name)

    def resource_options(self, spec: hpc_connect.JobSpec, exclusive: bool) -> list[str]:
        """The ``sbatch`` options that size the allocation.

        An exclusive job gets whole nodes, with all their CPUs, GPUs and memory.
        Otherwise the job asks for ``spec.cpus`` tasks and ``spec.gpus`` GPUs; a
        count left as ``None`` means all of that resource on ``spec.nodes`` nodes.
        """
        if exclusive:
            return ["--exclusive", "--mem=0"]
        nodes = spec.nodes or 1
        cpus = spec.cpus if spec.cpus is not None else nodes * self.backend.count_per_node("cpu")
        gpus = (
            spec.gpus
            if spec.gpus is not None
            else nodes * self.backend.count_per_node("gpu", default=0)
        )
        options = [f"--ntasks={cpus}"]
        if gpus > 0:
            options.append(f"--gpus={gpus}")
        return options

    def submit(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> hpc_connect.HPCProcess:
        s = self.prepare(spec, exclusive=exclusive)
        return SlurmProcess(s.commands[0])
