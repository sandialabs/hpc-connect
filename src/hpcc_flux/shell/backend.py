# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import io
import logging
import math
import os
import shutil
from typing import Any

import hpc_connect
from hpc_connect.launch import LaunchAdapter
from hpc_connect.launch import LaunchSpec
from hpc_connect.topology import HeterogeneousTopologyError
from hpc_connect.util import set_executable

from ..discover import read_resource_info
from .process import FluxProcess

logger = logging.getLogger("hpc_connect.flux.shell.backend")


class FluxBackend(hpc_connect.Backend):
    type = "flux.sh"

    def __init__(self, cfg: dict[str, Any] | None = None) -> None:
        flux = shutil.which("flux")
        if flux is None:
            raise ValueError("flux not found on PATH")
        self._resource_specs: list[dict] | None = None
        super().__init__(cfg=cfg)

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
            adapter=FluxAdapter(backend=self, config=self.config["submit"])
        )

    def launch_adapter(self) -> "FluxRunAdapter":
        return FluxRunAdapter(backend=self, config=self.config["launch"])

    def launcher(self) -> hpc_connect.HPCLauncher:
        return hpc_connect.HPCLauncher(adapter=self.launch_adapter())


class FluxAdapter:
    def __init__(self, backend: FluxBackend, config: dict[str, Any]) -> None:
        self.config = config
        self.backend = backend
        flux = shutil.which("flux")
        if flux is None:
            raise ValueError("flux not found on PATH")

    def polling_interval(self) -> float:
        if self.config["polling_interval"] > 0:
            return self.config["polling_interval"]
        return 15.0

    def prepare(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> hpc_connect.JobSpec:
        duration = int(spec.time_limit + 60)
        sh = shutil.which("sh")
        script_name = spec.resolved_script_name()
        script = spec.workspace / script_name
        script.parent.mkdir(exist_ok=True)
        alloc = self.get_alloc_settings(spec.cpus, spec.gpus, spec.nodes)
        s = io.StringIO()
        s.write(f"#!{sh}\n")
        s.write("#flux: --nodes=%(nodes)d\n")
        s.write("#flux: --nslots=%(num_slots)d\n")
        s.write("#flux: --cores-per-slot=%(cores_per_slot)d\n")
        if exclusive:
            # Whole nodes, with all their GPUs.
            s.write("#flux: --exclusive\n")
        elif alloc["gpus_per_slot"] > 0:
            s.write("#flux: --gpus-per-slot=%(gpus_per_slot)d\n")
        s.write("#flux: --time-limit=%(time_limit)ds\n")
        if spec.output:
            s.write(f"#flux: --output={spec.output}\n")
        if spec.error:
            s.write(f"#flux: --error={spec.error}\n")
        for arg in self.config["default_options"]:
            s.write(f"#flux: {arg}\n")
        for arg in spec.submit_args:
            s.write(f"#flux: {arg}\n")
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
            "time_limit": duration,
            "cpus_per_node": self.backend.uniform_per_node("cpu"),
            "gpus_per_node": self.backend.uniform_per_node("gpu"),
            **alloc,
        }
        with open(script, "w") as fh:
            fh.write(s.getvalue() % kwds)
        set_executable(script)
        return spec.with_updates(commands=[str(script)], script_name=script_name)

    def submit(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> hpc_connect.HPCProcess:
        s = self.prepare(spec, exclusive=exclusive)
        return FluxProcess(s.commands[0], job_name=spec.name)

    def get_alloc_settings(
        self, cpus: int | None = None, gpus: int | None = None, nodes: int | None = None
    ) -> dict[str, Any]:
        alloc: dict[str, Any] = {}
        if nodes is not None:
            if cpus is None:
                cpus = nodes * self.backend.uniform_per_node("cpu")
            if gpus is None:
                try:
                    gpus = nodes * self.backend.uniform_per_node("gpu")
                except HeterogeneousTopologyError:
                    raise
                except ValueError:
                    gpus = 0
        else:
            cpus = cpus or 1
            gpus = gpus or 0
            nodes = self.backend.nodes_required(max_cpus=cpus, max_gpus=gpus)

        alloc["num_nodes"] = nodes
        alloc["num_slots"] = nodes
        if nodes > 1:
            cpus = max(1, math.ceil(cpus / nodes))
            gpus = max(0, math.ceil(gpus / nodes))

        alloc["cores_per_slot"] = cpus
        alloc["gpus_per_slot"] = gpus
        return alloc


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
        view = self.backend.resource_view(ranks=spec.processes)
        for opt in self.config["default_options"]:
            argv.append(self.expand_one(opt, **view))
        launch_opts, program_opts = spec.partition()
        for opt in launch_opts:
            argv.append(self.expand_one(opt, **view))
        for opt in self.config["pre_options"]:
            argv.append(self.expand_one(opt, **view))
        for opt in program_opts:
            argv.append(self.expand_one(opt, **view))
        return argv
