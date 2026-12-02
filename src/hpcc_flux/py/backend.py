# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import logging
import math
import multiprocessing
import multiprocessing.synchronize
import os
import shutil
import time
from typing import Any

import flux  # type: ignore[ty:unresolved-import, import-not-found]
import flux.job  # type: ignore[ty:unresolved-import, import-not-found]

import hpc_connect
from hpc_connect.launch import LaunchAdapter
from hpc_connect.launch import LaunchSpec
from hpc_connect.topology import HeterogeneousTopologyError
from hpc_connect.util import set_executable

from ..discover import read_resource_info
from .futures import FluxFuture
from .process import FluxProcess

logger = logging.getLogger("hpc_connect.flux.py.backend")


class FluxSubmissionManager:
    def __init__(self, *, adapter: "FluxAdapter") -> None:
        self.adapter = adapter

    def submit(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> FluxFuture:
        proc = self.adapter.submit(spec, exclusive=exclusive)
        return FluxFuture(proc, polling_interval=self.adapter.polling_interval())

    def popen(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> FluxProcess:
        return self.adapter.submit(spec, exclusive=exclusive)


class FluxBackend(hpc_connect.Backend):
    type = "flux"

    def __init__(self, cfg: dict[str, Any] | None = None) -> None:
        self._resource_specs: list[dict] | None = None
        self.executor: flux.job.FluxExecutor | None = flux.job.FluxExecutor()
        self.handle = flux.Flux()
        super().__init__(cfg=cfg)

    @classmethod
    def matches(cls, arg: str) -> bool:
        return arg in ("flux", "flux.py", "flux:py")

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
            "submit": {"default_options": [], "polling_interval": 1.0},
        }

    def supports_subscheduling(self) -> bool:
        return True

    def submission_manager(self) -> "FluxSubmissionManager":
        return FluxSubmissionManager(adapter=FluxAdapter(backend=self, config=self.config["submit"]))

    def launch_adapter(self) -> "FluxRunAdapter":
        return FluxRunAdapter(backend=self, config=self.config["launch"])

    def launcher(self) -> hpc_connect.HPCLauncher:
        return hpc_connect.HPCLauncher(adapter=self.launch_adapter())


class FluxAdapter:
    lock: multiprocessing.synchronize.RLock = multiprocessing.RLock()

    def __init__(self, backend: FluxBackend, config: dict[str, Any]) -> None:
        self.config = config
        self.backend = backend

    def polling_interval(self) -> float:
        if self.config["polling_interval"] > 0:
            return self.config["polling_interval"]
        return 1.0

    def submit(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> FluxProcess:
        jobspec = self.prepare(spec, exclusive=exclusive)
        fut = self.backend.executor.submit(jobspec)  # type: ignore
        return FluxProcess(spec.name, future=fut, handle=self.backend.handle)

    def prepare(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> flux.job.Jobspec:
        duration = int(spec.time_limit + 60)
        sh = shutil.which("sh")
        script_name = spec.resolved_script_name()
        script = spec.workspace / script_name
        script.parent.mkdir(exist_ok=True, parents=True)
        alloc = self.get_alloc_settings(spec.cpus, spec.gpus, spec.nodes)
        with open(script, "w") as fh:
            fh.write(f"#!{sh}\n")
            fh.write(f"#flux: --nodes={spec.nodes}\n")
            fh.write(f"#flux: --nslots={alloc['num_slots']}\n")
            fh.write(f"#flux: --cores-per-slot={alloc['cores_per_slot']}\n")
            fh.write(f"#flux: --gpus-per-slot={alloc['gpus_per_slot']}\n")
            fh.write(f"#flux: --time-limit={duration}s\n")
            if spec.output:
                fh.write(f"#flux: --output={spec.output}\n")
            if spec.error:
                fh.write(f"#flux: --error={spec.error}\n")
            for arg in self.config["default_options"]:
                fh.write(f"#flux: {arg}\n")
            for arg in spec.submit_args:
                fh.write(f"#flux: {arg}\n")
            for var, val in spec.env.items():
                if val is None:
                    fh.write(f"unset {var}\n")
                else:
                    fh.write(f'export {var}="{val}"\n')
            for command in spec.commands:
                fh.write(f"{command}\n")
        set_executable(script)
        kwds: dict[str, Any] = {"command": [str(script)], "exclusive": exclusive}
        kwds.update(alloc)
        jobspec = flux.job.JobspecV1.from_nest_command(**kwds)
        jobspec.setattr("system.job.name", spec.name)
        jobspec.stdout = spec.output or "job-ouput.txt"
        jobspec.stderr = spec.error or spec.output or "job-error.txt"
        jobspec.duration = duration or 60.0  # duration is in seconds
        env = os.environ.copy()
        if spec.env:
            for key, val in spec.env.items():
                if val is None:
                    env.pop(key, None)
                else:
                    env[key] = val
        jobspec.environment = env
        return jobspec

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

    def shutdown(self):
        with self.lock:
            if self.backend.executor:
                time.sleep(0.25)
                if flux.job:
                    job_list = flux.job.JobList(self.backend.handle, filters=["running", "pending"])
                    jobs = job_list.jobs()
                    if jobs:
                        logger.warning(f"{len(jobs)} active jobs remain after shutdown")
                self.backend.executor.shutdown(wait=False, cancel_futures=True)
                self.backend.executor = None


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
