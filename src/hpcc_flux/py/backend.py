# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import argparse
import logging
import multiprocessing
import multiprocessing.synchronize
import os
import shutil
import time
from pathlib import Path
from typing import Any

import flux  # type: ignore[ty:unresolved-import, import-not-found]
import flux.job  # type: ignore[ty:unresolved-import, import-not-found]
from flux.cli.batch import BatchCmd  # type: ignore[ty:unresolved-import, import-not-found]

import hpc_connect
from hpc_connect.launch import LaunchAdapter
from hpc_connect.launch import LaunchSpec

from ..batch import FluxBatchAdapter
from ..discover import read_resource_info
from .futures import FluxFuture
from .process import FluxProcess

logger = logging.getLogger("hpc_connect.flux.py.backend")


class FluxSubmissionManager:
    def __init__(self, *, adapter: "FluxAdapter") -> None:
        self.adapter = adapter

    def submit(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> FluxFuture:
        proc = self.adapter.submit(spec, exclusive=exclusive)
        return FluxFuture(proc, polling_interval=self.adapter.polling_interval)

    def popen(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> FluxProcess:
        return self.adapter.submit(spec, exclusive=exclusive)


class FluxBackend(hpc_connect.Backend):
    type = "flux"

    def __init__(self, **options: Any) -> None:
        self._resource_specs: list[dict] | None = None
        self.executor: flux.job.FluxExecutor | None = flux.job.FluxExecutor()
        self.handle = flux.Flux()
        super().__init__(**options)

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

    def supports_subscheduling(self) -> bool:
        return True

    def supports_dependencies(self) -> bool:
        return True

    def submission_manager(self) -> "FluxSubmissionManager":
        return FluxSubmissionManager(adapter=FluxAdapter(backend=self))

    def launch_adapter(self) -> "FluxRunAdapter":
        return FluxRunAdapter(backend=self)

    def launcher(self) -> hpc_connect.HPCLauncher:
        return hpc_connect.HPCLauncher(adapter=self.launch_adapter())


def parse_script(script: Path, job_name: str) -> tuple[BatchCmd, argparse.Namespace]:
    """Return the ``flux batch`` command for ``script``, and its parsed options."""
    cmd = BatchCmd("flux batch")
    # Flux adds plugin options in run_command(), which also submits. Older Flux has no plugins.
    if plugins := getattr(cmd, "plugins", None):
        for option in plugins.options:
            cmd.parser.add_argument(option.name, **option.kwargs)
    cmd.argv = ["--job-name", job_name, str(script)]
    try:
        cmd.script, args = cmd.process_script(cmd.parser.parse_args(cmd.argv))
    except SystemExit:
        raise hpc_connect.SubmissionFailedError(f"flux batch rejected the options in {script}")
    if args.dry_run:
        raise hpc_connect.SubmissionFailedError("flux:py does not support --dry-run")
    return cmd, args


class FluxAdapter(FluxBatchAdapter):
    backend: FluxBackend
    lock: multiprocessing.synchronize.RLock = multiprocessing.RLock()
    polling_interval = 1.0

    def submit(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> FluxProcess:
        script = self.write_script(spec, exclusive=exclusive)
        cmd, args = parse_script(script, spec.name)
        fut = self.backend.executor.attach(cmd.submit(args))  # type: ignore
        return FluxProcess(spec.name, future=fut, handle=self.backend.handle)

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
        argv.extend(self.expand(self.default_args, spec.processes))
        argv.extend(self.expand(spec.args, spec.processes))
        return argv
