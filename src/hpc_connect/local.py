# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import fnmatch
import json
import logging
import os
import shutil
import subprocess
import time
import weakref
from typing import Any
from typing import TextIO
from typing import Type

import psutil

from .backend import Backend
from .hookspec import hookimpl
from .jobspec import JobSpec
from .launch import HPCLauncher
from .mpi import MPIExecAdapter
from .process import HPCProcess
from .submit import HPCSubmissionManager
from .submit import SubmissionAdapter
from .util import set_executable

logger = logging.getLogger("hpc_connect.subprocess.backend")


class LocalBackend(Backend):
    type = "local"

    def __init__(self, cfg: dict[str, Any] | None = None) -> None:
        self._resource_specs: list[dict[str, Any]] | None = None
        super().__init__(cfg=cfg)

    @classmethod
    def matches(cls, arg: str) -> bool:
        return arg in (cls.type, "shell")

    @property
    def resource_specs(self) -> list[dict]:
        if self._resource_specs is None:
            self._resource_specs = self.discover()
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
            "submit": {"default_options": [], "polling_interval": -1.0},
        }

    def submission_manager(self) -> HPCSubmissionManager:
        return HPCSubmissionManager(adapter=SubprocessAdapter(config=self.config["submit"]))

    def launch_adapter(self) -> MPIExecAdapter:
        return MPIExecAdapter(backend=self, config=self.config["launch"])

    def launcher(self) -> HPCLauncher:
        return HPCLauncher(adapter=self.launch_adapter())

    def discover(self) -> list[dict[str, Any]]:
        if file := os.getenv("HPC_CONNECT_HOSTFILE"):
            with open(file) as fh:
                data = json.load(fh)
            host: str = os.getenv("HPC_CONNECT_HOSTNAME") or os.uname().nodename
            for pattern, rspec in data.items():
                if fnmatch.fnmatch(host, pattern):
                    return rspec
        cfg: dict[str, Any] = self.config["config"]
        cpu_count: int | None = cfg.get("cpus_per_node")
        if cpu_count is None:
            cpu_count = cfg.get("cores_per_socket")
            if cpu_count is not None:
                cpu_count *= cfg.get("sockets_per_node") or 1
        cpu_count = cpu_count or psutil.cpu_count() or 1
        node_count: int = cfg.get("nnode") or 1

        local_resource = {"type": "cpu", "count": cpu_count}
        return [{"type": "node", "count": node_count, "resources": [local_resource]}]


class SubprocessAdapter(SubmissionAdapter):
    def __init__(self, config: dict[str, Any]):
        super().__init__(config=config)
        sh = shutil.which("sh")
        if sh is None:
            raise ValueError("sh not found on PATH")

    def prepare(self, spec: JobSpec) -> JobSpec:
        sh = shutil.which("sh")
        script_name = spec.resolved_script_name()
        script = spec.workspace / script_name
        script.parent.mkdir(exist_ok=True)
        with open(script, "w") as fh:
            fh.write(f"#!{sh}\n")
            for arg in spec.submit_args:
                fh.write(f"#BASH {arg}\n")
            for var, val in spec.env.items():
                if val is None:
                    fh.write(f"unset {var}\n")
                else:
                    fh.write(f'export {var}="{val}"\n')
            for command in spec.commands:
                fh.write(f"{command}\n")
        set_executable(script)
        return spec.with_updates(commands=[str(script)], script_name=script_name)

    def submit(self, spec: JobSpec, exclusive: bool = False) -> "Subprocess":
        s = self.prepare(spec)
        sh = shutil.which("sh")
        assert sh is not None
        return Subprocess([sh, s.commands[0]], output=spec.output, error=spec.error)


class Subprocess(HPCProcess):
    def __init__(
        self, args: list[str], output: str | None, error: str | None, emit_interval: float = 300.0
    ) -> None:
        stdout = streamify(output)
        if stdout is not None:
            weakref.finalize(stdout, stdout.close)
        stderr: TextIO | int | None
        if error is None:
            stderr = None
        elif error == output:
            stderr = subprocess.STDOUT
        else:
            stderr = streamify(error)
        if hasattr(stderr, "write"):
            weakref.finalize(stderr, stderr.close)  # type: ignore
        self.submitted = self.started = time.time()
        self.proc = subprocess.Popen(args, stdout=stdout, stderr=stderr)
        self.jobid = str(self.proc.pid)
        self.last_debug_emit: float = -1
        self.emit_interval: float = emit_interval

    @property
    def returncode(self) -> int | None:
        return self.proc.returncode

    @returncode.setter
    def returncode(self, arg: int) -> None:
        raise NotImplementedError

    def poll(self) -> int | None:
        rc = self.proc.poll()
        now = time.monotonic()
        if now - self.last_debug_emit >= self.emit_interval:
            logger.debug(f"Polling running job with pid {self.proc.pid}")
            self.last_debug_emit = now
        return rc

    def cancel(self) -> None:
        """Terminate the process tree, and kill what is still running after 5 seconds."""
        logger.warning(f"cancelling shell batch with pid {self.proc.pid}")
        try:
            parent = psutil.Process(self.proc.pid)
        except psutil.NoSuchProcess:
            return
        children = parent.children(recursive=True)
        children.append(parent)
        for p in children:
            try:
                p.terminate()
            except Exception:  # nosec B110
                pass
        _, alive = psutil.wait_procs(children, timeout=5.0)
        for p in alive:
            try:
                p.kill()
            except Exception:  # nosec B110
                pass


def streamify(arg: str | None) -> TextIO | None:
    if arg is None:
        return None
    if dirname := os.path.dirname(arg):
        os.makedirs(dirname, exist_ok=True)
    return open(arg, mode="w")


@hookimpl
def hpc_connect_backend() -> Type[LocalBackend]:
    return LocalBackend
