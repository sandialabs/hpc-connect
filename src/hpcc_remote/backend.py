# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import logging
import shutil
from typing import Any

import hpc_connect
from hpc_connect.submit import SubmissionAdapter
from hpc_connect.util import set_executable

from .process import RemoteSubprocess

logger = logging.getLogger("hpc_connect.remote.backend")


class RemoteBackend(hpc_connect.Backend):
    type = "remote_subprocess"

    def __init__(self, **options: Any) -> None:
        ssh = shutil.which("ssh")
        if ssh is None:
            raise ValueError("ssh not found on PATH")
        super().__init__(**options)

    @property
    def resource_specs(self) -> list[dict]:
        raise NotImplementedError

    def submission_manager(self) -> hpc_connect.HPCSubmissionManager:
        return hpc_connect.HPCSubmissionManager(adapter=RemoteAdapter())

    def launch_adapter(self) -> hpc_connect.LaunchAdapter:
        raise NotImplementedError

    def launcher(self) -> hpc_connect.HPCLauncher:
        raise NotImplementedError


class RemoteAdapter(SubmissionAdapter):
    polling_interval = 0.5

    def prepare(self, spec: hpc_connect.JobSpec) -> hpc_connect.JobSpec:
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
        return spec.with_updates(commands=[script], script_name=script_name)

    def submit(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> hpc_connect.HPCProcess:
        s = self.prepare(spec)
        host = spec.extensions.get("remote_subprocess", {}).get("host")
        if host is None:
            raise ValueError("missing required kwarg 'host'")
        return RemoteSubprocess(host, s.commands[0], output=spec.output, error=spec.error)
