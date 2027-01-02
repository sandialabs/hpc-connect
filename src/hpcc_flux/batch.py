# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import io
import math
import shlex
import shutil
from pathlib import Path
from typing import Any

import hpc_connect
from hpc_connect.topology import HeterogeneousTopologyError
from hpc_connect.util import set_executable


class FluxBatchAdapter:
    """Writes the ``flux batch`` scripts that flux:sh and flux:py submit."""

    def __init__(self, backend: hpc_connect.Backend) -> None:
        self.backend = backend

    def write_script(self, spec: hpc_connect.JobSpec, exclusive: bool = False) -> Path:
        """Write the job script, with the job's options as ``#flux:`` directives."""
        duration = int(spec.time_limit + 60)
        sh = shutil.which("sh")
        script = spec.workspace / spec.resolved_script_name()
        script.parent.mkdir(exist_ok=True, parents=True)
        alloc = self.get_alloc_settings(spec.cpus, spec.gpus, spec.nodes)
        s = io.StringIO()
        s.write(f"#!{sh}\n")
        s.write(f"#flux: --nodes={alloc['num_nodes']}\n")
        s.write(f"#flux: --nslots={alloc['num_slots']}\n")
        s.write(f"#flux: --cores-per-slot={alloc['cores_per_slot']}\n")
        if exclusive:
            # Whole nodes, with all their GPUs.
            s.write("#flux: --exclusive\n")
        elif alloc["gpus_per_slot"] > 0:
            s.write(f"#flux: --gpus-per-slot={alloc['gpus_per_slot']}\n")
        s.write(f"#flux: --time-limit={duration}s\n")
        if spec.output:
            s.write(f"#flux: --output={shlex.quote(spec.output)}\n")
        if spec.error:
            s.write(f"#flux: --error={shlex.quote(spec.error)}\n")
        for jobid in spec.dependencies:
            s.write(f"#flux: --dependency=afterany:{jobid}\n")
        for arg in spec.submit_args:
            s.write(f"#flux: {arg}\n")
        s.write(spec.script_body())
        with open(script, "w") as fh:
            fh.write(s.getvalue())
        set_executable(script)
        return script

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
