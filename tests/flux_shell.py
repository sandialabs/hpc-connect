# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import shutil
from pathlib import Path

import pytest

import hpc_connect
import hpcc_flux.shell.backend as flux_shell

NODE_SPECS = [
    {
        "type": "node",
        "count": 2,
        "resources": [{"type": "cpu", "count": 8}, {"type": "gpu", "count": 4}],
    }
]


@pytest.fixture
def adapter(monkeypatch):
    which = shutil.which
    monkeypatch.setattr(
        flux_shell.shutil, "which", lambda cmd: "/usr/bin/flux" if cmd == "flux" else which(cmd)
    )
    monkeypatch.setattr(flux_shell.FluxBackend, "resource_specs", property(lambda self: NODE_SPECS))
    backend = flux_shell.FluxBackend()
    return flux_shell.FluxAdapter(backend=backend)


def _write_script(adapter, workspace: Path, exclusive: bool, **kwargs) -> str:
    kwargs.setdefault("nodes", 1)
    spec = hpc_connect.JobSpec(
        "j", ["ls"], workspace=workspace, time_limit=1.0, script_name="j.sh", **kwargs
    )
    adapter.prepare(spec, exclusive=exclusive)
    return (workspace / "j.sh").read_text()


def test_exclusive_requests_whole_nodes(adapter, tmp_path):
    text = _write_script(adapter, tmp_path, exclusive=True, cpus=2, gpus=1)
    assert "#flux: --exclusive\n" in text
    assert "--gpus-per-slot" not in text


def test_non_exclusive_requests_the_jobs_gpus(adapter, tmp_path):
    text = _write_script(adapter, tmp_path, exclusive=False, cpus=4, gpus=2)
    assert "--exclusive" not in text
    assert "#flux: --cores-per-slot=4\n" in text
    assert "#flux: --gpus-per-slot=2\n" in text


def test_non_exclusive_cpu_job_requests_no_gpus(adapter, tmp_path):
    text = _write_script(adapter, tmp_path, exclusive=False, cpus=4, gpus=0)
    assert "--gpus-per-slot" not in text


def test_error_file_is_the_specs_error(adapter, tmp_path):
    text = _write_script(
        adapter, tmp_path, exclusive=False, cpus=1, output="out.txt", error="err.txt"
    )
    assert "#flux: --output=out.txt\n" in text
    assert "#flux: --error=err.txt\n" in text


def test_percent_signs_are_kept(adapter, tmp_path):
    spec = hpc_connect.JobSpec("j", ["date +%Y-%s"], workspace=tmp_path)
    text = Path(adapter.prepare(spec).commands[0]).read_text()
    assert "date +%Y-%s\n" in text
    assert "#flux: --nodes=1\n" in text


def test_dependencies(adapter, tmp_path):
    text = _write_script(adapter, tmp_path, exclusive=False, dependencies=["f1", "f2"])
    assert "#flux: --dependency=afterany:f1\n#flux: --dependency=afterany:f2\n" in text
