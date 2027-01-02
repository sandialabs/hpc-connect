# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import os
from pathlib import Path

import hpcc_pbs.backend
from hpc_connect import JobSpec
from hpc_connect.jobspec import sanitize_script_name


def test_basic(tmpdir):
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    cwd = Path.cwd()
    try:
        os.chdir(workspace)
        backend = hpcc_pbs.backend.PBSBackend()
        cpus_per_node = backend.count_per_node("cpu")
        job = JobSpec(
            "my-job",
            ["ls"],
            cpus=1,
            nodes=1,
            output="my-out.txt",
            error="my-err.txt",
            workspace=Path.cwd(),
            time_limit=1.0,
            env={"MY_VAR": "SPAM"},
        )
        backend.submission_manager().adapter.submit(job, exclusive=True)
        text = (workspace / "my-job.sh").read_text()
        assert "bin/sh" in text
        assert "#PBS -V" in text
        assert "#PBS -N my-job" in text
        assert f"#PBS -l nodes=1:ppn={cpus_per_node}" in text
        assert "#PBS -l walltime=00:00:01" in text
        assert "#PBS -o my-out.txt" in text
        assert "#PBS -e my-err.txt" in text
        assert "export MY_VAR=SPAM" in text
        assert "ls" in text
    finally:
        os.chdir(cwd)


def _write_spec(workspace, exclusive=False, **kwargs):
    kwargs.setdefault("nodes", 1)
    kwargs.setdefault("workspace", workspace)
    kwargs.setdefault("time_limit", 1.0)
    name = kwargs.pop("name", "j")
    script_name = kwargs.pop("script_name", f"{name}.sh")
    backend = hpcc_pbs.backend.PBSBackend()
    backend.submission_manager().adapter.submit(
        JobSpec(name, ["ls"], script_name=script_name, **kwargs), exclusive=exclusive
    )
    return (workspace / sanitize_script_name(script_name)).read_text()


def test_script_name_override(tmpdir):
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    cwd = Path.cwd()
    try:
        os.chdir(workspace)
        text = _write_spec(workspace, name="scheduler-job", script_name="submit.sh")
        assert (workspace / "submit.sh").exists()
        assert not (workspace / "scheduler-job.sh").exists()
        assert "#PBS -N scheduler-job" in text
    finally:
        os.chdir(cwd)


def test_script_name_is_sanitized(tmpdir):
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    cwd = Path.cwd()
    try:
        os.chdir(workspace)
        text = _write_spec(workspace, name="scheduler/job", script_name="../submit job?.sh")
        sanitized = sanitize_script_name("../submit job?.sh")
        assert (workspace / sanitized).exists()
        assert not (workspace / "../submit job?.sh").exists()
        assert "#PBS -N scheduler/job" in text
    finally:
        os.chdir(cwd)


def _patch_gpu_count(monkeypatch, gpus_per_node, cpus_per_node=8):
    resources = [{"type": "cpu", "count": cpus_per_node}, {"type": "gpu", "count": gpus_per_node}]
    nodes = [{"type": "node", "count": 2, "resources": resources}]
    monkeypatch.setattr(hpcc_pbs.backend.PBSBackend, "resource_specs", nodes)


def test_gpu_node_requests_gpus_on_resource_line(tmpdir, monkeypatch):
    """A GPU node adds :gpus=N to the -l nodes resource line (whole-node)."""
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    cwd = Path.cwd()
    try:
        os.chdir(workspace)
        _patch_gpu_count(monkeypatch, 4, cpus_per_node=8)
        text = _write_spec(workspace, name="gpu-job", cpus=8, gpus=4)
        print(text)
        assert "#PBS -l nodes=1:ppn=8:gpus=4" in text
    finally:
        os.chdir(cwd)


def test_gpus_none_on_gpu_node_reserves_whole_node(tmpdir, monkeypatch):
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    cwd = Path.cwd()
    try:
        os.chdir(workspace)
        _patch_gpu_count(monkeypatch, 2, cpus_per_node=8)
        text = _write_spec(workspace)  # gpus left as None
        assert "#PBS -l nodes=1:ppn=8:gpus=2" in text
    finally:
        os.chdir(cwd)


def test_cpu_only_node_omits_gpus(tmpdir):
    """The mock pbsnodes has no GPUs, so :gpus= is not added."""
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    cwd = Path.cwd()
    try:
        os.chdir(workspace)
        backend = hpcc_pbs.backend.PBSBackend()
        cpus_per_node = backend.count_per_node("cpu")
        text = _write_spec(workspace, exclusive=True, cpus=1)
        assert f"#PBS -l nodes=1:ppn={cpus_per_node}\n" in text
        assert ":gpus=" not in text
    finally:
        os.chdir(cwd)


def test_exclusive_requests_all_of_the_nodes_gpus(tmpdir, monkeypatch):
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    cwd = Path.cwd()
    try:
        os.chdir(workspace)
        _patch_gpu_count(monkeypatch, 4, cpus_per_node=8)
        text = _write_spec(workspace, exclusive=True, cpus=2, gpus=1)
        assert "#PBS -l nodes=1:ppn=8:gpus=4\n" in text
    finally:
        os.chdir(cwd)


def test_non_exclusive_spreads_the_jobs_cpus_and_gpus_over_its_nodes(tmpdir, monkeypatch):
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    cwd = Path.cwd()
    try:
        os.chdir(workspace)
        _patch_gpu_count(monkeypatch, 4, cpus_per_node=8)
        text = _write_spec(workspace, nodes=2, cpus=6, gpus=2)
        assert "#PBS -l nodes=2:ppn=3:gpus=1\n" in text
    finally:
        os.chdir(cwd)


def test_explicit_zero_gpus_omits_gpus(tmpdir, monkeypatch):
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    cwd = Path.cwd()
    try:
        os.chdir(workspace)
        _patch_gpu_count(monkeypatch, 4, cpus_per_node=8)
        text = _write_spec(workspace, cpus=8, gpus=0)
        assert ":gpus=" not in text
    finally:
        os.chdir(cwd)
