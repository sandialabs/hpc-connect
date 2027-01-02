# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

"""The scripts that the backends write for a job."""

import subprocess

import pytest

import hpc_connect
from hpc_connect import JobSpec

UNIFORM = [{"type": "node", "count": 4, "resources": [{"type": "cpu", "count": 8}]}]
MIXED = [
    {"type": "node", "count": 2, "resources": [{"type": "cpu", "count": 8}]},
    {
        "type": "node",
        "count": 2,
        "resources": [{"type": "cpu", "count": 16}, {"type": "gpu", "count": 4}],
    },
]


@pytest.fixture(params=["slurm", "pbs"])
def backend(request):
    backend = hpc_connect.get_backend(request.param)
    backend._resource_specs = UNIFORM
    return backend


def script(backend, spec: JobSpec, exclusive: bool = False) -> str:
    adapter = backend.submission_manager().adapter
    with open(adapter.prepare(spec, exclusive=exclusive).commands[0]) as fh:
        return fh.read()


def test_script_body_keeps_values_as_they_are(tmp_path):
    value = """a "b" 'c' $HOME `echo d` \\ 50% %s\ne"""
    spec = JobSpec("j", ['printf "%s" "$VALUE"'], env={"VALUE": value, "N": 5, "HOME": None})
    cp = subprocess.run(["sh", "-c", spec.script_body()], capture_output=True, text=True)
    assert cp.stdout == value
    assert "unset HOME\n" in spec.script_body()


def test_percent_signs_are_kept(backend, tmp_path):
    spec = JobSpec("j", ["date +%Y-%s"], nodes=1, output="%j.out", workspace=tmp_path)
    text = script(backend, spec)
    assert "date +%Y-%s\n" in text
    assert "%j.out\n" in text


@pytest.mark.parametrize("cpus,nodes", [(None, 1), (8, 1), (9, 2)])
def test_nodes_default_to_those_the_cpus_need(backend, tmp_path, cpus, nodes):
    text = script(backend, JobSpec("j", ["true"], cpus=cpus, workspace=tmp_path))
    assert f"nodes={nodes}" in text


def test_a_sized_job_can_be_submitted_to_mixed_nodes(backend, tmp_path):
    backend._resource_specs = MIXED
    spec = JobSpec("j", ["true"], nodes=2, cpus=4, gpus=2, workspace=tmp_path)
    text = script(backend, spec)
    assert "nodes=2" in text
    assert "gpus=" in text


def test_an_exclusive_slurm_job_can_be_submitted_to_mixed_nodes(tmp_path):
    backend = hpc_connect.get_backend("slurm")
    backend._resource_specs = MIXED
    text = script(backend, JobSpec("j", ["true"], nodes=2, workspace=tmp_path), exclusive=True)
    assert "--exclusive" in text
