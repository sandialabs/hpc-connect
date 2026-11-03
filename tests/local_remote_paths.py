# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

from pathlib import Path

from hpc_connect import JobSpec
from hpc_connect.jobspec import sanitize_script_name
from hpc_connect.local import SubprocessAdapter
from hpcc_remote.backend import RemoteAdapter


def test_local_prepare_sanitizes_script_name(tmp_path):
    spec = JobSpec("job/name", ["ls"], script_name="../submit job?.sh", workspace=tmp_path)
    prepared = SubprocessAdapter(config={}).prepare(spec)
    sanitized = sanitize_script_name("../submit job?.sh")

    assert prepared.script_name == sanitized
    assert prepared.commands == [str(tmp_path / sanitized)]
    assert (tmp_path / sanitized).exists()


def test_remote_prepare_sanitizes_script_name(tmp_path):
    spec = JobSpec("job/name", ["ls"], script_name="../submit job?.sh", workspace=tmp_path)
    prepared = RemoteAdapter(config={}).prepare(spec)
    sanitized = sanitize_script_name("../submit job?.sh")

    assert prepared.script_name == sanitized
    assert prepared.commands == [tmp_path / sanitized]
    assert (tmp_path / sanitized).exists()


def test_default_script_name_is_sanitized_from_job_name(tmp_path):
    spec = JobSpec("job/name:alpha", ["ls"], workspace=tmp_path)

    assert spec.resolved_script_name() == "job-name-alpha.sh"
