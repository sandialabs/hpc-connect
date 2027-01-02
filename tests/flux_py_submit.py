# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import types

import pytest

import hpc_connect

flux_py = pytest.importorskip("hpcc_flux.py.backend")


@pytest.fixture
def parse(tmp_path):
    backend = types.SimpleNamespace(nodes_required=lambda **kwds: 1)
    adapter = flux_py.FluxAdapter(backend=backend)

    def parse(*submit_args, **kwds):
        spec = hpc_connect.JobSpec(
            "j", ["ls"], cpus=1, workspace=tmp_path, submit_args=list(submit_args), **kwds
        )
        cmd, args = flux_py.parse_script(adapter.write_script(spec), spec.name)
        return cmd.jobspec_create(args)

    return parse


def test_job_settings(parse):
    jobspec = parse(time_limit=60.0, output="my out.txt", dependencies=["f1"])
    system = jobspec.attributes["system"]
    assert system["job"]["name"] == "j"
    assert system["dependencies"] == [{"scheme": "afterany", "value": "f1"}]
    assert jobspec.duration == 120.0
    assert jobspec.stdout == "my out.txt"


def test_submit_args(parse):
    jobspec = parse("--setattr=foo=1", "--env=BAR=baz", "-t 5m", "--output=b.txt", output="a.txt")
    assert jobspec.attributes["system"]["foo"] == 1
    assert jobspec.environment["BAR"] == "baz"
    assert jobspec.duration == 300.0
    assert jobspec.stdout == "b.txt"


@pytest.mark.parametrize("arg", ["--no-such-option", "--dry-run"])
def test_unusable_submit_args_are_errors(parse, arg):
    with pytest.raises(hpc_connect.SubmissionFailedError):
        parse(arg)
