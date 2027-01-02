# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

"""Tests for hpcc_pbs.process — PBSProcess.poll, cancel, and submit."""

import json
import os
import subprocess

import pytest

import hpc_connect
from hpcc_pbs.process import PBSProcess

# ---------------------------------------------------------------------------
# PBSProcess.submit (via mock qsub that outputs "123abc")
# ---------------------------------------------------------------------------


def test_pbs_process_submit(tmp_path):
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/bash\n#PBS -N testjob\necho hi\n")
    os.chmod(script, 0o755)

    proc = PBSProcess(str(script))
    assert proc.jobid == "123abc"
    meta = tmp_path / "qsub.meta.json"
    assert meta.exists()
    data = json.loads(meta.read_text())
    assert "meta" in data


def test_pbs_process_submit_bad_output_raises(tmp_path, monkeypatch):
    """If qsub output is not a single token, raise SubmissionFailedError."""
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/bash\necho hi\n")

    def mock_popen(args, **kwargs):
        class FakePopen:
            def communicate(self):
                return b"Error: queue full\nPlease try again", None

        return FakePopen()

    monkeypatch.setattr(subprocess, "Popen", mock_popen)
    with pytest.raises(hpc_connect.SubmissionFailedError):
        PBSProcess(str(script))


# ---------------------------------------------------------------------------
# PBSProcess.poll (monkeypatched qstat output)
# ---------------------------------------------------------------------------


def _make_proc(tmp_path, monkeypatch):
    """Create a PBSProcess without actually calling qsub."""
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/bash\necho hi\n")
    os.chmod(script, 0o755)
    return PBSProcess(str(script))


def test_pbs_process_poll_running(tmp_path, monkeypatch):
    """qstat output contains our jobid → job still running → None returned."""
    proc = _make_proc(tmp_path, monkeypatch)
    jobid = proc.jobid  # "123abc" from mock qsub

    qstat_output = (
        "Job id            Name             User              Time Use S Queue\n"
        "----------------  ---------------- ----------------  -------- - -----\n"
        f"{jobid}           testjob          user                     0 R serial\n"
    )

    def mock_check_output(args, **kwargs):
        return qstat_output

    monkeypatch.setattr(subprocess, "check_output", mock_check_output)
    result = proc.poll()
    assert result is None


def test_pbs_process_queued_job_has_not_started(tmp_path, monkeypatch):
    proc = _make_proc(tmp_path, monkeypatch)
    for state, started in (("Q", False), ("R", True)):
        line = f"{proc.jobid}  testjob  user  0 {state} serial\n"
        monkeypatch.setattr(subprocess, "check_output", lambda args, **kwargs: line)
        assert proc.poll() is None
        assert (proc.started > 0) is started


@pytest.mark.parametrize(
    "stdout,returncode",
    [
        ("Job Id: 123abc\n    job_state = F\n    Exit_status = 0\n", 0),
        ("Job Id: 123abc\n    job_state = F\n    Exit_status = 3\n", 3),
        ("Job Id: 123abc\n    job_state = F\n    Exit_status = -1\n", -1),
        ("", 1),
    ],
)
def test_pbs_process_exit_status_of_a_finished_job(tmp_path, monkeypatch, stdout, returncode):
    proc = _make_proc(tmp_path, monkeypatch)
    calls = []

    def run(args, **kwargs):
        calls.append(args[1:])
        return subprocess.CompletedProcess(args, 0, stdout=stdout, stderr="")

    monkeypatch.setattr(subprocess, "check_output", lambda args, **kwargs: "")
    monkeypatch.setattr(subprocess, "run", run)
    assert proc.poll() == returncode
    assert calls == [["-x", "-f", "123abc"]]


def test_pbs_process_poll_truncated_jobid(tmp_path, monkeypatch):
    """qstat may truncate long jobids with a trailing '*'."""
    proc = _make_proc(tmp_path, monkeypatch)
    # Mock a truncated match: jobid is "123abc", qstat shows "123a*"
    qstat_output = (
        "Job id            Name             User              Time Use S Queue\n"
        "----------------  ---------------- ----------------  -------- - -----\n"
        "123a*             testjob          user                     0 R serial\n"
    )

    def mock_check_output(args, **kwargs):
        return qstat_output

    monkeypatch.setattr(subprocess, "check_output", mock_check_output)
    result = proc.poll()
    assert result is None  # still running via truncated match


# ---------------------------------------------------------------------------
# PBSProcess.cancel
# ---------------------------------------------------------------------------


def test_pbs_process_cancel(tmp_path, monkeypatch):
    proc = _make_proc(tmp_path, monkeypatch)
    calls = []

    def run(args, **kwargs):
        calls.append([os.path.basename(args[0]), *args[1:]])
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", run)
    proc.cancel()
    assert calls == [["qdel", "123abc"]]
    assert proc.returncode == 1
