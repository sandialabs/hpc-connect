# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import os
import shlex
import sys
import time

from hpc_connect import Future
from hpc_connect import JobSpec
from hpc_connect.local import Subprocess
from hpc_connect.local import SubprocessAdapter
from hpcc_remote.process import RemoteSubprocess


def test_cancel_kills_a_process_that_ignores_sigterm(tmp_path):
    ready = tmp_path / "ready"
    code = (
        "import pathlib, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        f"pathlib.Path({str(ready)!r}).touch(); time.sleep(60)"
    )
    script = tmp_path / "submit.sh"
    script.write_text(f"{shlex.join([sys.executable, '-c', code])}\n:\n")
    proc = Subprocess(["sh", str(script)], output=None, error=None)
    while not ready.exists():
        time.sleep(0.05)
    start = time.monotonic()
    proc.cancel()
    assert time.monotonic() - start < 30
    assert proc.proc.wait(timeout=5) != 0


def test_remote_cancel_kills_a_process_that_ignores_sigterm(tmp_path, monkeypatch):
    ready = tmp_path / "ready"
    ssh = tmp_path / "ssh"
    ssh.write_text(f"#!/bin/sh\ntrap '' TERM\ntouch {ready}\nwhile :; do sleep 1; done\n")
    ssh.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path), prepend=os.pathsep)
    proc = RemoteSubprocess("host", "script")
    while not ready.exists():
        time.sleep(0.05)
    start = time.monotonic()
    proc.cancel()
    assert time.monotonic() - start < 30
    assert proc.proc.wait(timeout=5) != 0


def test_a_cancelled_job_is_not_a_success(tmp_path):
    proc = Subprocess(["sleep", "60"], output=None, error=None)
    proc.cancel()
    assert proc.poll() not in (None, 0)


def test_a_cancelled_job_that_exits_with_0_is_not_a_success(tmp_path):
    ready = tmp_path / "ready"
    commands = ["trap 'exit 0' TERM", f"touch {ready}", "while :; do sleep 0.1; done"]
    spec = JobSpec("trap", commands, workspace=tmp_path)
    future = Future(SubprocessAdapter().submit(spec), polling_interval=0.05)
    while not ready.exists():
        time.sleep(0.05)
    future.cancel()
    assert future.proc.proc.wait(timeout=10) == 0
    assert future.result() == 1
