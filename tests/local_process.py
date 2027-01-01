# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import shlex
import sys
import time

from hpc_connect.local import Subprocess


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
    assert proc.poll() is not None
