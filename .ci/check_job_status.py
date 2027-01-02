#!/usr/bin/env python3
"""Check job scripts, exit statuses and cancel() on a real scheduler."""

import sys
import tempfile
import time
from pathlib import Path

import hpc_connect


def submit(manager, workspace: Path, *commands: str, env=None) -> hpc_connect.Future:
    workspace.mkdir()
    spec = hpc_connect.JobSpec(
        name=workspace.name,
        commands=list(commands),
        cpus=1,
        gpus=0,
        time_limit=120.0,
        output=str(workspace / "out.txt"),
        error=str(workspace / "out.txt"),
        workspace=workspace,
        env=env or {},
    )
    return manager.submit(spec)


def wait_for(path: Path, timeout: float = 120.0) -> None:
    deadline = time.monotonic() + timeout
    while not path.exists():
        if time.monotonic() > deadline:
            raise TimeoutError(f"{path} did not appear")
        time.sleep(0.5)


manager = hpc_connect.get_backend(sys.argv[1]).submission_manager()
root = Path(tempfile.mkdtemp(dir=Path.cwd()))

for code in (0, 3):
    returncode = submit(manager, root / f"exit{code}", f"exit {code}").result(timeout=300)
    assert returncode == code, f"exit {code} was reported as {returncode}"

value = """a "b" 'c' $HOME `echo d` 50% %s"""
seen = root / "seen"
future = submit(manager, root / "env", f'printf "%s" "$VALUE" > {seen}', env={"VALUE": value})
assert future.result(timeout=300) == 0
assert seen.read_text() == value, f"the job got {seen.read_text()!r}"

started, survived = root / "started", root / "survived"
future = submit(manager, root / "cancelled", f"touch {started}", "sleep 20", f"touch {survived}")
wait_for(started)
assert future.cancel()
assert future.result(timeout=60) != 0, "a cancelled job was reported as a success"
time.sleep(25)
assert not survived.exists(), "the job ran on after cancel()"

print(f"{sys.argv[1]}: job scripts, status and cancel are correct")
