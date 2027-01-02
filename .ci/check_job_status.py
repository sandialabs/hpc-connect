#!/usr/bin/env python3
"""Check job scripts, exit statuses, dependencies and cancel() on a real scheduler."""

import sys
import tempfile
import time
from pathlib import Path

import hpc_connect


def submit(
    manager, workspace: Path, *commands: str, env=None, dependencies=(), submit_args=()
) -> hpc_connect.Future:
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
        dependencies=list(dependencies),
        submit_args=list(submit_args),
    )
    return manager.submit(spec)


def wait_for(path: Path, timeout: float = 120.0) -> None:
    deadline = time.monotonic() + timeout
    while not path.exists():
        if time.monotonic() > deadline:
            raise TimeoutError(f"{path} did not appear")
        time.sleep(0.5)


backend = hpc_connect.get_backend(sys.argv[1])
manager = backend.submission_manager()
root = Path(tempfile.mkdtemp(dir=Path.cwd()))

for code in (0, 3):
    returncode = submit(manager, root / f"exit{code}", f"exit {code}").result(timeout=300)
    assert returncode == code, f"exit {code} was reported as {returncode}"

events: list[str] = []
future = submit(manager, root / "events", "sleep 2")
future.add_jobstart_callback(lambda f: events.append("start"))
future.add_done_callback(lambda f: events.append("done"))
future.result(timeout=300)
time.sleep(1)
assert events == ["start", "done"], f"callbacks: {events}"

value = """a "b" 'c' $HOME `echo d` 50% %s"""
seen = root / "seen"
future = submit(manager, root / "env", f'printf "%s" "$VALUE" > {seen}', env={"VALUE": value})
assert future.result(timeout=300) == 0
assert seen.read_text() == value, f"the job got {seen.read_text()!r}"

if backend.supports_dependencies():
    first = submit(manager, root / "first", "sleep 10", f"touch {root / 'first-done'}")
    second = submit(
        manager, root / "second", f"test -e {root / 'first-done'}", dependencies=[first.jobid]
    )
    assert second.result(timeout=300) == 0, "the job did not wait for its dependency"
    third = submit(manager, root / "third", "true", dependencies=[first.jobid])
    assert third.result(timeout=300) == 0, "a job could not depend on a finished job"

if backend.type.startswith("flux"):
    future = submit(manager, root / "args", 'test "$COLOR" = red', submit_args=["--env=COLOR=red"])
    assert future.result(timeout=300) == 0, "--env in submit_args had no effect"

if backend.type == "slurm":
    show = [sys.executable, "-c", "import sys; print(sys.argv[1:])"]
    args = ["-n", "1", *show, "a  b", r"\d", '"x"', ":", "-n", "1", *show, "%t"]
    cp = backend.launch(args, capture_output=True, text=True, timeout=120)
    expected = [str(["a  b", r"\d", '"x"']), str(["1"])]
    assert sorted(cp.stdout.splitlines()) == sorted(expected), f"{cp.stdout}\n{cp.stderr}"

started, survived = root / "started", root / "survived"
future = submit(manager, root / "cancelled", f"touch {started}", "sleep 20", f"touch {survived}")
wait_for(started)
assert future.cancel()
assert future.result(timeout=60) != 0, "a cancelled job was reported as a success"
time.sleep(25)
assert not survived.exists(), "the job ran on after cancel()"

print(f"{sys.argv[1]}: job scripts, status, dependencies and cancel are correct")
