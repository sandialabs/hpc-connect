import abc
import subprocess
import time
from typing import Any
from typing import Callable

import psutil


class HPCProcess(abc.ABC):
    _jobid: str = "unset"
    _submitted: float = -1.0
    _started: float = -1.0
    completion_info: dict[str, Any] | None = None

    def __init__(self, args: list[str], output: str | None, error: str | None) -> None: ...

    @property
    def submitted(self) -> float:
        return self._submitted

    @submitted.setter
    def submitted(self, arg: float) -> None:
        self._submitted = arg

    @property
    def started(self) -> float:
        return self._started

    @started.setter
    def started(self, arg: float) -> None:
        self._started = arg

    @property
    def jobid(self) -> str:
        return self._jobid

    @jobid.setter
    def jobid(self, arg: str) -> None:
        self._jobid = arg

    @property
    @abc.abstractmethod
    def returncode(self) -> int | None: ...

    @returncode.setter
    @abc.abstractmethod
    def returncode(self, arg: int) -> None: ...

    @abc.abstractmethod
    def poll(self) -> int | None: ...

    @abc.abstractmethod
    def cancel(self) -> None: ...

    def capture_completion_info(self) -> None:
        pass


def terminate_tree(proc: subprocess.Popen) -> None:
    """Terminate *proc* and its descendants, and kill any still running after 5 seconds."""
    deadline = time.monotonic() + 5.0
    try:
        children = psutil.Process(proc.pid).children(recursive=True)
    except psutil.NoSuchProcess:
        return
    for p in (*children, proc):
        _signal(p.terminate)
    _, alive = psutil.wait_procs(children, timeout=5.0)
    for child in alive:
        _signal(child.kill)
    # Wait with Popen: if psutil reaped the process, Popen would report a return code of 0.
    try:
        proc.wait(timeout=max(0.0, deadline - time.monotonic()))
    except subprocess.TimeoutExpired:
        proc.kill()


def _signal(send: Callable[[], None]) -> None:
    try:
        send()
    except (psutil.Error, OSError):
        pass
