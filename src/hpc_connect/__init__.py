# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import logging
import os
from importlib.metadata import entry_points
from typing import Any

from . import config
from .backend import Backend
from .futures import Future
from .jobspec import JobSpec
from .launch import HPCLauncher
from .launch import LaunchAdapter
from .process import HPCProcess
from .submit import HPCSubmissionManager
from .submit import SubmissionFailedError

__all__ = [
    "Backend",
    "Future",
    "get_backend",
    "HPCLauncher",
    "LaunchAdapter",
    "HPCProcess",
    "HPCSubmissionManager",
    "JobSpec",
    "SubmissionFailedError",
]

BACKEND_GROUP = "hpc_connect.backends"

if os.getenv("HPC_CONNECT_DEBUG", "no").lower() in ("yes", "true", "1", "on"):
    logging.getLogger("hpc_connect").setLevel(logging.DEBUG)
elif levelname := os.getenv("HPC_CONNECT_LOG_LEVEL"):
    loglevelmap: dict[str, int] = {
        "CRITICAL": logging.CRITICAL,
        "FATAL": logging.FATAL,
        "ERROR": logging.ERROR,
        "WARN": logging.WARNING,
        "WARNING": logging.WARNING,
        "INFO": logging.INFO,
        "DEBUG": logging.DEBUG,
        "NOTSET": logging.NOTSET,
    }
    levelno = loglevelmap.get(levelname, logging.NOTSET)
    logging.getLogger("hpc_connect").setLevel(levelno)
else:
    logging.getLogger("hpc_connect").setLevel(logging.NOTSET)


def get_backend(name: str | None = None, **options: Any) -> Backend:
    """Return the backend *name*, or the one ``$HPC_CONNECT_BACKEND`` names.

    Args:
        name: A backend type or one of its aliases.
        options: Passed to the backend, which ignores those it does not use.

    Raises:
        ValueError: No backend is named, or the name is not registered.
    """
    name = name or os.getenv("HPC_CONNECT_BACKEND")
    if not name:
        raise ValueError("no backend given: name one or set HPC_CONNECT_BACKEND")
    return find_backend(name)(**options)


def find_backend(name: str) -> type[Backend]:
    """Return the first registered backend class whose ``matches`` accepts ``name``."""
    for ep in entry_points(group=BACKEND_GROUP):
        backend_t = ep.load()
        if backend_t.matches(name):
            return backend_t
    raise ValueError(f"{name}: backend not registered with hpc_connect")


def backends() -> list[str]:
    """Return the types of the registered backends, sorted."""
    return sorted(entry_points(group=BACKEND_GROUP).names)
