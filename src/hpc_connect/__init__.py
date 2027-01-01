# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import logging
import os
from importlib.metadata import entry_points

from .backend import Backend
from .config import Config
from .config import get_config
from .futures import Future
from .jobspec import JobSpec
from .launch import HPCLauncher
from .launch import LaunchAdapter
from .process import HPCProcess
from .submit import HPCSubmissionManager
from .submit import SubmissionFailedError

__all__ = [
    "Backend",
    "Config",
    "get_config",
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


def get_backend(arg: str | None = None, **options: object) -> Backend:
    import copy

    from .config import get_config
    from .schemas import backend_schema
    from .util import collections

    config = get_config()
    name: str
    if arg is not None:
        name = arg
    elif default_backend := config.get("backend"):
        name = default_backend
    elif len(config["backends"]) == 1:
        b = config["backends"][0]
        name = b.get("name", b["type"])
    else:
        raise TypeError("missing required argument: 'arg'")

    matched_entry: dict[str, object] | None = None
    type_match: str | None = None
    for entry in config["backends"]:
        selector = entry.get("name") or entry["type"]
        if selector == name:
            matched_entry = entry
            type = entry["type"]
            break
        elif entry["type"] == name:
            type_match = entry["type"]
    else:
        type = type_match or name

    backend_t = find_backend(type)

    # Make the config for the backend
    defaults = copy.deepcopy(backend_t.default_config())
    backend_config = backend_schema.validate(defaults)

    if matched_entry is not None:
        collections.merge(backend_config, matched_entry)
        backend_config = backend_schema.validate(backend_config)

    # Runtime options go into the backend's config bucket; each backend reads
    # the keys it understands and ignores the rest.
    if options:
        backend_config.setdefault("config", {}).update(options)
        backend_config = backend_schema.validate(backend_config)

    return backend_t(cfg=backend_config)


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
