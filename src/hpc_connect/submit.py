# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT
from typing import Protocol

from .futures import Future
from .futures import FutureProtocol
from .jobspec import JobSpec
from .process import HPCProcess


class SubmissionFailedError(Exception):
    pass


class Adapter(Protocol):
    polling_interval: float

    def submit(self, spec: JobSpec, exclusive: bool = False) -> HPCProcess: ...


class SubmissionManagerProtocol(Protocol):
    def submit(self, spec: JobSpec, exclusive: bool = False) -> FutureProtocol: ...
    def popen(self, spec: JobSpec, exclusive: bool = False) -> HPCProcess: ...


class SubmissionAdapter:
    #: Seconds between checks of a submitted job.
    polling_interval: float = 1.0

    def submit(self, spec: JobSpec, exclusive: bool = False) -> HPCProcess:
        raise NotImplementedError


class HPCSubmissionManager:
    def __init__(self, *, adapter: Adapter) -> None:
        self.adapter = adapter

    def submit(self, spec: JobSpec, exclusive: bool = False) -> Future:
        proc = self.adapter.submit(spec, exclusive=exclusive)
        return Future(proc, polling_interval=self.adapter.polling_interval)

    def popen(self, spec: JobSpec, exclusive: bool = False) -> HPCProcess:
        return self.adapter.submit(spec, exclusive=exclusive)
