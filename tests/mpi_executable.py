# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

"""Which MPI launcher the mpiexec adapter runs: the first on PATH."""

import os

import pytest

from hpc_connect.mpi import MPIExecAdapter


def make(dir, name):
    dir.mkdir(exist_ok=True)
    path = dir / name
    path.write_text("#!/bin/sh\n")
    path.chmod(0o755)
    return str(path)


def executable() -> str:
    return MPIExecAdapter.executable(None)  # type: ignore[arg-type]


def test_an_earlier_mpiexec_beats_a_later_mpirun(tmp_path, monkeypatch):
    mpiexec = make(tmp_path / "a", "mpiexec")
    make(tmp_path / "b", "mpirun")
    monkeypatch.setenv("PATH", os.pathsep.join([str(tmp_path / "a"), str(tmp_path / "b")]))
    assert executable() == mpiexec


def test_an_earlier_mpirun_beats_a_later_mpiexec(tmp_path, monkeypatch):
    mpirun = make(tmp_path / "a", "mpirun")
    make(tmp_path / "b", "mpiexec")
    monkeypatch.setenv("PATH", os.pathsep.join([str(tmp_path / "a"), str(tmp_path / "b")]))
    assert executable() == mpirun


def test_mpirun_is_preferred_within_one_directory(tmp_path, monkeypatch):
    make(tmp_path / "a", "mpiexec")
    mpirun = make(tmp_path / "a", "mpirun")
    monkeypatch.setenv("PATH", str(tmp_path / "a"))
    assert executable() == mpirun


def test_no_launcher_on_path_is_an_error(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(ValueError, match="not found on PATH"):
        executable()
