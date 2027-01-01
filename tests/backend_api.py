# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import pytest

import hpc_connect


def test_backends_returns_backend_type_strings():
    names = hpc_connect.backends()
    assert isinstance(names, list)
    assert "local" in names
    assert "slurm" in names
    assert all(isinstance(name, str) for name in names)


@pytest.mark.parametrize("name", hpc_connect.backends())
def test_backend_name_is_its_type(name):
    assert hpc_connect.find_backend(name).type == name


@pytest.mark.parametrize(
    "alias,name",
    [
        ("shell", "local"),
        ("flux.py", "flux"),
        ("flux:py", "flux"),
        ("flux:sh", "flux.sh"),
        ("flux-shell", "flux.sh"),
    ],
)
def test_backend_alias(alias, name):
    assert hpc_connect.find_backend(alias) is hpc_connect.find_backend(name)


def test_unknown_backend():
    with pytest.raises(ValueError, match="nope: backend not registered"):
        hpc_connect.get_backend("nope")


def test_get_backend_uses_the_environment(monkeypatch):
    monkeypatch.setenv("HPC_CONNECT_BACKEND", "shell")
    assert hpc_connect.get_backend().type == "local"


@pytest.mark.parametrize("value", [None, ""])
def test_get_backend_needs_a_name(monkeypatch, value):
    if value is not None:
        monkeypatch.setenv("HPC_CONNECT_BACKEND", value)
    with pytest.raises(ValueError, match="set HPC_CONNECT_BACKEND"):
        hpc_connect.get_backend()


@pytest.mark.parametrize("name", ["local", "shell"])
def test_get_backend_options(name):
    backend = hpc_connect.get_backend(name, cpus_per_node=7, nnode=2, allow_hyperthreading=True)
    assert backend.count_per_node("cpu") == 7
    assert backend.node_count == 2


def test_config_export_does_nothing():
    assert hpc_connect.config.export() is None
