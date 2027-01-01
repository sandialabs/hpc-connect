# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import os
from pathlib import Path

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


def test_get_backend_type_match_uses_configured_overrides(tmpdir, clear_config_cache):
    workspace = Path(tmpdir.strpath)
    cfg = workspace / "hpc_connect.yaml"
    cfg.write_text(
        """\
hpc_connect:
  backends:
    - name: named-local
      type: local
      launch:
        default_options: [--named]
      config:
        nnode: 1
        cpus_per_node: 2
    - type: local
      config:
        nnode: 3
        cpus_per_node: 10
""",
        encoding="utf-8",
    )

    old = os.environ.get("HPC_CONNECT_GLOBAL_CONFIG")
    try:
        os.environ["HPC_CONNECT_GLOBAL_CONFIG"] = str(cfg)
        clear_config_cache()
        backend = hpc_connect.get_backend("local")
    finally:
        clear_config_cache()
        if old is None:
            os.environ.pop("HPC_CONNECT_GLOBAL_CONFIG", None)
        else:
            os.environ["HPC_CONNECT_GLOBAL_CONFIG"] = old

    assert backend.node_count == 3
    assert backend.count_per_node("cpu") == 10


def test_get_backend_named_instance_keeps_name_specific_overrides(tmpdir, clear_config_cache):
    workspace = Path(tmpdir.strpath)
    cfg = workspace / "hpc_connect.yaml"
    cfg.write_text(
        """\
hpc_connect:
  backends:
    - name: my.local
      type: local
      config:
        nnode: 4
        cpus_per_node: 14
""",
        encoding="utf-8",
    )

    old = os.environ.get("HPC_CONNECT_GLOBAL_CONFIG")
    try:
        os.environ["HPC_CONNECT_GLOBAL_CONFIG"] = str(cfg)
        clear_config_cache()
        backend = hpc_connect.get_backend("my.local")
    finally:
        clear_config_cache()
        if old is None:
            os.environ.pop("HPC_CONNECT_GLOBAL_CONFIG", None)
        else:
            os.environ["HPC_CONNECT_GLOBAL_CONFIG"] = old

    assert backend.node_count == 4
    assert backend.count_per_node("cpu") == 14


def test_get_backend_options_fold_into_config(clear_config_cache):
    """get_backend(name, **options) folds options into the backend config bucket.

    The local backend reads ``cpus_per_node``/``nnode`` from its ``config``
    bucket, so passing them as runtime options must reach ``self.config``.
    """
    clear_config_cache()
    backend = hpc_connect.get_backend("local", cpus_per_node=7, nnode=2)
    assert backend.config["config"]["cpus_per_node"] == 7
    assert backend.config["config"]["nnode"] == 2
    assert backend.count_per_node("cpu") == 7
    assert backend.node_count == 2


def test_get_backend_options_override_configured_values(tmpdir, clear_config_cache):
    """Runtime options take precedence over values from the config file."""
    workspace = Path(tmpdir.strpath)
    cfg = workspace / "hpc_connect.yaml"
    cfg.write_text(
        """\
hpc_connect:
  backends:
    - type: local
      config:
        nnode: 3
        cpus_per_node: 10
""",
        encoding="utf-8",
    )

    old = os.environ.get("HPC_CONNECT_GLOBAL_CONFIG")
    try:
        os.environ["HPC_CONNECT_GLOBAL_CONFIG"] = str(cfg)
        clear_config_cache()
        backend = hpc_connect.get_backend("local", cpus_per_node=99)
    finally:
        clear_config_cache()
        if old is None:
            os.environ.pop("HPC_CONNECT_GLOBAL_CONFIG", None)
        else:
            os.environ["HPC_CONNECT_GLOBAL_CONFIG"] = old

    # Option overrides the file value for cpus_per_node; nnode stays from file.
    assert backend.count_per_node("cpu") == 99
    assert backend.node_count == 3
