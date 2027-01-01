# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import hpc_connect.__main__ as main_mod


def test_module_main_dispatches_to_command_info(capsys):
    rc = main_mod.main(["--info"])
    assert rc == 0
    assert "Overview" in capsys.readouterr().out


def test_module_launch_prepends_launch_subcommand(monkeypatch, capsys):
    monkeypatch.setenv("HPC_CONNECT_BACKEND", "local")
    rc = main_mod.launch(["--dryrun", "-n", "3", "executable"])
    assert rc == 0
    assert capsys.readouterr().out.strip().endswith("mpiexec -n 3 executable")


def test_module_main_info_subcommand_dispatches(capsys):
    rc = main_mod.main(["info"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "Name: local" in out
    assert "Group 1:" in out
