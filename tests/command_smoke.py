# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import os
import sys

import pytest

import hpc_connect.command


def test_make_parser_registers_commands():
    parser = hpc_connect.command.make_parser()
    subparsers_actions = [
        action for action in parser._actions if action.__class__.__name__ == "_SubParsersAction"
    ]
    assert subparsers_actions
    choices = subparsers_actions[0].choices
    assert "info" in choices
    assert "launch" in choices


def test_command_main_info_returns_zero(capsys):
    rc = hpc_connect.command.main(["--info"])
    assert rc == 0
    assert "HPC_CONNECT_LAUNCH_ARGS" in capsys.readouterr().out


def test_launch_dryrun(capsys):
    rc = hpc_connect.command.main(
        ["--backend", "local", "launch", "--dryrun", "-n", "2", "executable"]
    )
    assert rc == 0
    assert capsys.readouterr().out.strip().endswith("mpiexec -n 2 executable")


def test_launch_dryrun_uses_the_environments_backend(monkeypatch, capsys):
    monkeypatch.setenv("HPC_CONNECT_BACKEND", "slurm")
    rc = hpc_connect.command.main(["launch", "--dryrun", "-n", "2", "executable"])
    assert rc == 0
    assert capsys.readouterr().out.strip().endswith("srun -n 2 executable")


def test_info_shows_backend_node_groups(capsys):
    rc = hpc_connect.command.main(["info"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "Name: local" in out
    assert "Type: local" in out
    assert "Node groups: 1" in out
    assert "Group 1:" in out
    assert "cpu per node:" in out


@pytest.mark.parametrize(
    "args",
    [
        ["-host", "a,b", "-n", "2", "ls"],
        ["--help"],
        ["-n", "2", "ls", "--", "--info", "--version"],
        ["-n", "2", "ls", "-h"],
        ["-n", "2", "ls", "--dryrun", "--backend", "x"],
    ],
)
def test_launch_passes_on_options_that_are_not_its_own(monkeypatch, args):
    commands = []
    monkeypatch.setattr(os, "execvp", lambda file, argv: commands.append(argv[1:]))
    assert hpc_connect.command.main(["--backend", "local", "launch", *args]) == 0
    assert commands == [args]


@pytest.mark.parametrize("args", [[], ["-h"], ["--dryrun"]])
def test_launch_usage(args, capsys):
    assert hpc_connect.command.main(["launch", *args]) == 0
    assert "--dryrun" in capsys.readouterr().out


def test_no_command_shows_the_help(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["hpcc"])
    assert hpc_connect.command.main() == 2
    assert "usage:" in capsys.readouterr().out
