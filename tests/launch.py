import os
from contextlib import contextmanager
from pathlib import Path

import pytest

import hpc_connect


@contextmanager
def working_dir(dirname: Path):
    save_cwd = Path.cwd()
    dirname.mkdir(parents=True, exist_ok=True)
    try:
        os.chdir(dirname)
        yield
    finally:
        os.chdir(save_cwd)


mock_bin = os.path.join(os.path.dirname(__file__), "mock")


LAUNCH_ARGS = "--map-by 'ppr:%(np)d:cores'"


@pytest.mark.parametrize("backend,exe", [("local", "mpiexec"), ("slurm", "srun")])
def test_launch_args(monkeypatch, backend, exe):
    monkeypatch.setenv("HPC_CONNECT_LAUNCH_ARGS", LAUNCH_ARGS)
    argv = hpc_connect.get_backend(backend).build_launch_argv(["-n", "4", "executable", "--option"])
    assert argv == [
        f"{mock_bin}/{exe}",
        "--map-by",
        "ppr:4:cores",
        "-n",
        "4",
        "executable",
        "--option",
    ]


def test_launch_args_mpmd(monkeypatch):
    monkeypatch.setenv("HPC_CONNECT_LAUNCH_ARGS", LAUNCH_ARGS)
    argv = hpc_connect.get_backend("local").build_launch_argv(["-n", "4", "ls", ":", "-n", "5", "ls"])
    expected = f"{mock_bin}/mpiexec --map-by ppr:9:cores -n 4 ls : -n 5 ls"
    assert argv == expected.split()


def test_launch_args_srun_mpmd(monkeypatch):
    monkeypatch.setenv("HPC_CONNECT_LAUNCH_ARGS", LAUNCH_ARGS)
    backend = hpc_connect.get_backend("slurm")
    args = ["-n", "4", "ls", "a b", r"\d", "%t", '"x"', ":", "--np=5", "ls", ":", "ls"]
    *argv, conf = backend.build_launch_argv(args)
    assert argv == f"{mock_bin}/srun --map-by ppr:10:cores -n10 --multi-prog".split()
    assert Path(conf).read_text() == "0-3 ls 'a b' '\\d' %t \"x\"\n4-8 ls\n9 ls\n"
    assert backend.build_launch_argv(args)[-1] != conf


@pytest.mark.parametrize(
    "args,match", [(["--exact", "ls", ":", "ls"], "--exact"), (["ls", "it's", ":", "ls"], "it's")]
)
def test_srun_mpmd_rejects_what_srun_cannot_do(args, match):
    with pytest.raises(ValueError, match=match):
        hpc_connect.get_backend("slurm").build_launch_argv(args)


@pytest.mark.parametrize("backend", ["local", "slurm"])
def test_program_arguments_are_kept(backend):
    args = ["-n", "2", "executable", "--format=%s", "100%%", "%d"]
    assert hpc_connect.get_backend(backend).build_launch_argv(args)[1:] == args


def test_arguments_may_be_paths():
    argv = hpc_connect.get_backend("local").build_launch_argv(["-n", "2", Path("/bin/ls")])
    assert argv[-1] == "/bin/ls"


def test_launch_without_placeholders_does_not_query_the_scheduler(monkeypatch):
    backend = hpc_connect.get_backend("slurm")
    monkeypatch.setattr(backend, "make_topology", lambda: pytest.fail("queried"))
    backend.build_launch_argv(["-n", "2", "executable"])


def test_launcher_passes_env(capfd):
    backend = hpc_connect.get_backend("local")
    backend.launch(["-n", "1", "executable"], env={"PATH": os.environ["PATH"]})
    assert capfd.readouterr().out.strip() == f"{mock_bin}/mpiexec -n 1 executable"


def test_default(capfd):
    backend = hpc_connect.get_backend("local")
    launcher = backend.launcher()
    launcher(["-n", "4", "-flag", "file", "executable", "--option"])
    captured = capfd.readouterr()
    out = captured.out.strip()
    assert out == f"{mock_bin}/mpiexec -n 4 -flag file executable --option"


def test_mpmd(capfd, tmpdir):
    workspace = Path(tmpdir.strpath)
    workspace.mkdir(parents=True, exist_ok=True)
    with working_dir(workspace):
        with open("foo.sh", "a") as fh:
            fh.write("#/usr/bin/env sh\necho $@\n")
        os.chmod("foo.sh", 0o750)
        backend = hpc_connect.get_backend("local")
        launcher = backend.launcher()
        launcher(["-n", "4", "-flag", "file", "./foo.sh", ":", "-n", "5", "./foo.sh", "-a"])
        captured = capfd.readouterr()
        out = captured.out.strip()
        assert out == f"{mock_bin}/mpiexec -n 4 -flag file ./foo.sh : -n 5 ./foo.sh -a"


def test_srun_mpmd(capfd, tmpdir):
    from hpcc_slurm.backend import SlurmBackend

    workspace = Path(tmpdir.strpath)
    with working_dir(workspace):
        backend = SlurmBackend()
        with open("foo.sh", "a") as fh:
            fh.write("#/usr/bin/env sh\necho $@\n")
        os.chmod("foo.sh", 0o750)
        launcher = backend.launcher()
        argv = ["-n", "4", "./foo.sh", ":", "-n", "5", "./foo.sh", "-a"]
        launcher(argv)
        captured = capfd.readouterr()
        out = captured.out.strip()
        print(captured.err)
        command, conf = out.rsplit(maxsplit=1)
        assert command == f"{mock_bin}/srun -n9 --multi-prog"
        with open(conf) as fh:
            text = fh.read().strip()
            assert text == "0-3 ./foo.sh\n4-8 ./foo.sh -a"


def test_count_procs(tmpdir):
    with working_dir(Path(tmpdir.strpath)):
        from hpc_connect.launch import ArgumentParser

        parser = ArgumentParser()
        argv = ["-n", "4", "ls", ":", "-n=5", "ls"]
        args = parser.parse_args(argv)
        assert args[0].processes == 4
        assert args[1].processes == 5
