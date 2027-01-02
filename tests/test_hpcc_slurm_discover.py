import subprocess
from types import SimpleNamespace

import pytest

from hpc_connect.topology import Topology
from hpcc_slurm.discover import read_sinfo
from hpcc_slurm.discover import safe_loads


def test_read_sinfo_parses_first_data_line(monkeypatch):
    fake_stdout = """SOCKETS CORES THREADS CPUS NODES GRES
2 64 1 128 16 gpu:a40:1(S:0-1)
2 64 1 128 32 gpu:100:4(S:0-1)
2 16+ 1 32+ 1445 (null)
"""

    def mock_which(cmd):
        assert cmd == "sinfo"
        return "/usr/bin/sinfo"

    def mock_run(args, check, encoding, capture_output):
        assert args == ["/usr/bin/sinfo", "-e", "-o", "%X %Y %Z %c %D %G"]
        assert check is True
        assert encoding == "utf-8"
        assert capture_output is True
        return SimpleNamespace(stdout=fake_stdout)

    monkeypatch.setattr("hpcc_slurm.discover.shutil.which", mock_which)
    monkeypatch.setattr("hpcc_slurm.discover.subprocess.run", mock_run)

    result = read_sinfo()

    assert result == [
        {
            "type": "node",
            "count": 16,
            "resources": [{"type": "cpu", "count": 128}, {"type": "gpu", "count": 1, "gres": "a40"}],
            "additional_properties": {
                "/usr/bin/sinfo -e -o '%X %Y %Z %c %D %G'": "2 64 1 128 16 gpu:a40:1(S:0-1)",
                "sockets_per_node": 2,
                "cores_per_socket": 64,
                "threads_per_core": 1,
                "cpus_per_node": 128,
                "gres": "gpu:a40:1",
            },
        },
        {
            "type": "node",
            "count": 32,
            "resources": [{"type": "cpu", "count": 128}, {"type": "gpu", "count": 4, "gres": "100"}],
            "additional_properties": {
                "/usr/bin/sinfo -e -o '%X %Y %Z %c %D %G'": "2 64 1 128 32 gpu:100:4(S:0-1)",
                "sockets_per_node": 2,
                "cores_per_socket": 64,
                "threads_per_core": 1,
                "cpus_per_node": 128,
                "gres": "gpu:100:4",
            },
        },
        {
            "type": "node",
            "count": 1445,
            "resources": [{"type": "cpu", "count": 32}],
            "additional_properties": {
                "/usr/bin/sinfo -e -o '%X %Y %Z %c %D %G'": "2 16+ 1 32+ 1445 (null)",
                "sockets_per_node": 2,
                "cores_per_socket": 16,
                "threads_per_core": 1,
                "cpus_per_node": 32,
                "gres": "None",
            },
        },
    ]


def _mock_sinfo(monkeypatch, stdout: str) -> None:
    monkeypatch.setattr("hpcc_slurm.discover.shutil.which", lambda cmd: "/usr/bin/sinfo")
    monkeypatch.setattr(
        "hpcc_slurm.discover.subprocess.run", lambda *a, **k: SimpleNamespace(stdout=stdout)
    )


def _mock_failing_sinfo(monkeypatch, failures, stdout=""):
    """sinfo fails ``failures`` times with a stderr message, then prints ``stdout``."""
    calls = []

    def mock_run(args, **kwargs):
        calls.append(args)
        if len(calls) <= failures:
            raise subprocess.CalledProcessError(1, args, stderr="slurm_load_partitions: timeout\n")
        return SimpleNamespace(stdout=stdout)

    monkeypatch.setattr("hpcc_slurm.discover.shutil.which", lambda cmd: "/usr/bin/sinfo")
    monkeypatch.setattr("hpcc_slurm.discover.subprocess.run", mock_run)
    monkeypatch.setattr("hpcc_slurm.discover.time.sleep", lambda seconds: None)
    return calls


def test_read_sinfo_retries_a_failure(monkeypatch):
    stdout = "SOCKETS CORES THREADS CPUS NODES GRES\n2 64 1 128 16 (null)\n"
    calls = _mock_failing_sinfo(monkeypatch, failures=1, stdout=stdout)

    result = read_sinfo()
    assert len(calls) == 2
    assert result is not None and result[0]["count"] == 16


def test_read_sinfo_reports_stderr_when_every_attempt_fails(monkeypatch):
    calls = _mock_failing_sinfo(monkeypatch, failures=99)

    with pytest.raises(ValueError, match="exit 1.*slurm_load_partitions: timeout"):
        read_sinfo()
    assert len(calls) == 3


def test_read_sinfo_default_uses_cpus_per_node(monkeypatch):
    """By default the CPU count is the %c value, ignoring threads_per_core."""
    _mock_sinfo(monkeypatch, "SOCKETS CORES THREADS CPUS NODES GRES\n2 64 2 128 16 (null)\n")

    result = read_sinfo()
    assert result is not None
    cpu = next(r for r in result[0]["resources"] if r["type"] == "cpu")
    assert cpu["count"] == 128  # %c, not 2*64*2
    assert result[0]["additional_properties"]["threads_per_core"] == 2
    assert result[0]["additional_properties"]["cpus_per_node"] == 128


def test_read_sinfo_allow_hyperthreading_multiplies_threads(monkeypatch):
    """With allow_hyperthreading the CPU count is sockets*cores*threads."""
    _mock_sinfo(monkeypatch, "SOCKETS CORES THREADS CPUS NODES GRES\n2 64 2 128 16 (null)\n")

    result = read_sinfo(allow_hyperthreading=True)
    assert result is not None
    cpu = next(r for r in result[0]["resources"] if r["type"] == "cpu")
    assert cpu["count"] == 256  # 2 * 64 * 2
    # Raw sinfo values are preserved in metadata.
    assert result[0]["additional_properties"]["cpus_per_node"] == 128
    assert result[0]["additional_properties"]["threads_per_core"] == 2


def test_read_sinfo_allow_hyperthreading_falls_back_when_factors_missing(monkeypatch):
    """A (null) factor makes the thread product undefined; fall back to %c."""
    # THREADS is (null) -> cannot compute sockets*cores*threads.
    _mock_sinfo(monkeypatch, "SOCKETS CORES THREADS CPUS NODES GRES\n2 16+ (null) 32+ 1445 (null)\n")

    result = read_sinfo(allow_hyperthreading=True)
    assert result is not None
    cpu = next(r for r in result[0]["resources"] if r["type"] == "cpu")
    assert cpu["count"] == 32  # falls back to %c


@pytest.mark.parametrize(
    "token,expected",
    [
        ("(null)", None),
        ("112", 112),
        ("32+", 32),
        ("gpu:h100:4", "gpu:h100:4"),
        ("gpu:a40:1(S:0-1,3-5)", "gpu:a40:1"),
        ("gpu:a40:1(S:0-1),nic:mlx5:1(S:0)", "gpu:a40:1,nic:mlx5:1"),
    ],
)
def test_safe_loads(token, expected):
    assert safe_loads(token) == expected


@pytest.mark.parametrize(
    "gres,gpus",
    [
        ("gpu:a100:4,nvme:1", 4),
        ("nvme:2,gpu:4", 4),
        ("gpu:a100:4(S:0,2)", 4),
        ("gpu:a100:4(S:0-1),gpu:t4:2(S:0)", 6),
    ],
)
def test_gpus_are_counted_among_other_gres(monkeypatch, gres, gpus):
    _mock_sinfo(monkeypatch, f"2 64 1 128 16 {gres}\n")
    assert Topology.from_resource_specs(read_sinfo()).uniform_per_node("gpu") == gpus
