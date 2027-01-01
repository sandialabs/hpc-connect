# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

"""Tests for hpc_connect.version."""


def test_version_is_string():
    from hpc_connect import version as v

    assert isinstance(v.version, str)
    assert len(v.version) > 0


def test_version_starts_with_year():
    from hpc_connect import version as v

    # date-based version: "YY.M.D[+g...]"
    major = v.version.split(".")[0]
    assert major.isdigit() or "+" in v.version


def test_version_dunder():
    from hpc_connect import version as v

    assert isinstance(v.__version__, str)
    assert v.__version__ == v.version
