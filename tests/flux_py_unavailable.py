# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import subprocess
import sys

import pytest


def get_flux_py_backend(setup):
    code = f"import sys; {setup}; import hpc_connect; hpc_connect.get_backend('flux:py')"
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)


def test_bindings_not_found():
    # A None entry makes `import flux` raise ModuleNotFoundError, even where flux is installed.
    cp = get_flux_py_backend("sys.modules['flux'] = None")
    assert "were not found by" in cp.stderr
    assert "Try the flux:sh backend" in cp.stderr


@pytest.mark.parametrize("error", ["ImportError", "OSError"])
def test_bindings_not_importable(tmp_path, error):
    (tmp_path / "flux.py").write_text(f"raise {error}('libflux-core.so: cannot open')")
    cp = get_flux_py_backend(f"sys.path.insert(0, {str(tmp_path)!r})")
    assert f"could not be imported ({error}: libflux-core.so: cannot open)" in cp.stderr
    assert "Try the flux:sh backend" in cp.stderr
