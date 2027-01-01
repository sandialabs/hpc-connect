# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import sys
from typing import Any

import hpc_connect

FluxBackend: type[Any]

try:
    from .backend import FluxBackend as _FluxBackend

    FluxBackend = _FluxBackend

except Exception as e:
    # Looking up any backend may load this module, so a broken flux must not raise here.
    if isinstance(e, ModuleNotFoundError) and e.name == "flux":
        reason = f"the Flux Python bindings were not found by {sys.executable}"
    else:
        reason = (
            f"the Flux Python bindings were found but could not be imported ({type(e).__name__}: {e})"
        )
    message = f"flux:py backend is not available: {reason}. Try the flux:sh backend instead."

    class BadFluxBackend(hpc_connect.Backend):
        type = "flux"

        @classmethod
        def matches(cls, arg: str) -> bool:
            return arg in ("flux", "flux.py", "flux:py")

        @classmethod
        def default_config(cls) -> dict[str, Any]:
            raise RuntimeError(message)

    FluxBackend = BadFluxBackend


__all__ = ["FluxBackend"]
