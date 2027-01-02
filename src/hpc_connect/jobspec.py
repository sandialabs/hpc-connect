import re
import shlex
import tempfile
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from pathlib import Path
from typing import Any
from typing import Mapping

_UNSAFE_SCRIPT_NAME_CHARS = re.compile(r"[^A-Za-z0-9._-]+")


def sanitize_script_name(script_name: str) -> str:
    """Normalize a script name into a safe workspace-local filename.

    Characters that are not safe in a local script filename, including path
    separators, are replaced with ``-``. Empty and special path results fall
    back to ``job.sh``.
    """

    sanitized = _UNSAFE_SCRIPT_NAME_CHARS.sub("-", script_name.replace("/", "-").replace("\\", "-"))
    sanitized = sanitized.strip(".-")
    if not sanitized or sanitized in {".", ".."}:
        return "job.sh"
    return sanitized


@dataclass(frozen=True)
class JobSpec:
    """
    Declarative description of a single job submission.
    Scheduler- and backend-agnostic.

    Each job may have multiple sequential commands, e.g. a setup command
    followed by a compute command.
    """

    # ---- identity ----
    name: str

    # ---- execution ----
    # A list of commands
    commands: list[str]
    # Requested script filename. If omitted, a filename is derived from
    # ``name``. The provided value is sanitized into a safe workspace-local
    # filename before being written under ``workspace``.
    script_name: str | None = None

    # ---- resources (logical request) ----
    nodes: int | None = None
    cpus: int | None = None
    gpus: int | None = None

    # ---- time ----
    time_limit: float = 1500.0

    # ---- environment ----
    env: Mapping[str, str | None] = field(default_factory=dict)

    # ---- IO ----
    # stdout/stderr for the *entire* job (all commands)
    output: str | None = None
    error: str | None = None

    workspace: Path = field(default_factory=lambda: Path(tempfile.mkdtemp()))

    submit_args: list[str] = field(default_factory=list)

    extensions: dict[str, Any] = field(default_factory=dict)

    dependencies: list[str] = field(default_factory=list)

    def with_dependencies(self, dependencies: list[str]) -> "JobSpec":
        return replace(self, dependencies=dependencies)

    def with_updates(self, **kwargs) -> "JobSpec":
        return replace(self, **kwargs)

    def script_body(self) -> str:
        """Return the shell commands that set ``env`` and then run ``commands``."""
        lines: list[str] = []
        for var, val in self.env.items():
            lines.append(f"unset {var}" if val is None else f"export {var}={shlex.quote(str(val))}")
        return "\n".join([*lines, *self.commands]) + "\n"

    def resolved_script_name(self) -> str:
        return sanitize_script_name(self.script_name or f"{self.name}.sh")
