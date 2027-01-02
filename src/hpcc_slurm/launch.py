import io
import os
import shlex
import shutil
import tempfile

from hpc_connect.launch import NUMPROC_FLAGS
from hpc_connect.launch import LaunchAdapter
from hpc_connect.launch import LaunchSpec


class SrunAdapter(LaunchAdapter):
    def executable(self) -> str:
        exec = shutil.which("srun")
        if exec is None:
            raise ValueError("srun: executable not found on PATH")
        return os.fsdecode(exec)

    def join_specs(self, specs: list["LaunchSpec"]) -> list[str]:
        """Build the srun command line.  Several programs go in a --multi-prog configuration file."""
        exec = self.executable()
        if len(specs) > 1:
            return self._join_mpmd(exec, specs)
        return self._join_spmd(exec, specs[0])

    def _join_spmd(self, exec: str, spec: LaunchSpec) -> list[str]:
        argv = [exec]
        argv.extend(self.expand(self.default_args, spec.processes))
        argv.extend(self.expand(spec.args, spec.processes))
        return argv

    def _join_mpmd(self, exec: str, specs: list["LaunchSpec"]) -> list[str]:
        np: int = 0
        fp = io.StringIO()
        for spec in specs:
            ranks: str
            p = spec.processes
            if p:
                ranks = f"{np}-{np + p - 1}"
                np += p
            else:
                ranks = str(np)
                np += 1
            options, program = spec.partition()
            iter_options = iter(options)
            for option in iter_options:
                if option in NUMPROC_FLAGS:
                    next(iter_options)
                elif not option.startswith(tuple(f"{flag}=" for flag in NUMPROC_FLAGS)):
                    raise ValueError(f"srun cannot take {option} for only one of several programs")
            fp.write(f"{ranks} {shlex.join(self.expand(program, p))}\n")
        with tempfile.NamedTemporaryFile("w", prefix="srun-", suffix=".conf", delete=False) as fh:
            fh.write(fp.getvalue())
        return [exec, *self.expand(self.default_args, np), f"-n{np}", "--multi-prog", fh.name]
