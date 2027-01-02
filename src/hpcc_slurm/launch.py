import io
import os
import shutil

from hpc_connect.launch import LaunchAdapter
from hpc_connect.launch import LaunchSpec


class SrunAdapter(LaunchAdapter):
    def executable(self) -> str:
        exec = shutil.which("srun")
        if exec is None:
            raise ValueError("srun: executable not found on PATH")
        return os.fsdecode(exec)

    def join_specs(self, specs: list["LaunchSpec"]) -> list[str]:
        """Count the total number of processes and write a srun.conf file to
        split the jobs across ranks

        """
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
            launch_opts, program_opts = spec.partition()
            fp.write(ranks)
            iter_opts = iter(self.expand(launch_opts, p))
            for opt in iter_opts:
                if opt == "-n":
                    next(iter_opts)
                elif opt == "-np":
                    next(iter_opts)
                elif opt.startswith(("-n=", "-np=")):
                    continue
                else:
                    fp.write(f" {opt}")
            for opt in self.expand(program_opts, p):
                fp.write(f" {opt}")
            fp.write("\n")
        file = "launch-multi-prog.conf"
        with open(file, "w") as fh:
            fh.write(fp.getvalue())
        return [exec, *self.expand(self.default_args, np), f"-n{np}", "--multi-prog", file]
