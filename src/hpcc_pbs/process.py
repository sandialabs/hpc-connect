# Copyright NTESS. See COPYRIGHT file for details.
#
# SPDX-License-Identifier: MIT

import datetime
import json
import logging
import os
import re
import shutil
import subprocess
import time

import hpc_connect

logger = logging.getLogger("hpc_connect.pbs.submit")


class PBSProcess(hpc_connect.HPCProcess):
    def __init__(self, script: str) -> None:
        self._rc: int | None = None
        self.jobid = self.submit(script)
        logger.debug(f"Submitted batch with jobid={self.jobid}")

    def submit(self, script: str) -> str:
        qsub = shutil.which("qsub")
        if qsub is None:
            raise RuntimeError("qsub not found on PATH")
        args = [qsub, script]
        p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        out, _ = p.communicate()
        result = str(out.decode("utf-8")).strip()
        self.submitted = time.time()
        dirname, basename = os.path.split(script)
        with open(os.path.join(dirname, "qsub.meta.json"), "w") as fh:
            date = datetime.datetime.now().strftime("%c")
            meta = {"args": " ".join(args), "date": date, "stdout/stderr": result}
            json.dump({"meta": meta}, fh, indent=2)
        parts = result.split()
        if len(parts) == 1 and parts[0]:
            return parts[0]
        logger.error("Failed to find jobid!")
        logger.error(f"    The following output was received from {qsub}:")
        for line in result.split("\n"):
            logger.error(f"    {line}")
        logger.error(f"    qsub submission line: {' '.join(args)}")
        with open(script) as fh:
            script_lines = fh.read()
        logger.error(f"    qsub script: {script_lines}")
        raise hpc_connect.SubmissionFailedError(result)

    @property
    def returncode(self) -> int | None:
        return self._rc

    @returncode.setter
    def returncode(self, arg: int) -> None:
        self._rc = arg

    def poll(self) -> int | None:
        qstat = shutil.which("qstat")
        if qstat is None:
            raise RuntimeError("qstat not found on PATH")
        out = subprocess.check_output([qstat], encoding="utf-8")
        lines = [line.strip() for line in out.splitlines() if line.split()]
        for line in lines:
            # Output of qstat is something like:
            # Job id            Name             User              Time Use S Queue
            # ----------------  ---------------- ----------------  -------- - -----
            # 9932285.string-*  spam.sh          username                 0 W serial
            parts = line.split()
            if len(parts) < 6:
                continue
            jid, state = parts[0], parts[4]
            # qstat may truncate the job id, and then ends it with *
            if jid == self.jobid or (jid[-1] == "*" and self.jobid.startswith(jid[:-1])):
                if state in ("R", "E") and self.started <= 0.0:
                    self.started = time.time()
                return None
        self.returncode = self.exit_status(qstat)
        return self.returncode

    def exit_status(self, qstat: str) -> int:
        """Return the exit status of the finished job, or 1 if it is not available.

        PBS keeps the status only if the server sets ``job_history_enable``.
        """
        cp = subprocess.run([qstat, "-x", "-f", self.jobid], text=True, capture_output=True)
        if match := re.search(r"^\s*Exit_status = (-?\d+)", cp.stdout, re.MULTILINE):
            if self.started <= 0.0:
                self.started = time.time()
            return int(match.group(1))
        logger.warning(
            "No exit status for pbs job %s, reporting it as failed: %s",
            self.jobid,
            cp.stderr.strip() or "qstat -x -f did not show one",
        )
        return 1

    def cancel(self) -> None:
        logger.warning(f"cancelling pbs job {self.jobid}")
        qdel = shutil.which("qdel")
        if qdel is None:
            raise RuntimeError("qdel not found on PATH")
        cp = subprocess.run([qdel, self.jobid], text=True, capture_output=True)
        if cp.returncode != 0:
            logger.warning("qdel %s failed: %s", self.jobid, cp.stderr.strip())
        self.returncode = 1
