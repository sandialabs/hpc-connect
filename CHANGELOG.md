# Changelog

## 27.1.1

### Breaking: the configuration files are gone

`hpc_connect.yaml`, the site and global configuration files, `hpcc config`, `hpcc -c`,
`hpc_connect.Config`, `get_config` and `hpc_connect.schemas` are removed, with the `PyYAML` and
`jsonschema` dependencies.  In their place:

- `HPC_CONNECT_BACKEND` names the default backend.
- `HPC_CONNECT_LAUNCH_ARGS` holds default launch arguments, for every backend.
- Submission options go in `JobSpec.submit_args`.
- `get_backend("local", nnode=2, cpus_per_node=8)` or `HPC_CONNECT_HOSTFILE` sets the local
  backend's resources.  `cores_per_socket` and `sockets_per_node` are gone.

The `pre_options`, `variables` and `mpmd` launch settings have no replacement.  `hpcc --backend`
no longer sets the backend for the program it launches; `HPC_CONNECT_BACKEND` does.

A backend's constructor takes keyword options instead of a configuration, and `default_config`,
`configure` and `validate` are gone.  An adapter's `polling_interval` is an attribute.
`hpc_connect.config.export()` does nothing, and stays until January 2028 for older Canary
releases.

### Breaking: backends are found through entry points, not pluggy

Each backend class is named in the `hpc_connect.backends` entry-point group; the old
`hpc_connect` group is no longer read.  `pluggy` is no longer a dependency.
`hpc_connect.hookimpl`, the `hpc_connect_backend` hook and `hpc_connect.pluginmanager` are
gone.  Backend names and aliases are unchanged.  Editable installs must be reinstalled.

### Changed

- When the `flux:py` backend is unavailable, the error says whether the Flux Python bindings
  were not found or failed to import, and suggests `flux:sh`.

### Fixed

- `hpc-launch` takes `-h` and `--dryrun` only where its own options go.  `mpirun` options such as
  `-host` and `-hostfile` showed its help, and a program's own `-h` or `--dryrun` did not reach it.
- `srun` with several programs: arguments with spaces are kept together, and each launch has its
  own configuration file, in the temporary directory.  An option for only one of the programs is
  an error, as `srun` has no such options, and so is an argument with an apostrophe.
- Slurm, `flux.sh`: a rejected submission raises `SubmissionFailedError` with the scheduler's
  message.  It was a `CalledProcessError` without it.
- PBS: the `SubmissionFailedError` for a rejected submission has the output of `qsub`.
- The start callback is called for a job that starts and ends between two polls.
- `flux.sh`: `JobSpec.dependencies` are passed to Flux.
- `flux:py`: a warning says that `JobSpec.submit_args` are ignored.
- `hpcc` without a command shows its help instead of failing, and its log messages no longer
  cause a formatting error.
- `time_in_seconds("10:30")` is 630.  It was nearly 0.  `HH:MM:SS` durations no longer print a
  number to stdout.
- `JobSpec.env` values reach the job as they are.  Quotes, `$` and backticks in them were
  expanded or run by the shell.
- Slurm, `flux.sh`: a `%` in a command, a value or a file name, such as `--output=%j.out`, no
  longer breaks the job script.
- A `JobSpec` without `nodes` gets as many as its CPUs and GPUs need.
- Slurm: GPUs are counted correctly on nodes that have other GRES, or more than one GPU model.
- `is_homogeneous()` is true for groups of identical nodes, even if the groups differ in size.
- Clusters with different kinds of nodes: a job with its nodes, CPUs and GPUs set can be
  submitted, and a launch without placeholders works.  On PBS, an exclusive job still cannot.
- Launch: only `%(np)d`, `%(ranks)d`, `%(nodes)d` and `%(ranks_per_node)d` are replaced in
  arguments.  Previously other uses of `%`, such as `--format=%s` or `%%`, were changed too.
- PBS: `cancel()` runs `qdel`.  Previously it only marked the job as cancelled,
  and the job kept running.
- PBS: a finished job reports its exit status, from `qstat -x`.  Previously it was always
  0.  A server without `job_history_enable` does not keep the status, and the job is reported as
  failed (1).
- PBS: a queued job is no longer marked as started.
- Slurm: a job that ended in a state other than `COMPLETED`, such as `TIMEOUT` or `CANCELLED`,
  is never reported as 0.
- Slurm: a suspended, requeued or resizing job is not reported as finished.
- Local: a cancelled job could be reported as 0 a moment after `cancel()`.
- Remote: `cancel()` no longer waits forever for an ssh client that ignores SIGTERM.
- `HPCLauncher.submit(args, env=...)` raised a `TypeError`.
- Cancelling a job of the local (`shell`) backend kills the processes that are still running
  5 seconds after SIGTERM.  `cancel()` waited until they ended by themselves.
- Slurm: when `sinfo` fails, it is retried twice, 10 s apart, and each failure is logged with
  its exit code and stderr. If every attempt fails, the `ValueError` includes them; before,
  the error was only "Unable to determine system configuration from sinfo".

## 26.12.10

### Breaking: configuration is validated with JSON Schema, not the `schema` library

`hpc_connect` validates its configuration with `jsonschema` (draft 2020-12); `schema` is no
longer a dependency, and `jsonschema>=4.0` is.  `hpc_connect.schemas.Schema` is now a JSON
Schema dict paired with a `normalize` function that fills in defaults and converts values:

```python
Schema({"type": "object", "properties": {...}}, normalize)
```

`hpc_connect.schemas.Optional` is gone.  `launch_schema`, `backend_schema`, `config_schema`
and `resource_schema` keep their names and `validate()`, which returns a normalized copy and
leaves its argument alone.  They accept and reject the configurations they did before, but:

- An invalid value raises `hpc_connect.schemas.SchemaError`, a `ValueError` whose message
  starts with the path of the bad value (`backends:0:submit:polling_interval: 'x' is not of
  type 'number'`), in place of `schema.SchemaError`.
- `submit:polling_interval` takes an integer (`5`), which is converted to `5.0`; before, only
  a float was accepted.
- A flag string with unbalanced quotes (`default_options: "'-x"`) is a `SchemaError`.

### Fixed

- The `mpiexec` launcher runs the first `mpirun` or `mpiexec` on `PATH`.  Before, any `mpirun`
  on `PATH` was taken over an `mpiexec` before it, so a host MPI (MacPorts'
  `/opt/local/bin/mpirun`) beat the one put first on `PATH`.  Within one directory, `mpirun`
  is still preferred.

## 26.12.2

### Breaking: submissions are no longer exclusive by default

`HPCSubmissionManager.submit()`/`popen()` and every backend's `submit()` now default to
`exclusive=False` (was `True`). A client that wants whole nodes must ask for them:

```python
backend.submission_manager().submit(spec, exclusive=True)
```

Before, the flag was ignored by most backends. Each scheduler backend now honours it:

- **Slurm:** `exclusive=True` writes `#SBATCH --exclusive` and `#SBATCH --mem=0` (these were
  written for every job). `exclusive=False` requests `--ntasks=<cpus>` and, for GPU jobs,
  `--gpus=<gpus>`.
- **Flux shell (`flux:sh`):** `exclusive=True` writes `#flux: --exclusive` (it was never
  written). `exclusive=False` requests `--gpus-per-slot` for GPU jobs.
- **Flux Python API (`flux:py`):** already passed the flag to the jobspec; only the default
  changes.
- **PBS:** `exclusive=True` requests all of each node's CPUs and GPUs, as before.
  `exclusive=False` requests the job's own CPUs and GPUs, spread over its nodes. PBS has no
  node-exclusive request yet.

For a non-exclusive job, a `cpus` or `gpus` left as `None` means all of that resource on the
job's nodes. The local and remote backends have no scheduler and ignore the flag.

### Fixed

- Flux shell scripts set `--error` to the spec's error file (it was set to the output file).

### Changed

- `bin/pre-commit` stamps the version in `pyproject.toml` but no longer stages it.
