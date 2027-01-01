# Changelog

## 27.1.1

### Breaking: backends are found through entry points, not pluggy

Each backend class is named in the `hpc_connect.backends` entry-point group; the old
`hpc_connect` group is no longer read.  `pluggy` is no longer a dependency.
`hpc_connect.hookimpl`, the `hpc_connect_backend` hook and `hpc_connect.pluginmanager` are
gone.  Backend names and aliases are unchanged.  Editable installs must be reinstalled.

### Changed

- When the `flux:py` backend is unavailable, the error says whether the Flux Python bindings
  were not found or failed to import, and suggests `flux:sh`.

### Fixed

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
