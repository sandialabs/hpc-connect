# hpc-connect

`hpc_connect` is a lightweight Python interface to HPC schedulers
and program launchers. It provides a single, scheduler-agnostic API for
submitting batch jobs and launching parallel applications, so the same code can
run against Slurm, PBS, Flux, a remote host, or the local machine by naming a
different backend.

Support for each scheduler is provided by a backend. The following
backends ship with the package:

| Backend      | Type string          | Notes                                             |
| ------------ | -------------------- | ------------------------------------------------- |
| Local        | `local`              | Runs jobs directly on the current machine         |
| Slurm        | `slurm`              | `sbatch`/`sacct` submission, `srun` or MPI launch |
| PBS          | `pbs`                | PBS Pro submission                                |
| Flux         | `flux`               | Native-Python Flux backend                        |
| Flux (shell) | `flux.sh`            | Flux backend driven through the shell             |
| Remote       | `remote_subprocess`  | Dispatches to a remote host over a subprocess     |

## Installation

```console
python3 -m pip install hpc-connect
```

Requires Python 3.10 or newer.

## Concepts

`hpc_connect` is built around a few small pieces:

- **`Backend`** — a scheduler abstraction selected by name. A backend
  knows the machine's resources (nodes, sockets, CPUs, GPUs) and hands out a
  submission manager and a launcher.
- **`JobSpec`** — a declarative, backend-agnostic description of a single
  submission: the commands to run, the resources requested, a time limit,
  environment, and I/O.
- **submission manager** — translates a `JobSpec` into a real scheduler
  submission and returns a `Future`.
- **`Future`** — a handle to a submitted job. It exposes the job id, return
  code, completion metadata, and start/jobid/done callbacks, and can be waited
  on individually or with `as_completed`.
- **launcher** — builds and runs the backend's opinionated parallel-launch
  command line for an application (for example `mpirun`, `srun`, or `flux run`).

## Python usage

### Selecting a backend

```python
import hpc_connect

backend = hpc_connect.get_backend("slurm")

print(backend.describe())  # human-readable resource summary
print(backend.node_count)  # discovered node count
print(backend.count_per_node("cpu"))
print(backend.is_homogeneous())
```

`name` is a type from the table above or an alias: `shell` for `local`; `flux.py` or `flux:py`
for `flux`; `flux:sh` or `flux-shell` for `flux.sh`. Without a name, `get_backend()` uses `$HPC_CONNECT_BACKEND`, and
raises if it is not set.

Keyword options are passed to the backend, which ignores those it does not use:

- `local`: `nnode` (default 1) and `cpus_per_node` (default: this machine's count); a matching
  `HPC_CONNECT_HOSTFILE` entry overrides both
- `slurm`: `allow_hyperthreading`, to count hardware threads as CPUs

Use `hpc_connect.backends()` to list the registered backend types.

### Submitting a job

Describe the work with a `JobSpec`, submit it through the backend's submission
manager, and wait on the returned `Future`:

```python
import hpc_connect

backend = hpc_connect.get_backend("slurm")

job = hpc_connect.JobSpec(
    name="solve",
    commands=["./solver --input deck.yaml"],
    nodes=2,
    cpus=64,
    gpus=0,
    time_limit=1800.0,  # seconds
    env={"OMP_NUM_THREADS": "4"},
    output="solve.out",
    error="solve.err",
)

future = backend.submission_manager().submit(job)

# Observe lifecycle events (each fires once, immediately if already reached).
future.add_jobid_callback(lambda f: print("queued as", f.jobid))
future.add_jobstart_callback(lambda f: print("running"))
future.add_done_callback(lambda f: print("done", f.returncode))

returncode = future.result()  # blocks until the job finishes
info = future.proc_info()  # scheduler/process metadata
```

`JobSpec` is immutable; derive variants with `job.with_updates(...)` or
`job.with_dependencies([...])`. Backends that report `supports_dependencies()`
honor `dependencies` (e.g. Slurm `afterany`).

Use `submission_manager().popen(job)` to obtain the underlying process directly
instead of a `Future`, when you want to manage polling yourself.

### Waiting on many jobs

```python
from hpc_connect import as_completed

futures = [backend.submission_manager().submit(j) for j in jobs]
for future in as_completed(futures, timeout=3600):
    print(future.jobid, future.returncode)
```

`as_completed` yields futures as they finish and cancels any still pending if a
timeout or exception occurs.

### Launching an application

A launcher builds the scheduler-appropriate parallel-launch command line and
runs it:

```python
backend = hpc_connect.get_backend()
launcher = backend.launcher()
result = launcher(["-n", "16", "./my_app", "--flag"], echo=True)
print(result.returncode)
```

The command line is assembled roughly as:

```
<exec> $HPC_CONNECT_LAUNCH_ARGS [user options] <application> [app options]
```

The launcher infers the process count from common `-n` / `-np` spellings and
supports MPMD job specifications (segments separated by `:`). Launcher choice
is backend-owned and not user-configurable:

- local: `mpirun` (falls back to `mpiexec` if needed)
- slurm: `srun`
- flux: `flux run`
- pbs: `mpirun` (falls back to `mpiexec` if needed)

### Sizing resources

Backends expose helpers for planning allocations from a machine's discovered
topology:

```python
backend.node_count  # total nodes
backend.count_per_node("gpu")  # GPUs per node
backend.nodes_required(cpu=256)  # nodes needed for 256 CPU tasks
backend.resource_view(ranks=128)  # {np, ranks, nodes, ranks_per_node}
```

For new code, prefer the explicit topology helpers when the machine description
may be heterogeneous:

```python
backend.is_homogeneous()  # True when all node groups share one shape
backend.uniform_per_node("cpu")  # homogeneous-only; raises if node groups differ
backend.max_per_node("cpu")  # largest per-node CPU count across node groups
backend.min_per_node("cpu")  # smallest per-node CPU count across node groups
backend.total_resources("cpu")  # total CPUs across the whole topology
```

Notes:

- `count_per_node()` is preserved for backward compatibility.
- `uniform_per_node()` is the preferred helper when callers require a single
  consistent per-node value.
- `max_per_node()`, `min_per_node()`, and `total_resources()` are the safer
  choices for heterogeneous systems.

## Command-line tools

Two entry points are installed:

### `hpcc`

`hpcc` is the front-end wrapper:

```console
hpcc --info                            # show an overview
hpcc --version
hpcc --backend slurm info              # show a backend's resources
hpcc --backend slurm launch ./my_app --flag
```

### `hpc-launch`

`hpc-launch` is a convenience shim equivalent to `hpcc launch`. It launches an
application through the backend that `$HPC_CONNECT_BACKEND` names:

```console
hpc-launch [launch options] <application> [application options]
hpc-launch --dryrun -n 16 ./my_app     # print the command line without running
```

## Environment variables

| Variable                   | Purpose                                                     |
| -------------------------- | ----------------------------------------------------------- |
| `HPC_CONNECT_BACKEND`      | Backend to use when none is named                           |
| `HPC_CONNECT_LAUNCH_ARGS`  | Arguments placed before the user's on every launch command line |
| `HPC_CONNECT_DEBUG`        | Enable debug logging (`yes`/`true`/`1`/`on`)                |
| `HPC_CONNECT_LOG_LEVEL`    | Set the log level explicitly (e.g. `INFO`, `DEBUG`)         |
| `HPC_CONNECT_HOSTFILE`     | JSON file mapping host globs to resource specs (local backend) |
| `HPC_CONNECT_HOSTNAME`     | Hostname used to match entries in `HPC_CONNECT_HOSTFILE`    |

`HPC_CONNECT_LAUNCH_ARGS` is split as a shell would split it. In it, and in the arguments of a
launch, `%(np)d`, `%(ranks)d` (the same as `np`), `%(nodes)d` and `%(ranks_per_node)d` are filled
in from the process count (`-n`), and are 0 without one. Any other `%` is left alone:

```console
export HPC_CONNECT_LAUNCH_ARGS="--map-by ppr:%(ranks_per_node)d:node"
```

## Adding a backend

Subclass `hpc_connect.Backend`, implement its abstract members, and name the class in the
`hpc_connect.backends` entry-point group in `pyproject.toml`:

```toml
[project.entry-points."hpc_connect.backends"]
mybackend = "my_package.backend:MyBackend"
```

The entry-point name must equal the class's `type`. Reinstall after editing entry points, even
for an editable install. To accept alternate names, override the `matches` classmethod.

## Development

Before committing, run:

```console
$ hpcc pre-commit
```

It runs the test suite and, if the tests pass, updates the version in
`pyproject.toml`.

## License

Distributed under the MIT License. See `COPYRIGHT` and `LICENSE` for details.
