# Changelog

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
