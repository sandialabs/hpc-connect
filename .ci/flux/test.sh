BRANCH_NAME=$1

flux resource list

# Install necessary dependencies
sudo apt-get update -y
sudo apt-get upgrade -y
sudo apt-get install -y python3-pip python3-venv libjson-glib-dev 

# Install hpc-connect and canary into a venv that can see the container's system Flux bindings
python3 -m venv --system-site-packages canary
source canary/bin/activate
git clone --depth 1 https://github.com/sandialabs/canary canary-src
python3 -m pip install ./canary-src
python3 -m pip install --no-deps "hpc-connect@git+https://git@github.com/sandialabs/hpc-connect@$BRANCH_NAME"
canary fetch examples

# Some of these need the Flux bindings, so the unit-tests job skips them
python3 -m pip install pytest
python3 -m pytest -p no:cacheprovider hpc-connect-tests/flux_*.py || exit 1

python3 check_job_status.py flux:py || exit 1
python3 check_job_status.py flux:sh || exit 1

# canary flux run reaches its allocation at `flux uri --remote`, an ssh:// URI, by running
# `$FLUX_SSH HOST COMMAND...`.  This instance's brokers all run here.
printf '#!/bin/sh\nshift\nexec "$@"\n' > "$HOME/flux-ssh"
chmod +x "$HOME/flux-ssh"
export FLUX_SSH="$HOME/flux-ssh"

run_examples() {
  echo " "
  echo "------------------------ canary $* ----------------------"
  echo " "
  # Without this, a run that fails before it starts is checked against the previous run's results.
  rm -rf .canary
  canary -d "$@" ./examples > canary.log 2>&1 || true
  python3 canary-src/.ci/assert_example_results.py || {
    cat canary.log
    cat .canary/sessions/*/flux*/canary-out.txt || true
    exit 1
  }
  tail -1 canary.log
}

run_examples run -b scheduler=flux:py
run_examples run -b scheduler=flux:sh -b spec=count:3,nodes:any
run_examples flux run

echo " "
echo "----------------------- Done! ----------------------"
